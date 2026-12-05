"""Run the Favorita ETL pipeline end to end.

Usage (from the project root):

    python3 src/run_pipeline.py --full     # rebuild the warehouse from scratch
    python3 src/run_pipeline.py            # incremental: only new data (default)
    python3 src/run_pipeline.py --db path/to/other.sqlite

Stages, in order: extract -> transform -> load -> checks -> (commit).
A full run builds into a temporary database and atomically replaces
the warehouse only if every check passes. An incremental run works
inside one transaction and rolls back on any check failure, so the
warehouse is never left half-loaded.

Incremental contract: new sales must arrive as data/raw/incremental/
sales_*.csv (same columns as the subset file) with dates after the
current watermark (the max date in the mart). Rows on or before the
watermark are late data: the run refuses them and tells you to run
--full instead. Re-running the same drop is a no-op.
"""

import argparse
import os
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from checks import all_passed, run_checks  # noqa: E402
from config import DB_PATH, INCREMENTAL_DIR, LOGS_DIR, WINDOW_END, WINDOW_START, ensure_directories  # noqa: E402
from extract import (  # noqa: E402
    ExtractError,
    extract_all,
    extract_incremental_drops,
)
from load import (  # noqa: E402
    connect,
    get_pair_max_dates,
    get_watermark,
    init_schema,
    load_mart_dimensions,
    load_mart_fact,
    load_staging_reference,
    load_staging_sales,
    record_run,
)
from transform import (  # noqa: E402
    build_fact_rows,
    forward_fill_oil,
    kept_holiday_events,
    store_medians,
)


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


class Logger:
    """Print with timestamps and append the same lines to logs/pipeline.log."""

    def __init__(self):
        ensure_directories()
        self.handle = (LOGS_DIR / "pipeline.log").open("a", encoding="utf-8")

    def log(self, message):
        line = "[{}] {}".format(_now(), message)
        print(line, flush=True)
        self.handle.write(line + "\n")
        self.handle.flush()

    def close(self):
        self.handle.close()


def _holiday_stats(holiday_rows):
    """(rows, dates) in the window, all types -- before the type filter."""
    in_window = [
        row for row in holiday_rows
        if WINDOW_START <= row["date"] <= WINDOW_END
    ]
    return len(in_window), len({row["date"] for row in in_window})


def run_full(logger, db_path):
    """Rebuild the warehouse from the locked subset. Returns exit code."""
    started = time.perf_counter()
    started_at = _now()
    tmp_path = db_path.with_name(db_path.stem + ".tmp.sqlite")
    if tmp_path.exists():
        tmp_path.unlink()

    timer = time.perf_counter()
    data, reports = extract_all()
    extract_seconds = time.perf_counter() - timer
    logger.log("extract: {} sales rows, {} reference files "
               "({:.2f}s)".format(
                   reports["sales"]["rows_read"],
                   len(reports["reference_files"]), extract_seconds))

    timer = time.perf_counter()
    oil_prices, oil_filled = forward_fill_oil(data["oil_raw"])
    events, kept_rows, kept_dates = kept_holiday_events(data["holiday_rows"])
    medians = store_medians(data["transactions"])
    fact_rows, tstats = build_fact_rows(
        data["sales"], data["stores"], data["transactions"],
        oil_prices, events, medians)
    transform_seconds = time.perf_counter() - timer
    logger.log("transform: {} fact rows ({} zero-fill, {} fractional, "
               "{} truncated, {} traffic-filled) ({:.2f}s)".format(
                   len(fact_rows), tstats["zero_fill_rows"],
                   tstats["fractional_rows"], tstats["truncated_rows"],
                   tstats["traffic_filled_rows"], transform_seconds))

    holiday_rows_all, holiday_dates_all = _holiday_stats(data["holiday_rows"])
    stats = {
        "extracted_sales": reports["sales"]["rows_read"],
        "staged_sales": reports["sales"]["rows_read"],
        "zero_fill_rows": tstats["zero_fill_rows"],
        "fractional_rows": tstats["fractional_rows"],
        "truncated_rows": tstats["truncated_rows"],
        "round_to_zero_rows": tstats["round_to_zero_rows"],
        "oil_filled_days": oil_filled,
        "holiday_rows_all": holiday_rows_all,
        "holiday_dates_all": holiday_dates_all,
        "holiday_rows_kept": kept_rows,
        "holiday_dates_kept": kept_dates,
        "traffic_filled_rows": tstats["traffic_filled_rows"],
        "pairs_present": len({(s, i) for s, i, _ in data["sales"]}),
        "fact_rows_built": len(fact_rows),
        "prev_staged_rows": 0,
        "watermark": None,
    }

    timer = time.perf_counter()
    connection = connect(tmp_path)
    try:
        init_schema(connection)
        ref_counts = load_staging_reference(connection, data)
        load_staging_sales(connection, data["sales"])
        load_mart_fact(connection, fact_rows)
        load_mart_dimensions(connection, data)
        load_seconds = time.perf_counter() - timer
        logger.log("load: staging {} + fact {} rows ({:.2f}s)".format(
            ref_counts, len(fact_rows), load_seconds))

        timer = time.perf_counter()
        results = run_checks(connection, "full", stats, prev_mart_rows=0)
        check_seconds = time.perf_counter() - timer
        passed = sum(1 for r in results if r["passed"])
        for result in results:
            logger.log("  check {:<46} actual {:>8}  expected {:>8}  {}".format(
                result["name"], result["actual"], result["expected"],
                "PASS" if result["passed"] else "FAIL"))
        logger.log("checks: {}/{} passed ({:.2f}s)".format(
            passed, len(results), check_seconds))

        duration = time.perf_counter() - started
        if not all_passed(results):
            logger.log("FAILED: {} check(s) failed -- warehouse NOT replaced".format(
                len(results) - passed))
            connection.close()
            if tmp_path.exists():
                tmp_path.unlink()
            return 1
        record_run(connection, {
            "started_at": started_at,
            "finished_at": _now(),
            "mode": "full",
            "rows_extracted": stats["extracted_sales"],
            "rows_staged": stats["staged_sales"],
            "rows_mart": len(fact_rows),
            "zero_fill_rows": stats["zero_fill_rows"],
            "checks_passed": passed,
            "checks_failed": len(results) - passed,
            "duration_seconds": round(duration, 2),
            "watermark_date": max(r["date"] for r in fact_rows),
            "status": "success",
        })
        connection.commit()
    finally:
        connection.close()
    os.replace(tmp_path, db_path)
    logger.log("SUCCESS: full load complete in {:.2f}s -- mart has {} rows, "
               "watermark {}".format(
                   duration, len(fact_rows), max(r["date"] for r in fact_rows)))
    return 0


def archive_drop_files(drop_dir, logger):
    """Move processed drop files to incremental/archive/.

    A drop folder is a queue: once a file's rows are committed, the
    file moves to the archive so a later run does not re-read it (and
    does not trip the late-data guard on its own already-loaded rows).
    """
    archive_dir = drop_dir / "archive"
    archive_dir.mkdir(parents=True, exist_ok=True)
    moved = []
    for path in sorted(drop_dir.glob("sales_*.csv")):
        target = archive_dir / "{}_{}".format(
            datetime.now().strftime("%Y%m%d%H%M%S"), path.name)
        path.rename(target)
        moved.append(path.name)
    if moved:
        logger.log("archived {} processed drop file(s): {}".format(
            len(moved), ", ".join(moved)))
    return moved


def run_incremental(logger, db_path=None):
    """Load only data newer than the watermark. Returns exit code."""
    db_path = Path(db_path) if db_path else DB_PATH
    if not db_path.exists():
        logger.log("ERROR: warehouse not found at {} -- run --full first".format(db_path))
        return 2
    started = time.perf_counter()
    started_at = _now()

    connection = connect(db_path)
    try:
        watermark = get_watermark(connection)
        if watermark is None:
            logger.log("ERROR: warehouse is empty -- run --full first")
            return 2
        prev_mart = connection.execute(
            "SELECT COUNT(*) FROM fact_daily_sales").fetchone()[0]
        prev_staged = connection.execute(
            "SELECT COUNT(*) FROM stg_sales").fetchone()[0]
        pair_floors = get_pair_max_dates(connection)
    finally:
        connection.close()
    logger.log("incremental: watermark is {} (mart has {} rows)".format(
        watermark, prev_mart))

    timer = time.perf_counter()
    data, reports = extract_all(watermark=watermark)
    drop_sales, drop_reports = extract_incremental_drops(watermark=watermark)
    new_sales = dict(data["sales"])
    for key, value in drop_sales.items():
        new_sales[key] = value
    extract_seconds = time.perf_counter() - timer
    logger.log("extract: {} new rows from the subset file, {} from {} drop "
               "file(s) ({:.2f}s)".format(
                   len(data["sales"]), len(drop_sales), len(drop_reports),
                   extract_seconds))

    if not new_sales:
        logger.log("no new data: warehouse already up to date at {}".format(watermark))
        connection = connect(db_path)
        try:
            stats = {
                "extracted_sales": 0, "staged_sales": 0, "zero_fill_rows": 0,
                "fractional_rows": 0, "truncated_rows": 0,
                "round_to_zero_rows": 0, "oil_filled_days": 0,
                "holiday_rows_all": 0, "holiday_dates_all": 0,
                "holiday_rows_kept": 0, "holiday_dates_kept": 0,
                "traffic_filled_rows": 0, "pairs_present": 0,
                "fact_rows_built": 0, "prev_staged_rows": prev_staged,
                "watermark": watermark,
            }
            results = run_checks(connection, "incremental", stats,
                                 prev_mart_rows=prev_mart)
            passed = sum(1 for r in results if r["passed"])
            logger.log("checks: {}/{} passed (no-op run)".format(passed, len(results)))
            if not all_passed(results):
                return 1
            record_run(connection, {
                "started_at": started_at, "finished_at": _now(),
                "mode": "incremental", "rows_extracted": 0, "rows_staged": 0,
                "rows_mart": prev_mart, "zero_fill_rows": 0,
                "checks_passed": passed, "checks_failed": 0,
                "duration_seconds": round(time.perf_counter() - started, 2),
                "watermark_date": watermark, "status": "success (no-op)",
            })
            connection.commit()
        finally:
            connection.close()
        return 0

    max_new_date = max(d for (_, _, d) in new_sales)
    timer = time.perf_counter()
    oil_prices, oil_filled = forward_fill_oil(
        data["oil_raw"], end_date=max(WINDOW_END, max_new_date))
    events, kept_rows, kept_dates = kept_holiday_events(data["holiday_rows"])
    medians = store_medians(data["transactions"])
    fact_rows, tstats = build_fact_rows(
        new_sales, data["stores"], data["transactions"],
        oil_prices, events, medians, pair_floors=pair_floors)
    transform_seconds = time.perf_counter() - timer
    logger.log("transform: {} new fact rows ({} zero-fill) ({:.2f}s)".format(
        len(fact_rows), tstats["zero_fill_rows"], transform_seconds))

    holiday_rows_all, holiday_dates_all = _holiday_stats(data["holiday_rows"])
    stats = {
        "extracted_sales": len(new_sales),
        "staged_sales": len(new_sales),
        "zero_fill_rows": tstats["zero_fill_rows"],
        "fractional_rows": tstats["fractional_rows"],
        "truncated_rows": tstats["truncated_rows"],
        "round_to_zero_rows": tstats["round_to_zero_rows"],
        "oil_filled_days": oil_filled,
        "holiday_rows_all": holiday_rows_all,
        "holiday_dates_all": holiday_dates_all,
        "holiday_rows_kept": kept_rows,
        "holiday_dates_kept": kept_dates,
        "traffic_filled_rows": tstats["traffic_filled_rows"],
        "pairs_present": len({(s, i) for s, i, _ in new_sales}),
        "fact_rows_built": len(fact_rows),
        "prev_staged_rows": prev_staged,
        "watermark": watermark,
    }

    connection = connect(db_path)
    try:
        timer = time.perf_counter()
        load_staging_reference(connection, data)
        load_staging_sales(connection, new_sales)
        load_mart_fact(connection, fact_rows)
        load_mart_dimensions(connection, data)
        load_seconds = time.perf_counter() - timer
        logger.log("load: staged {} new sales rows, {} new fact rows "
                   "({:.2f}s)".format(len(new_sales), len(fact_rows), load_seconds))

        timer = time.perf_counter()
        results = run_checks(connection, "incremental", stats,
                             prev_mart_rows=prev_mart)
        check_seconds = time.perf_counter() - timer
        passed = sum(1 for r in results if r["passed"])
        for result in results:
            logger.log("  check {:<46} actual {:>8}  expected {:>8}  {}".format(
                result["name"], result["actual"], result["expected"],
                "PASS" if result["passed"] else "FAIL"))
        logger.log("checks: {}/{} passed ({:.2f}s)".format(
            passed, len(results), check_seconds))

        duration = time.perf_counter() - started
        if not all_passed(results):
            connection.rollback()
            logger.log("FAILED: {} check(s) failed -- rolled back, warehouse "
                       "unchanged".format(len(results) - passed))
            return 1
        new_watermark = max(r["date"] for r in fact_rows)
        record_run(connection, {
            "started_at": started_at, "finished_at": _now(),
            "mode": "incremental",
            "rows_extracted": stats["extracted_sales"],
            "rows_staged": stats["staged_sales"],
            "rows_mart": prev_mart + len(fact_rows),
            "zero_fill_rows": stats["zero_fill_rows"],
            "checks_passed": passed,
            "checks_failed": len(results) - passed,
            "duration_seconds": round(duration, 2),
            "watermark_date": new_watermark,
            "status": "success",
        })
        connection.commit()
    finally:
        connection.close()
    archive_drop_files(INCREMENTAL_DIR, logger)
    logger.log("SUCCESS: incremental load complete in {:.2f}s -- mart now has "
               "{} rows, watermark {}".format(
                   duration, prev_mart + len(fact_rows), new_watermark))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Favorita ETL pipeline: extract -> transform -> load "
                    "-> checks, full or incremental.")
    parser.add_argument("--full", action="store_true",
                        help="rebuild the warehouse from scratch")
    parser.add_argument("--db", type=Path, default=DB_PATH,
                        help="warehouse SQLite path (default: %(default)s)")
    args = parser.parse_args(argv)
    ensure_directories()
    logger = Logger()
    try:
        logger.log("pipeline start (mode: {})".format(
            "full" if args.full else "incremental"))
        if args.full:
            return run_full(logger, args.db)
        return run_incremental(logger, args.db)
    except ExtractError as exc:
        logger.log("ERROR: {}".format(exc))
        return 2
    finally:
        logger.close()


if __name__ == "__main__":
    sys.exit(main())
