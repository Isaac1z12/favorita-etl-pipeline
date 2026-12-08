"""Run the Rossmann branch of the ETL pipeline end to end.

Usage (from the project root):

    python3 src/run_rossmann.py --full     # rebuild the Rossmann tables
    python3 src/run_rossmann.py            # incremental: only new data (default)
    python3 src/run_rossmann.py --db path/to/other.sqlite

Stages, in order: extract -> transform -> load -> checks -> (commit).
Unlike the Favorita full run, which builds into a temporary database
and atomically replaces the warehouse file, the Rossmann full run
works IN PLACE: the warehouse file is shared with the Favorita tables,
so replacing it would wipe them. Instead the Rossmann tables are
cleared and rebuilt inside one transaction, and the run commits only
if every check passes -- a failed run rolls back and leaves both
sources untouched.

Incremental contract: new sales must arrive as
data/raw/rossmann/incremental/rossmann_sales_*.csv (same columns as
train.csv) with dates after the current Rossmann watermark (the max
date in fact_rossmann_daily_sales). Rows on or before the watermark
are late data: the run refuses them and tells you to run --full
instead. Re-running the same drop is a no-op.
"""

import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from checks import all_passed, run_rossmann_checks  # noqa: E402
from config import DB_PATH, ensure_directories  # noqa: E402
from extract import ExtractError as FavoritaExtractError  # noqa: E402
from extract_rossmann import (  # noqa: E402
    ExtractError as RossmannExtractError,
    extract_rossmann_all,
    extract_rossmann_drops,
)
from load import connect, ensure_pipeline_runs_source, init_schema, record_run  # noqa: E402
from load_rossmann import (  # noqa: E402
    clear_rossmann_tables,
    get_rossmann_watermark,
    load_mart_rossmann_dimensions,
    load_mart_rossmann_fact,
    load_staging_rossmann_sales,
    load_staging_rossmann_stores,
)
from rossmann_config import ROSSMANN_INCREMENTAL_DIR, ROSSMANN_RAW_DIR  # noqa: E402
from run_pipeline import Logger, archive_drop_files, _now  # noqa: E402
from transform_rossmann import build_rossmann_fact_rows  # noqa: E402


def _stats_from(reports, tstats, fact_rows, watermark, prev_staged_rows=0):
    """Assemble the stats dict run_rossmann_checks expects.

    Two count levels travel together: the ``*_rows_all`` counts come
    from the extract report (all train.csv rows -- they prove the
    source file is the expected file), while the plain counts come
    from transform (open rows only -- they prove the fact table holds
    exactly the open days).
    """
    sales_report = reports["sales"]
    return {
        "extracted_sales": sales_report["rows_read"],
        "staged_sales": sales_report["rows_read"],
        "closed_rows_dropped": tstats["closed_rows_dropped"],
        "promo_rows_all": sales_report["promo_rows"],
        "promo_rows": tstats["promo_rows"],
        "state_holiday_a_rows_all": sales_report["state_holiday_a_rows"],
        "state_holiday_a_rows": tstats["state_holiday_a_rows"],
        "state_holiday_b_rows_all": sales_report["state_holiday_b_rows"],
        "state_holiday_b_rows": tstats["state_holiday_b_rows"],
        "state_holiday_c_rows_all": sales_report["state_holiday_c_rows"],
        "state_holiday_c_rows": tstats["state_holiday_c_rows"],
        "school_holiday_rows_all": sales_report["school_holiday_rows"],
        "school_holiday_rows": tstats["school_holiday_rows"],
        "truncated_rows": tstats["truncated_rows"],
        "open_zero_sales_days": tstats["open_zero_sales_days"],
        "open_zero_customer_days": tstats["open_zero_customer_days"],
        "missing_pairs_no_row": sales_report.get("missing_pairs_no_row", 0),
        "fact_rows_built": len(fact_rows),
        "prev_staged_rows": prev_staged_rows,
        "watermark": watermark,
    }


def _log_checks(logger, results):
    passed = sum(1 for r in results if r["passed"])
    for result in results:
        logger.log("  check {:<46} actual {:>8}  expected {:>8}  {}".format(
            result["name"], result["actual"], result["expected"],
            "PASS" if result["passed"] else "FAIL"))
    return passed


def run_full(logger, db_path):
    """Rebuild the Rossmann tables in place. Returns exit code."""
    started = time.perf_counter()
    started_at = _now()

    timer = time.perf_counter()
    data, reports = extract_rossmann_all()
    extract_seconds = time.perf_counter() - timer
    logger.log("rossmann extract: {} sales rows, {} stores ({:.2f}s)".format(
        reports["sales"]["rows_read"], reports["reference_files"]["stores"],
        extract_seconds))

    timer = time.perf_counter()
    fact_rows, tstats = build_rossmann_fact_rows(
        data["sales"], data["stores"])
    transform_seconds = time.perf_counter() - timer
    logger.log("rossmann transform: {} fact rows ({} closed dropped, "
               "{} promo) ({:.2f}s)".format(
                   len(fact_rows), tstats["closed_rows_dropped"],
                   tstats["promo_rows"], transform_seconds))

    stats = _stats_from(reports, tstats, fact_rows, watermark=None)

    connection = connect(db_path)
    try:
        # Creates the Rossmann tables on first run; harmless on later
        # runs (IF NOT EXISTS). Also backfills pipeline_runs.source
        # for warehouses built before the Rossmann source existed.
        init_schema(connection)
        ensure_pipeline_runs_source(connection)
        connection.commit()

        timer = time.perf_counter()
        clear_rossmann_tables(connection)
        ref_counts = load_staging_rossmann_stores(connection, data["stores"])
        load_staging_rossmann_sales(connection, data["sales"])
        load_mart_rossmann_fact(connection, fact_rows)
        load_mart_rossmann_dimensions(connection, data["stores"])
        load_seconds = time.perf_counter() - timer
        logger.log("rossmann load: staging {} stores + {} sales rows, "
                   "fact {} rows ({:.2f}s)".format(
                       ref_counts, len(data["sales"]), len(fact_rows),
                       load_seconds))

        timer = time.perf_counter()
        results = run_rossmann_checks(connection, "full", stats,
                                      prev_mart_rows=0)
        check_seconds = time.perf_counter() - timer
        passed = _log_checks(logger, results)
        logger.log("rossmann checks: {}/{} passed ({:.2f}s)".format(
            passed, len(results), check_seconds))

        duration = time.perf_counter() - started
        if not all_passed(results):
            connection.rollback()
            logger.log("rossmann FAILED: {} check(s) failed -- rolled back, "
                       "warehouse unchanged".format(len(results) - passed))
            return 1
        record_run(connection, {
            "started_at": started_at,
            "finished_at": _now(),
            "mode": "full",
            "rows_extracted": stats["extracted_sales"],
            "rows_staged": stats["staged_sales"],
            "rows_mart": len(fact_rows),
            "zero_fill_rows": 0,
            "checks_passed": passed,
            "checks_failed": len(results) - passed,
            "duration_seconds": round(duration, 2),
            "watermark_date": max(r["date"] for r in fact_rows),
            "status": "success",
            "source": "rossmann",
        })
        connection.commit()
    finally:
        connection.close()
    logger.log("rossmann SUCCESS: full load complete in {:.2f}s -- mart has "
               "{} rows, watermark {}".format(
                   duration, len(fact_rows), max(r["date"] for r in fact_rows)))
    return 0


def run_incremental(logger, db_path=None):
    """Load only data newer than the Rossmann watermark. Returns exit code."""
    db_path = Path(db_path) if db_path else DB_PATH
    if not db_path.exists():
        logger.log("ERROR: warehouse not found at {} -- run --full first".format(db_path))
        return 2
    started = time.perf_counter()
    started_at = _now()

    connection = connect(db_path)
    try:
        init_schema(connection)
        ensure_pipeline_runs_source(connection)
        connection.commit()
        watermark = get_rossmann_watermark(connection)
        if watermark is None:
            logger.log("ERROR: Rossmann mart is empty -- run --full first")
            return 2
        prev_mart = connection.execute(
            "SELECT COUNT(*) FROM fact_rossmann_daily_sales").fetchone()[0]
        prev_staged = connection.execute(
            "SELECT COUNT(*) FROM stg_rossmann_sales").fetchone()[0]
    finally:
        connection.close()
    logger.log("rossmann incremental: watermark is {} (mart has {} rows)".format(
        watermark, prev_mart))

    timer = time.perf_counter()
    data, reports = extract_rossmann_all(watermark=watermark)
    drop_sales, drop_reports = extract_rossmann_drops(watermark=watermark)
    new_sales = dict(data["sales"])
    for key, value in drop_sales.items():
        new_sales[key] = value
    extract_seconds = time.perf_counter() - timer
    logger.log("rossmann extract: {} new rows from train.csv, {} from {} "
               "drop file(s) ({:.2f}s)".format(
                   len(data["sales"]), len(drop_sales), len(drop_reports),
                   extract_seconds))

    if not new_sales:
        logger.log("rossmann no new data: warehouse already up to date at {}".format(
            watermark))
        connection = connect(db_path)
        try:
            stats = {
                "extracted_sales": 0, "staged_sales": 0,
                "closed_rows_dropped": 0, "promo_rows": 0,
                "state_holiday_a_rows": 0, "state_holiday_b_rows": 0,
                "state_holiday_c_rows": 0, "school_holiday_rows": 0,
                "truncated_rows": 0, "open_zero_sales_days": 0,
                "open_zero_customer_days": 0, "missing_pairs_no_row": 0,
                "fact_rows_built": 0, "prev_staged_rows": prev_staged,
                "watermark": watermark,
            }
            results = run_rossmann_checks(connection, "incremental", stats,
                                          prev_mart_rows=prev_mart)
            passed = sum(1 for r in results if r["passed"])
            logger.log("rossmann checks: {}/{} passed (no-op run)".format(
                passed, len(results)))
            if not all_passed(results):
                return 1
            record_run(connection, {
                "started_at": started_at, "finished_at": _now(),
                "mode": "incremental", "rows_extracted": 0, "rows_staged": 0,
                "rows_mart": prev_mart, "zero_fill_rows": 0,
                "checks_passed": passed, "checks_failed": 0,
                "duration_seconds": round(time.perf_counter() - started, 2),
                "watermark_date": watermark, "status": "success (no-op)",
                "source": "rossmann",
            })
            connection.commit()
        finally:
            connection.close()
        return 0

    timer = time.perf_counter()
    fact_rows, tstats = build_rossmann_fact_rows(new_sales, data["stores"])
    transform_seconds = time.perf_counter() - timer
    logger.log("rossmann transform: {} new fact rows ({:.2f}s)".format(
        len(fact_rows), transform_seconds))

    stats = _stats_from(reports, tstats, fact_rows, watermark,
                        prev_staged_rows=prev_staged)
    stats["extracted_sales"] = len(new_sales)
    stats["staged_sales"] = len(new_sales)

    connection = connect(db_path)
    try:
        timer = time.perf_counter()
        load_staging_rossmann_stores(connection, data["stores"])
        load_staging_rossmann_sales(connection, new_sales)
        load_mart_rossmann_fact(connection, fact_rows)
        load_mart_rossmann_dimensions(connection, data["stores"])
        load_seconds = time.perf_counter() - timer
        logger.log("rossmann load: staged {} new sales rows, {} new fact "
                   "rows ({:.2f}s)".format(
                       len(new_sales), len(fact_rows), load_seconds))

        timer = time.perf_counter()
        results = run_rossmann_checks(connection, "incremental", stats,
                                      prev_mart_rows=prev_mart)
        check_seconds = time.perf_counter() - timer
        passed = _log_checks(logger, results)
        logger.log("rossmann checks: {}/{} passed ({:.2f}s)".format(
            passed, len(results), check_seconds))

        duration = time.perf_counter() - started
        if not all_passed(results):
            connection.rollback()
            logger.log("rossmann FAILED: {} check(s) failed -- rolled back, "
                       "warehouse unchanged".format(len(results) - passed))
            return 1
        new_watermark = max(r["date"] for r in fact_rows)
        record_run(connection, {
            "started_at": started_at, "finished_at": _now(),
            "mode": "incremental",
            "rows_extracted": stats["extracted_sales"],
            "rows_staged": stats["staged_sales"],
            "rows_mart": prev_mart + len(fact_rows),
            "zero_fill_rows": 0,
            "checks_passed": passed,
            "checks_failed": len(results) - passed,
            "duration_seconds": round(duration, 2),
            "watermark_date": new_watermark,
            "status": "success",
            "source": "rossmann",
        })
        connection.commit()
    finally:
        connection.close()
    archive_drop_files(ROSSMANN_INCREMENTAL_DIR, logger)
    logger.log("rossmann SUCCESS: incremental load complete in {:.2f}s -- "
               "mart now has {} rows, watermark {}".format(
                   duration, prev_mart + len(fact_rows), new_watermark))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Rossmann ETL branch: extract -> transform -> load "
                    "-> checks, full or incremental.")
    parser.add_argument("--full", action="store_true",
                        help="rebuild the Rossmann tables from scratch")
    parser.add_argument("--db", type=Path, default=DB_PATH,
                        help="warehouse SQLite path (default: %(default)s)")
    args = parser.parse_args(argv)
    ensure_directories()
    ROSSMANN_RAW_DIR.mkdir(parents=True, exist_ok=True)
    ROSSMANN_INCREMENTAL_DIR.mkdir(parents=True, exist_ok=True)
    logger = Logger()
    try:
        logger.log("rossmann pipeline start (mode: {})".format(
            "full" if args.full else "incremental"))
        if args.full:
            return run_full(logger, args.db)
        return run_incremental(logger, args.db)
    except (FavoritaExtractError, RossmannExtractError) as exc:
        logger.log("ERROR: {}".format(exc))
        return 2
    finally:
        logger.close()


if __name__ == "__main__":
    sys.exit(main())
