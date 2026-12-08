"""Extract: read the raw Rossmann CSVs into typed in-memory records.

Input: data/raw/rossmann/train.csv (1,017,209 rows, one per store per
day) and store.csv (1,115 stores), plus, on incremental runs, any
rossmann_sales_*.csv files in data/raw/rossmann/incremental/ (same
columns as train.csv).

Output: a dict of named record sets plus an extraction report. Like
the Favorita extract, this stage types the columns and verifies the
input against the locked source (1,115 stores, window dates, no
duplicate (store, date) keys, StateHoliday codes in {0, a, b, c}).
A row outside the locked scope is an extract error, not a silent
drop: the run stops instead of loading a different dataset.

Closed days (Open=0) are kept in the sales dict -- transform counts
and drops them, so the closed-row count is itself verified by the
checks. Missing (store, date) pairs (refurbishment closures) simply
have no row; nothing is invented for them.
"""

import csv
from datetime import date
from pathlib import Path

from rossmann_config import (
    ROSSMANN_INCREMENTAL_DIR,
    ROSSMANN_RAW_DIR,
    ROSSMANN_STORE_HEADER,
    ROSSMANN_STORE_IDS,
    ROSSMANN_TRAIN_HEADER,
    ROSSMANN_WINDOW_END,
    ROSSMANN_WINDOW_START,
)


class ExtractError(ValueError):
    """Raised when a source file is missing, malformed or out of scope."""


def _read_csv(path, expected_header):
    if not path.exists():
        raise ExtractError("missing source file: {}".format(path))
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != expected_header:
            raise ExtractError(
                "{}: expected header {} but got {}".format(
                    path.name, expected_header, reader.fieldnames)
            )
        return list(reader)


def read_rossmann_train_file(path):
    """Read one Rossmann sales file (train.csv or an incremental drop).

    Returns (sales, report) where sales maps (store, date) -> record
    dict {day_of_week, sales_eur, customers, open_flag, promo,
    state_holiday, school_holiday} and report counts rows read,
    duplicates, open/closed rows, promo rows, holiday rows, negative
    and zero rows. Duplicate (store, date) keys raise ExtractError:
    the source has exactly one row per store per day.
    """
    sales = {}
    report = {
        "file": path.name,
        "rows_read": 0,
        "duplicate_rows": 0,
        "open_rows": 0,
        "closed_rows": 0,
        "promo_rows": 0,
        "state_holiday_a_rows": 0,
        "state_holiday_b_rows": 0,
        "state_holiday_c_rows": 0,
        "school_holiday_rows": 0,
        "negative_rows": 0,
        "zero_sales_rows": 0,
        "zero_customer_rows": 0,
        "missing_pairs_no_row": 0,
    }
    # Per-store [min date, max date, row count], for the missing-pairs
    # count: (store, date) pairs absent inside a store's own date
    # range (refurbishment closures -- no row is invented for them).
    store_ranges = {}
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != ROSSMANN_TRAIN_HEADER:
            raise ExtractError(
                "{}: expected Rossmann train header but got {}".format(
                    path.name, reader.fieldnames)
            )
        for row in reader:
            report["rows_read"] += 1
            try:
                store = int(row["Store"])
                day_of_week = int(row["DayOfWeek"])
                sale_date = row["Date"]
                sales_eur = int(row["Sales"])
                customers = int(row["Customers"])
                open_flag = int(row["Open"])
                promo = int(row["Promo"])
                school = int(row["SchoolHoliday"])
            except (TypeError, ValueError) as exc:
                raise ExtractError(
                    "{} line {}: unparseable row {!r} ({})".format(
                        path.name, report["rows_read"], row, exc)
                )
            state_holiday = row["StateHoliday"]
            if state_holiday not in ("0", "a", "b", "c"):
                raise ExtractError(
                    "{} line {}: StateHoliday must be 0/a/b/c, got {!r}".format(
                        path.name, report["rows_read"], state_holiday)
                )
            for name, value in (("Open", open_flag), ("Promo", promo),
                                ("SchoolHoliday", school)):
                if value not in (0, 1):
                    raise ExtractError(
                        "{} line {}: {} must be 0/1, got {!r}".format(
                            path.name, report["rows_read"], name, value)
                    )
            if not 1 <= day_of_week <= 7:
                raise ExtractError(
                    "{} line {}: DayOfWeek must be 1..7, got {!r}".format(
                        path.name, report["rows_read"], day_of_week)
                )
            if (store not in ROSSMANN_STORE_IDS
                    or sale_date < ROSSMANN_WINDOW_START
                    or sale_date > ROSSMANN_WINDOW_END):
                raise ExtractError(
                    "{} line {}: row outside the locked Rossmann source "
                    "(stores 1..1115, {}..{})".format(
                        path.name, report["rows_read"],
                        ROSSMANN_WINDOW_START, ROSSMANN_WINDOW_END)
                )
            key = (store, sale_date)
            if key in sales:
                raise ExtractError(
                    "{}: duplicate (store, date) key {}".format(
                        path.name, key)
                )
            sales[key] = {
                "day_of_week": day_of_week,
                "sales_eur": sales_eur,
                "customers": customers,
                "open_flag": open_flag,
                "promo": promo,
                "state_holiday": state_holiday,
                "school_holiday": school,
            }
            entry = store_ranges.get(store)
            if entry is None:
                store_ranges[store] = [sale_date, sale_date, 1]
            else:
                if sale_date < entry[0]:
                    entry[0] = sale_date
                if sale_date > entry[1]:
                    entry[1] = sale_date
                entry[2] += 1
            if open_flag == 1:
                report["open_rows"] += 1
            else:
                report["closed_rows"] += 1
            if promo == 1:
                report["promo_rows"] += 1
            if state_holiday == "a":
                report["state_holiday_a_rows"] += 1
            elif state_holiday == "b":
                report["state_holiday_b_rows"] += 1
            elif state_holiday == "c":
                report["state_holiday_c_rows"] += 1
            if school == 1:
                report["school_holiday_rows"] += 1
            if sales_eur < 0:
                report["negative_rows"] += 1
            if sales_eur == 0:
                report["zero_sales_rows"] += 1
            if customers == 0:
                report["zero_customer_rows"] += 1
    missing = 0
    for low, high, count in store_ranges.values():
        low_parts = [int(part) for part in low.split("-")]
        high_parts = [int(part) for part in high.split("-")]
        span = (date(*high_parts) - date(*low_parts)).days + 1
        missing += span - count
    report["missing_pairs_no_row"] = missing
    return sales, report


def read_rossmann_stores(path):
    """Return {store_id: {...}} for all 1,115 stores in store.csv.

    CompetitionDistance is float-or-None (3 stores have none);
    Promo2SinceWeek / Promo2SinceYear / PromoInterval are empty
    exactly for the 544 stores with Promo2=0. Missing values stay
    None/empty -- they are recorded, not imputed.
    """
    stores = {}
    for row in _read_csv(path, ROSSMANN_STORE_HEADER):
        try:
            store = int(row["Store"])
            promo2 = int(row["Promo2"])
        except (TypeError, ValueError) as exc:
            raise ExtractError(
                "{}: unparseable store row {!r} ({})".format(
                    path.name, row, exc)
            )

        def _int_or_none(text):
            text = (text or "").strip()
            return int(text) if text else None

        def _float_or_none(text):
            text = (text or "").strip()
            return float(text) if text else None

        stores[store] = {
            "store_type": row["StoreType"],
            "assortment": row["Assortment"],
            "competition_distance": _float_or_none(
                row["CompetitionDistance"]),
            "competition_open_since_month": _int_or_none(
                row["CompetitionOpenSinceMonth"]),
            "competition_open_since_year": _int_or_none(
                row["CompetitionOpenSinceYear"]),
            "promo2": promo2,
            "promo2_since_week": _int_or_none(row["Promo2SinceWeek"]),
            "promo2_since_year": _int_or_none(row["Promo2SinceYear"]),
            "promo_interval": (row["PromoInterval"] or "").strip(),
        }
    missing = ROSSMANN_STORE_IDS - set(stores)
    if missing:
        raise ExtractError(
            "store.csv is missing Rossmann stores: {}".format(sorted(missing)))
    extra = set(stores) - ROSSMANN_STORE_IDS
    if extra:
        raise ExtractError(
            "store.csv has unexpected Rossmann stores: {}".format(sorted(extra)))
    return stores


def extract_rossmann_all(raw_dir=ROSSMANN_RAW_DIR, watermark=None):
    """Extract both Rossmann source files. Returns (data, reports).

    ``watermark`` (a 'YYYY-MM-DD' string or None) filters sales rows:
    only rows with date > watermark are returned, so an incremental
    run touches only new data. store.csv is always read in full -- it
    is small and defines the dimension.
    """
    data = {}
    reports = {}
    sales, report = read_rossmann_train_file(raw_dir / "train.csv")
    if watermark is not None:
        late = sum(1 for (_, d) in sales if d <= watermark)
        sales = {k: v for k, v in sales.items() if k[1] > watermark}
        report["rows_after_watermark"] = len(sales)
        report["rows_at_or_before_watermark"] = late
    data["sales"] = sales
    reports["sales"] = report
    data["stores"] = read_rossmann_stores(raw_dir / "store.csv")
    reports["reference_files"] = {"stores": len(data["stores"])}
    return data, reports


def extract_rossmann_drops(drop_dir=ROSSMANN_INCREMENTAL_DIR, watermark=None):
    """Read new Rossmann sales files dropped in data/raw/rossmann/incremental/.

    Files must be named rossmann_sales_*.csv with the same columns as
    train.csv. Returns (sales, reports) merged across files; an empty
    drop folder returns ({}, []). A file containing any row with date
    <= watermark is late data and raises ExtractError -- late rows need
    a full rebuild, not an incremental append.
    """
    sales = {}
    reports = []
    if not drop_dir.exists():
        return sales, reports
    for path in sorted(drop_dir.glob("rossmann_sales_*.csv")):
        file_sales, report = read_rossmann_train_file(path)
        if watermark is not None:
            late = [k for k in file_sales if k[1] <= watermark]
            if late:
                raise ExtractError(
                    "{}: {} rows on or before the watermark {} (e.g. {}) -- "
                    "late data needs a full rebuild (--full), it cannot be "
                    "appended incrementally".format(
                        path.name, len(late), watermark, late[0])
                )
        for key, value in file_sales.items():
            if key in sales:
                raise ExtractError(
                    "{}: duplicate (store, date) key {} across drop files".format(
                        path.name, key)
                )
            sales[key] = value
        reports.append(report)
    return sales, reports
