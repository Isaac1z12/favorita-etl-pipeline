"""Extract: read the raw Favorita CSVs into typed in-memory records.

Input: the six files in data/raw/ (subset_favorita_raw.csv plus the five
small reference files) and, on incremental runs, any sales_*.csv files
in data/raw/incremental/ (same columns as the subset file).

Output: a dict of named record sets plus an extraction report
(row counts, and any rows rejected for being out of scope). Extract
does NOT clean values -- that is transform's job -- but it does type
the columns (dates stay strings, ids and counts become ints, unit
sales stay float) and it verifies every sales row against the locked
subset (8 stores, 30 items, window dates). A row outside the locked
scope is an extract error, not a silent drop: the run stops instead
of loading a different subset.
"""

import csv
from collections import defaultdict
from pathlib import Path

from config import (
    INCREMENTAL_DIR,
    LOCKED_ITEMS,
    RAW_DATA_DIR,
    STORES,
    WINDOW_END,
    WINDOW_START,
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
                    path.name, expected_header, reader.fieldnames
                )
            )
        return list(reader)


def read_sales_file(path):
    """Read one sales file (subset or incremental drop) with validation.

    Returns (sales, report) where sales maps
    (store, item, date) -> (unit_sales float, onpromotion str) and
    report counts rows read, duplicates (last row wins, as in the
    retail loader), out-of-scope rows and rows in each split.
    Duplicate keys are counted and the later row wins.
    """
    sales = {}
    report = {
        "file": path.name,
        "rows_read": 0,
        "duplicate_rows": 0,
        "out_of_scope_rows": 0,
        "negative_rows": 0,
        "zero_rows": 0,
        "promo_true_rows": 0,
    }
    with path.open("r", newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != ["date", "store_nbr", "item_nbr",
                                 "unit_sales", "onpromotion"]:
            raise ExtractError(
                "{}: expected sales header but got {}".format(
                    path.name, reader.fieldnames)
            )
        for row in reader:
            report["rows_read"] += 1
            try:
                sale_date = row["date"]
                store_nbr = int(row["store_nbr"])
                item_nbr = int(row["item_nbr"])
                value = float(row["unit_sales"])
            except (TypeError, ValueError) as exc:
                raise ExtractError(
                    "{} line {}: unparseable row {!r} ({})".format(
                        path.name, report["rows_read"], row, exc)
                )
            promo = row["onpromotion"]
            if promo not in ("True", "False"):
                raise ExtractError(
                    "{} line {}: onpromotion must be True/False, got {!r}".format(
                        path.name, report["rows_read"], promo)
                )
            if (store_nbr not in STORES or item_nbr not in LOCKED_ITEMS
                    or sale_date < WINDOW_START):
                # Dates after WINDOW_END are allowed: they are what an
                # incremental drop brings. Everything else is locked.
                report["out_of_scope_rows"] += 1
                continue
            key = (store_nbr, item_nbr, sale_date)
            if key in sales:
                report["duplicate_rows"] += 1
            sales[key] = (value, promo)
            if value < 0:
                report["negative_rows"] += 1
            if value == 0:
                report["zero_rows"] += 1
            if promo == "True":
                report["promo_true_rows"] += 1
    if report["out_of_scope_rows"]:
        raise ExtractError(
            "{}: {} rows outside the locked subset (8 stores x 30 items, "
            "from {}) -- refusing to load a different subset".format(
                path.name, report["out_of_scope_rows"], WINDOW_START)
        )
    return sales, report


def read_stores(path):
    """Return {store_nbr: {city, state, store_format, cluster}} (8 stores)."""
    stores = {}
    for row in _read_csv(path, ["store_nbr", "city", "state", "type", "cluster"]):
        store_nbr = int(row["store_nbr"])
        if store_nbr in STORES:
            stores[store_nbr] = {
                "city": row["city"],
                "state": row["state"],
                "store_format": row["type"],
                "cluster": int(row["cluster"]),
            }
    missing = STORES - set(stores)
    if missing:
        raise ExtractError("stores.csv is missing stores: {}".format(sorted(missing)))
    return stores


def read_items(path):
    """Return (family_of_item, item_info) for all items in items.csv."""
    family_of = {}
    info = {}
    for row in _read_csv(path, ["item_nbr", "family", "class", "perishable"]):
        item_nbr = int(row["item_nbr"])
        family_of[item_nbr] = row["family"]
        info[item_nbr] = {
            "category": row["family"],
            "perishable": int(row["perishable"]),
            "class": int(row["class"]),
        }
    missing = LOCKED_ITEMS - set(family_of)
    if missing:
        raise ExtractError("items.csv is missing locked items: {}".format(sorted(missing)))
    return family_of, info


def read_oil_raw(path):
    """Return {date_str: price_str-or-empty} for oil.csv."""
    raw = {}
    for row in _read_csv(path, ["date", "dcoilwtico"]):
        raw[row["date"]] = row["dcoilwtico"].strip()
    return raw


def read_holiday_rows(path):
    """Return the raw holiday rows (list of dicts, all types)."""
    return _read_csv(
        path,
        ["date", "type", "locale", "locale_name", "description", "transferred"],
    )


def read_transactions(path):
    """Return {(store_nbr, date_str): visits} for all rows in the file."""
    transactions = {}
    for row in _read_csv(path, ["date", "store_nbr", "transactions"]):
        transactions[(int(row["store_nbr"]), row["date"])] = int(row["transactions"])
    return transactions


def extract_all(raw_dir=RAW_DATA_DIR, watermark=None):
    """Extract every source file. Returns (data, reports).

    ``watermark`` (a 'YYYY-MM-DD' string or None) filters sales rows:
    only rows with date > watermark are returned, so an incremental
    run touches only new data. Reference files are always read in
    full -- they are small and define the dimensions.
    """
    data = {}
    reports = {}
    sales, report = read_sales_file(raw_dir / "subset_favorita_raw.csv")
    if watermark is not None:
        late = sum(1 for (_, _, d) in sales if d <= watermark)
        sales = {k: v for k, v in sales.items() if k[2] > watermark}
        report["rows_after_watermark"] = len(sales)
        report["rows_at_or_before_watermark"] = late
    data["sales"] = sales
    reports["sales"] = report
    data["stores"] = read_stores(raw_dir / "stores.csv")
    _, data["item_info"] = read_items(raw_dir / "items.csv")
    data["oil_raw"] = read_oil_raw(raw_dir / "oil.csv")
    data["holiday_rows"] = read_holiday_rows(raw_dir / "holidays_events.csv")
    data["transactions"] = read_transactions(raw_dir / "transactions.csv")
    reports["reference_files"] = {
        "stores": len(data["stores"]),
        "items": len(data["item_info"]),
        "oil_days": len(data["oil_raw"]),
        "holiday_rows": len(data["holiday_rows"]),
        "transaction_rows": len(data["transactions"]),
    }
    return data, reports


def extract_incremental_drops(drop_dir=INCREMENTAL_DIR, watermark=None):
    """Read new sales files dropped in data/raw/incremental/.

    Files must be named sales_*.csv with the same columns as the
    subset file. Returns (sales, reports) merged across files; an
    empty drop folder returns ({}, []). A file containing any row
    with date <= watermark is late data and raises ExtractError --
    late rows need a full rebuild, not an incremental append.
    """
    sales = {}
    reports = []
    if not drop_dir.exists():
        return sales, reports
    for path in sorted(drop_dir.glob("sales_*.csv")):
        file_sales, report = read_sales_file(path)
        if watermark is not None:
            late = [k for k in file_sales if k[2] <= watermark]
            if late:
                raise ExtractError(
                    "{}: {} rows on or before the watermark {} (e.g. {}) -- "
                    "late data needs a full rebuild (--full), it cannot be "
                    "appended incrementally".format(
                        path.name, len(late), watermark, late[0])
                )
        for key, value in file_sales.items():
            if key in sales:
                report["duplicate_rows"] = report.get("duplicate_rows", 0) + 1
            sales[key] = value
        reports.append(report)
    return sales, reports
