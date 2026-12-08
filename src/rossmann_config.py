"""Shared configuration for the Rossmann source of the ETL pipeline.

Rossmann is the pipeline's second source (German drugstore chain,
Kaggle competition "Rossmann Store Sales", mirrored at
``chakramlops/rossmann-store-sales-dataset``, Apache 2.0). It is kept
in its own config module on purpose: the Favorita numbers in
config.py stay untouched, and a wrong Rossmann file fails loudly
against the locked counts below instead of silently loading a
different warehouse.

Locked counts were measured from the downloaded files on 2026-12-08
(train.csv 1,017,209 rows, store.csv 1,115 rows) and are re-verified
by the checks on every full run.

Granularity warning (read this before joining anything): Rossmann is
store x day; Favorita is store x item x day. The two fact tables are
kept apart and never merged. Rossmann ``Sales`` is revenue in euros;
Favorita ``units_sold`` is a count of items. They are different
units and must never be summed or compared directly.
"""

from pathlib import Path

from config import DATA_DIR

ROSSMANN_RAW_DIR = DATA_DIR / "raw" / "rossmann"
ROSSMANN_INCREMENTAL_DIR = ROSSMANN_RAW_DIR / "incremental"
ROSSMANN_TRAIN_FILE = "train.csv"
ROSSMANN_STORE_FILE = "store.csv"

# --- Locked source -------------------------------------------------------
ROSSMANN_WINDOW_START = "2013-01-01"
ROSSMANN_WINDOW_END = "2015-07-31"
ROSSMANN_STORE_IDS = set(range(1, 1116))  # stores 1..1115, all in store.csv

ROSSMANN_TRAIN_HEADER = [
    "Store", "DayOfWeek", "Date", "Sales", "Customers",
    "Open", "Promo", "StateHoliday", "SchoolHoliday",
]
ROSSMANN_STORE_HEADER = [
    "Store", "StoreType", "Assortment", "CompetitionDistance",
    "CompetitionOpenSinceMonth", "CompetitionOpenSinceYear",
    "Promo2", "Promo2SinceWeek", "Promo2SinceYear", "PromoInterval",
]

# StateHoliday codes in train.csv: 0 = no holiday, a = public holiday,
# b = Easter Sunday, c = Christmas. Mapped to words by transform.
ROSSMANN_STATE_HOLIDAY_MAP = {
    "0": "None",
    "a": "Public",
    "b": "Easter",
    "c": "Christmas",
}

# --- Locked verification counts (full load) ------------------------------
# Measured 2026-12-08 from the mirror files, independently re-verified
# with a second scan that reconciles open + closed rows against the
# all-rows totals. Two levels are locked, because the pipeline drops
# closed days before building the mart:
#
# - *_rows_all: counts over ALL train.csv rows (extract level -- they
#   prove the source file is the expected file). Most public holidays
#   fall on closed days: only 694 of 20,260 'a' rows are on open days.
# - the plain counts: counts over OPEN rows only (mart level -- they
#   prove the fact table holds exactly the open days).
# open_rows is the fact row count: only rows with Open=1 become fact
# rows; closed days get no row at all (same convention as Favorita).
# missing_pairs_no_row counts (store, date) pairs absent from
# train.csv inside a store's own [first, last] date range --
# refurbishment closures; no row is invented for them, and the count
# is verified, not filled.
EXPECTED_ROSSMANN = {
    "train_rows": 1017209,
    "stores": 1115,
    "open_rows": 844392,
    "closed_rows_dropped": 172817,
    "missing_pairs_no_row": 33120,
    "promo_rows_all": 388080,
    "promo_rows": 376896,
    "state_holiday_a_rows_all": 20260,
    "state_holiday_a_rows": 694,
    "state_holiday_b_rows_all": 6690,
    "state_holiday_b_rows": 145,
    "state_holiday_c_rows_all": 4100,
    "state_holiday_c_rows": 71,
    "school_holiday_rows_all": 181721,
    "school_holiday_rows": 163457,
    "negative_sales_rows": 0,
    "open_zero_sales_days": 54,
    "open_zero_customer_days": 52,
    "missing_competition_distance_stores": 3,
}
