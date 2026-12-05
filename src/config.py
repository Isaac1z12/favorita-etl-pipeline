"""Shared configuration for the Favorita ETL pipeline.

One place for every number the pipeline treats as locked. The subset
(8 stores x 30 items, 2016-01-01..2017-08-15) and the verification
counts below were locked in week 4 of the retail project and re-verified
independently in week 5; the pipeline refuses to load data that does
not reproduce them, so a wrong input file fails loudly instead of
silently producing a different warehouse.
"""

from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT_DIR / "data"
RAW_DATA_DIR = DATA_DIR / "raw"
INCREMENTAL_DIR = RAW_DATA_DIR / "incremental"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
LOGS_DIR = ROOT_DIR / "logs"
DB_PATH = WAREHOUSE_DIR / "favorita_warehouse.sqlite"

# --- Locked subset -------------------------------------------------------
WINDOW_START = "2016-01-01"
WINDOW_END = "2017-08-15"
SPLIT_DATE = "2017-06-30"  # train <= this date; kept for reference only

STORES = {1, 12, 18, 28, 30, 31, 44, 51}
TARGET_FAMILIES = [
    "GROCERY I",
    "BEVERAGES",
    "CLEANING",
    "PRODUCE",
    "DAIRY",
    "BREAD/BAKERY",
]

# The 30 items: top 5 sellers in each of the 6 families by total unit
# sales in the window. Locked; extract verifies every sales row against it.
LOCKED_ITEMS = {
    264299, 265559, 314384, 314393, 364606, 502331, 559870, 564287,
    581078, 819932, 852110, 939207, 1047679, 1052563, 1239809, 1309246,
    1333307, 1346638, 1427659, 1430040, 1463992, 1463993, 1473474,
    1503844, 1503847, 1642399, 1695835, 1963265, 1963277, 1978835,
}

# Holiday types that count as a day off. "Work Day" and "Transfer" rows
# mark a moved workday, not a day off, so they are excluded from the
# local_event mapping (but they still count in the raw holiday row total).
KEPT_HOLIDAY_TYPES = {"Holiday", "Event", "Additional", "Bridge"}

# --- Locked verification counts (full load) ------------------------------
# subset_rows / train_rows / test_rows / pairs_present / zero_fill_rows /
# densified_rows / negative_sales_rows / onpromotion_true_rows are the
# week-4 counts, re-verified in week 5. fractional_sales_rows,
# truncated_negative_rows, traffic_median_filled_rows and
# oil_forward_filled_days are counted by transform on every run.
EXPECTED = {
    "subset_rows": 113906,
    "train_rows": 104477,
    "test_rows": 9429,
    "pairs_present": 225,
    "zero_fill_rows": 10101,
    "densified_rows": 124007,
    "negative_sales_rows": 3,
    "zero_sales_rows": 0,
    "onpromotion_true_rows": 15326,
    "fractional_sales_rows": 14537,
    "fractional_round_to_zero_rows": 13,
    "oil_forward_filled_days": 186,
    "holiday_rows_in_window_all_types": 116,
    "holiday_dates_in_window_all_types": 101,
    "holiday_rows_kept": 108,
    "holiday_dates_kept": 95,
    "traffic_median_filled_rows": 342,
}

RAW_FILES = [
    "subset_favorita_raw.csv",
    "stores.csv",
    "items.csv",
    "oil.csv",
    "holidays_events.csv",
    "transactions.csv",
]


def ensure_directories():
    for path in [RAW_DATA_DIR, INCREMENTAL_DIR, WAREHOUSE_DIR, LOGS_DIR]:
        path.mkdir(parents=True, exist_ok=True)
