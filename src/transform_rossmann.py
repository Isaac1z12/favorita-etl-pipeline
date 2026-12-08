"""Transform: pure cleaning functions for the Rossmann source.

Every function here is pure (no file or database access) so the whole
cleaning logic is unit-testable without touching real data. The rules
are deliberately small -- Rossmann arrives cleaner than Favorita, and
the honest thing is to say so instead of inventing cleaning steps:

- One row per store per day already exists in train.csv, so there is
  NO densification: a missing (store, date) pair (33,120 inside the
  stores' own date ranges -- refurbishment closures) gets no row at
  all, exactly like a closed day in Favorita.
- Closed days (Open=0, 172,817 rows) are dropped: they always have
  Sales=0 and Customers=0 in the source, so dropping them loses no
  information and keeps the fact table to open days only (844,392).
- ``Sales`` is revenue in euros, an integer, and is kept as-is. The
  only guard is a defensive one: a negative sale (0 rows in the real
  data) would be truncated to 0 and counted, mirroring Favorita.
- ``Customers`` is observed on every open day, so it is kept as-is;
  the 52 open days with 0 customers stay 0 -- no median fill, because
  there is no transactions file to take a median from and inventing
  one would be guessing.
- ``StateHoliday`` codes map to words: a -> Public, b -> Easter,
  c -> Christmas, 0 -> None.
- Store attributes (StoreType, Assortment, CompetitionDistance,
  Promo2, ...) live in dim_rossmann_store, not in the fact table.
"""

from rossmann_config import ROSSMANN_STATE_HOLIDAY_MAP


def map_state_holiday(code):
    """Map a Rossmann StateHoliday code to a word.

    'a' = public holiday, 'b' = Easter Sunday, 'c' = Christmas,
    '0' = no holiday. Anything else is a source error.
    """
    try:
        return ROSSMANN_STATE_HOLIDAY_MAP[code]
    except KeyError:
        raise ValueError(
            "unknown Rossmann StateHoliday code: {!r}".format(code))


def build_rossmann_fact_rows(sales, stores):
    """Build fact rows from extracted Rossmann sales.

    ``sales``: {(store, date): record dict} from extract_rossmann.
    ``stores``: {store_id: {...}} from extract_rossmann -- used only
    to prove every sales row belongs to a known store.

    Returns (fact_rows, stats) where each fact row is a dict with the
    mart columns (date, store_id, sales_eur, customers, promo,
    state_holiday, school_holiday) and stats counts closed rows
    dropped, promo rows, holiday rows by type, school-holiday rows,
    truncated negative rows, open days with zero sales and open days
    with zero customers.
    """
    stats = {
        "closed_rows_dropped": 0,
        "promo_rows": 0,
        "state_holiday_a_rows": 0,
        "state_holiday_b_rows": 0,
        "state_holiday_c_rows": 0,
        "school_holiday_rows": 0,
        "truncated_rows": 0,
        "open_zero_sales_days": 0,
        "open_zero_customer_days": 0,
    }
    fact_rows = []
    for (store, sale_date) in sorted(sales):
        record = sales[(store, sale_date)]
        if store not in stores:
            raise ValueError(
                "sales row for unknown Rossmann store {}".format(store))
        if record["open_flag"] == 0:
            stats["closed_rows_dropped"] += 1
            continue
        sales_eur = record["sales_eur"]
        if sales_eur < 0:
            sales_eur = 0
            stats["truncated_rows"] += 1
        if sales_eur == 0:
            stats["open_zero_sales_days"] += 1
        if record["customers"] == 0:
            stats["open_zero_customer_days"] += 1
        if record["promo"] == 1:
            stats["promo_rows"] += 1
        code = record["state_holiday"]
        if code == "a":
            stats["state_holiday_a_rows"] += 1
        elif code == "b":
            stats["state_holiday_b_rows"] += 1
        elif code == "c":
            stats["state_holiday_c_rows"] += 1
        if record["school_holiday"] == 1:
            stats["school_holiday_rows"] += 1
        fact_rows.append({
            "date": sale_date,
            "store_id": store,
            "sales_eur": sales_eur,
            "customers": record["customers"],
            "promo": record["promo"],
            "state_holiday": map_state_holiday(code),
            "school_holiday": record["school_holiday"],
        })
    return fact_rows, stats
