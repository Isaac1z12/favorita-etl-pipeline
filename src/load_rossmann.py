"""Load: write Rossmann staging and mart tables into the warehouse.

Same two-layer split as the Favorita load, in the same shared
warehouse file:

- Staging (stg_rossmann_*) mirrors the source files as they arrived.
  store.csv is fully re-staged on every run (small); stg_rossmann_sales
  is appended only with rows newer than the Rossmann watermark.
- Mart (dim_rossmann_store, fact_rossmann_daily_sales) is the cleaned
  model: one fact row per store x open day. A full run rebuilds the
  Rossmann tables from scratch (in place, inside one transaction --
  never by replacing the warehouse file, which would wipe the
  Favorita tables); an incremental run inserts only the new dates
  (INSERT OR REPLACE on the fact primary key makes a repeated run of
  the same drop a no-op).

Watermark: the maximum date in fact_rossmann_daily_sales, read from
the pipeline_runs table (latest successful Rossmann run).
"""

import sqlite3
from pathlib import Path

from config import DB_PATH
from load import connect


def get_rossmann_watermark(connection):
    """Max date in the Rossmann mart, or None if it is empty."""
    row = connection.execute(
        "SELECT MAX(date) FROM fact_rossmann_daily_sales"
    ).fetchone()
    return row[0] if row and row[0] is not None else None


def clear_rossmann_tables(connection):
    """Empty the Rossmann staging and mart tables (full rebuild only)."""
    for table in ("stg_rossmann_sales", "stg_rossmann_stores",
                  "fact_rossmann_daily_sales", "dim_rossmann_store"):
        connection.execute("DELETE FROM {}".format(table))


def load_staging_rossmann_stores(connection, stores):
    """Fully re-stage store.csv. Returns rows staged."""
    connection.execute("DELETE FROM stg_rossmann_stores")
    connection.executemany(
        "INSERT INTO stg_rossmann_stores VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(store_id, s["store_type"], s["assortment"],
          s["competition_distance"],
          s["competition_open_since_month"],
          s["competition_open_since_year"], s["promo2"],
          s["promo2_since_week"], s["promo2_since_year"],
          s["promo_interval"])
         for store_id, s in sorted(stores.items())],
    )
    return len(stores)


def load_staging_rossmann_sales(connection, sales):
    """Append sales rows to stg_rossmann_sales. Returns rows inserted.

    INSERT OR REPLACE on the primary key makes re-running the same
    input a no-op instead of a duplicate.
    """
    connection.executemany(
        "INSERT OR REPLACE INTO stg_rossmann_sales VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [(d, store, r["day_of_week"], r["sales_eur"], r["customers"],
          r["open_flag"], r["promo"], r["state_holiday"],
          r["school_holiday"])
         for (store, d), r in sorted(sales.items())],
    )
    return len(sales)


def load_mart_rossmann_dimensions(connection, stores):
    """(Re)build dim_rossmann_store from store.csv.

    Call AFTER the new fact rows are loaded: mean_daily_sales_eur is
    the store's mean daily revenue over the whole mart, read straight
    from fact_rossmann_daily_sales, so it stays correct as the mart
    grows. It is a fallback for lag features, never a model feature.
    """
    totals = {
        store_id: (sales, days)
        for store_id, sales, days in connection.execute(
            "SELECT store_id, SUM(sales_eur), COUNT(*) "
            "FROM fact_rossmann_daily_sales GROUP BY store_id"
        ).fetchall()
    }
    connection.execute("DELETE FROM dim_rossmann_store")
    rows = []
    for store_id in sorted(stores):
        s = stores[store_id]
        sales, days = totals.get(store_id, (0, 0))
        rows.append((
            store_id,
            s["store_type"], s["assortment"],
            s["competition_distance"],
            s["competition_open_since_month"],
            s["competition_open_since_year"], s["promo2"],
            s["promo2_since_week"], s["promo2_since_year"],
            s["promo_interval"],
            round(sales / days, 4) if days else 0.0,
        ))
    connection.executemany(
        "INSERT INTO dim_rossmann_store VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)
    return len(rows)


def load_mart_rossmann_fact(connection, fact_rows):
    """Insert fact rows (INSERT OR REPLACE: re-runs are no-ops)."""
    connection.executemany(
        "INSERT OR REPLACE INTO fact_rossmann_daily_sales VALUES "
        "(?, ?, ?, ?, ?, ?, ?)",
        [(r["date"], r["store_id"], r["sales_eur"], r["customers"],
          r["promo"], r["state_holiday"], r["school_holiday"])
         for r in fact_rows],
    )
    return len(fact_rows)
