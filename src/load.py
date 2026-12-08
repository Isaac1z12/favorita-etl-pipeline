"""Load: write staging and mart tables into the SQLite warehouse.

Two layers, kept apart on purpose:

- Staging (stg_*) mirrors the source files as they arrived -- typed
  and deduped by extract, but otherwise untouched. Reloading staging
  never changes history: reference files are small, so they are fully
  re-staged on every run, while stg_sales is appended only with rows
  newer than the watermark.
- Mart (dim_*, fact_daily_sales) is the cleaned, densified model
  built by transform. A full run rebuilds it from scratch; an
  incremental run inserts only the new dates (INSERT OR REPLACE on
  the fact primary key makes a repeated run of the same drop a no-op).

Watermark: the maximum date in fact_daily_sales, read from the
pipeline_runs table (latest successful run). The load and the run
record commit in one transaction, so a run that fails its checks
rolls everything back -- the warehouse is never left half-loaded.
"""

import sqlite3
from pathlib import Path

from config import DB_PATH, LOCKED_ITEMS

SCHEMA_PATH = Path(__file__).resolve().parents[1] / "sql" / "schema.sql"


def connect(db_path=DB_PATH):
    connection = sqlite3.connect(str(db_path))
    connection.execute("PRAGMA foreign_keys = ON")
    return connection


def init_schema(connection):
    with SCHEMA_PATH.open("r", encoding="utf-8") as handle:
        connection.executescript(handle.read())


def get_watermark(connection):
    """Max date in the mart, or None if the warehouse is empty."""
    row = connection.execute(
        "SELECT MAX(date) FROM fact_daily_sales"
    ).fetchone()
    return row[0] if row and row[0] is not None else None


def get_pair_max_dates(connection):
    """{pair: max date in the mart} -- the per-pair floor for incremental
    densification (a pair's range extends past its old last sale)."""
    rows = connection.execute(
        "SELECT store_id, sku_id, MAX(date) FROM fact_daily_sales "
        "GROUP BY store_id, sku_id"
    ).fetchall()
    return {(store, item): max_date for store, item, max_date in rows}


def load_staging_reference(connection, data):
    """Fully re-stage the five small reference files. Returns row counts."""
    counts = {}
    connection.execute("DELETE FROM stg_stores")
    connection.executemany(
        "INSERT INTO stg_stores VALUES (?, ?, ?, ?, ?)",
        [(nbr, s["city"], s["state"], s["store_format"], s["cluster"])
         for nbr, s in sorted(data["stores"].items())],
    )
    counts["stg_stores"] = len(data["stores"])
    connection.execute("DELETE FROM stg_items")
    connection.executemany(
        "INSERT INTO stg_items VALUES (?, ?, ?, ?)",
        [(nbr, info["category"], info["class"], info["perishable"])
         for nbr, info in sorted(data["item_info"].items())],
    )
    counts["stg_items"] = len(data["item_info"])
    connection.execute("DELETE FROM stg_oil")
    connection.executemany(
        "INSERT INTO stg_oil VALUES (?, ?)",
        [(d, float(v) if v else None)
         for d, v in sorted(data["oil_raw"].items())],
    )
    counts["stg_oil"] = len(data["oil_raw"])
    connection.execute("DELETE FROM stg_holidays_events")
    connection.executemany(
        "INSERT INTO stg_holidays_events VALUES (?, ?, ?, ?, ?, ?)",
        [(r["date"], r["type"], r["locale"], r["locale_name"],
          r["description"], r["transferred"])
         for r in data["holiday_rows"]],
    )
    counts["stg_holidays_events"] = len(data["holiday_rows"])
    connection.execute("DELETE FROM stg_transactions")
    connection.executemany(
        "INSERT INTO stg_transactions VALUES (?, ?, ?)",
        [(d, store, visits)
         for (store, d), visits in sorted(data["transactions"].items())],
    )
    counts["stg_transactions"] = len(data["transactions"])
    return counts


def load_staging_sales(connection, sales):
    """Append cleaned raw sales rows to stg_sales. Returns rows inserted.

    INSERT OR REPLACE on the primary key makes re-running the same
    input a no-op instead of a duplicate.
    """
    connection.executemany(
        "INSERT OR REPLACE INTO stg_sales VALUES (?, ?, ?, ?, ?)",
        [(d, store, item, value, promo)
         for (store, item, d), (value, promo) in sorted(sales.items())],
    )
    return len(sales)


def load_mart_dimensions(connection, data):
    """(Re)build dim_store and dim_product from the reference data.

    Call AFTER the new fact rows are loaded: base_daily_units is the
    item's mean daily units over the whole mart, read straight from
    fact_daily_sales, so it stays correct as the mart grows. It is a
    fallback for lag features, never a model feature.
    """
    connection.execute("DELETE FROM dim_store")
    connection.executemany(
        "INSERT INTO dim_store VALUES (?, ?, ?, ?, ?)",
        [(nbr, s["city"], s["state"], s["store_format"], s["cluster"])
         for nbr, s in sorted(data["stores"].items())],
    )
    totals = {
        sku_id: (units, days)
        for sku_id, units, days in connection.execute(
            "SELECT sku_id, SUM(units_sold), COUNT(*) "
            "FROM fact_daily_sales GROUP BY sku_id"
        ).fetchall()
    }
    connection.execute("DELETE FROM dim_product")
    rows = []
    for nbr in sorted(LOCKED_ITEMS):
        info = data["item_info"][nbr]
        units, days = totals.get(nbr, (0, 0))
        rows.append((
            nbr,
            info["category"],
            info["perishable"],
            info["class"],
            round(units / days, 4) if days else 0.0,
        ))
    connection.executemany("INSERT INTO dim_product VALUES (?, ?, ?, ?, ?)", rows)
    return len(data["stores"]), len(rows)


def load_mart_fact(connection, fact_rows):
    """Insert fact rows (INSERT OR REPLACE: re-runs are no-ops)."""
    connection.executemany(
        "INSERT OR REPLACE INTO fact_daily_sales VALUES "
        "(?, ?, ?, ?, ?, ?, ?, ?)",
        [(r["date"], r["store_id"], r["sku_id"], r["units_sold"],
          r["foot_traffic"], r["oil_price"], r["local_event"],
          r["online_campaign"]) for r in fact_rows],
    )
    return len(fact_rows)


def ensure_pipeline_runs_source(connection):
    """Add the ``source`` column to pipeline_runs if it is missing.

    Warehouses built before the Rossmann source was added (2026-12-08)
    have no ``source`` column; the DEFAULT 'favorita' backfills their
    existing rows. Safe to call on every run.
    """
    columns = [row[1] for row in connection.execute(
        "PRAGMA table_info(pipeline_runs)").fetchall()]
    if "source" not in columns:
        connection.execute(
            "ALTER TABLE pipeline_runs ADD COLUMN source TEXT "
            "NOT NULL DEFAULT 'favorita'")


def record_run(connection, run):
    """Insert one row in pipeline_runs; returns its run_id.

    ``run`` may carry "source" ('favorita' or 'rossmann'); it
    defaults to 'favorita' so existing callers are unchanged.
    """
    cursor = connection.execute(
        "INSERT INTO pipeline_runs (started_at, finished_at, mode, "
        "rows_extracted, rows_staged, rows_mart, zero_fill_rows, "
        "checks_passed, checks_failed, duration_seconds, watermark_date, "
        "status, source) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        (run["started_at"], run.get("finished_at"), run["mode"],
         run.get("rows_extracted"), run.get("rows_staged"),
         run.get("rows_mart"), run.get("zero_fill_rows"),
         run.get("checks_passed"), run.get("checks_failed"),
         run.get("duration_seconds"), run.get("watermark_date"),
         run["status"], run.get("source", "favorita")),
    )
    return cursor.lastrowid
