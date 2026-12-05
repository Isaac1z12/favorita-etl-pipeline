"""Checks: data quality gates that run after every load.

Each check returns {"name", "expected", "actual", "passed", "detail"}.
The pipeline only commits a run when every check passes; a failure
rolls the run back and exits non-zero, so the warehouse is never left
half-loaded. Counts are compared against the locked EXPECTED values
from config, so a wrong input file fails loudly instead of silently
producing a different warehouse.
"""

from config import EXPECTED, WINDOW_START


def _result(name, expected, actual, detail=""):
    return {
        "name": name,
        "expected": expected,
        "actual": actual,
        "passed": actual == expected,
        "detail": detail,
    }


def run_checks(connection, mode, stats, prev_mart_rows=0):
    """Run all checks. ``stats`` comes from the run itself:

    - extracted_sales: sales rows extracted this run
    - staged_sales: rows written to stg_sales this run
    - zero_fill_rows: zero-fill rows built this run
    - fractional_rows / truncated_rows / round_to_zero_rows
    - oil_filled_days / holiday_rows_all / holiday_dates_all
    - holiday_rows_kept / holiday_dates_kept / traffic_filled_rows
    - fact_rows_built: fact rows built this run
    - pairs_present: (store, item) pairs in this run's sales

    ``prev_mart_rows`` is the fact row count before this run (0 on a
    full run). Full-run expectations are the locked counts; incremental
    expectations are deltas against the previous mart.
    """
    results = []
    fact_rows = connection.execute(
        "SELECT COUNT(*) FROM fact_daily_sales").fetchone()[0]
    staged_rows = connection.execute(
        "SELECT COUNT(*) FROM stg_sales").fetchone()[0]

    if mode == "full":
        results.append(_result(
            "staging sales rows", EXPECTED["subset_rows"],
            staged_rows, "stg_sales must hold the whole locked subset"))
        results.append(_result(
            "mart fact rows", EXPECTED["densified_rows"], fact_rows,
            "124,007 = 113,906 sales rows + 10,101 zero-fill rows"))
        results.append(_result(
            "zero-fill rows", EXPECTED["zero_fill_rows"],
            stats["zero_fill_rows"],
            "only on days the store was open (transactions.csv)"))
        results.append(_result(
            "fractional sales rows rounded", EXPECTED["fractional_sales_rows"],
            stats["fractional_rows"], "weighed goods sold by weight"))
        results.append(_result(
            "fractional rows rounded to 0", EXPECTED["fractional_round_to_zero_rows"],
            stats["round_to_zero_rows"]))
        results.append(_result(
            "negative sales rows truncated", EXPECTED["negative_sales_rows"],
            stats["truncated_rows"], "returns truncated to 0"))
        results.append(_result(
            "oil price days forward-filled", EXPECTED["oil_forward_filled_days"],
            stats["oil_filled_days"]))
        results.append(_result(
            "holiday rows in window (all types)",
            EXPECTED["holiday_rows_in_window_all_types"],
            stats["holiday_rows_all"]))
        results.append(_result(
            "holiday dates in window (all types)",
            EXPECTED["holiday_dates_in_window_all_types"],
            stats["holiday_dates_all"]))
        results.append(_result(
            "holiday rows kept after type filter",
            EXPECTED["holiday_rows_kept"], stats["holiday_rows_kept"],
            "Holiday / Event / Additional / Bridge only"))
        results.append(_result(
            "holiday dates kept after type filter",
            EXPECTED["holiday_dates_kept"], stats["holiday_dates_kept"]))
        results.append(_result(
            "foot-traffic rows filled with store median",
            EXPECTED["traffic_median_filled_rows"],
            stats["traffic_filled_rows"], "2016-01-02..04 have no transactions row"))
        results.append(_result(
            "(store, item) pairs present", EXPECTED["pairs_present"],
            stats["pairs_present"]))
    else:
        results.append(_result(
            "mart fact rows grew by built rows",
            prev_mart_rows + stats["fact_rows_built"], fact_rows,
            "incremental load must add exactly the rows it built"))
        results.append(_result(
            "staged sales grew by extracted rows",
            stats["prev_staged_rows"] + stats["extracted_sales"],
            staged_rows, "staging appends only new rows"))
        new_rows_after_watermark = connection.execute(
            "SELECT COUNT(*) FROM fact_daily_sales WHERE date > ?",
            (stats["watermark"],),
        ).fetchone()[0]
        results.append(_result(
            "new fact rows are all after the watermark",
            stats["fact_rows_built"], new_rows_after_watermark,
            "watermark was {}".format(stats["watermark"])))

    # Checks that apply to every run, full or incremental.
    null_keys = connection.execute(
        "SELECT COUNT(*) FROM fact_daily_sales WHERE date IS NULL "
        "OR store_id IS NULL OR sku_id IS NULL OR units_sold IS NULL"
    ).fetchone()[0]
    results.append(_result("fact rows with NULL keys", 0, null_keys))
    negative_units = connection.execute(
        "SELECT COUNT(*) FROM fact_daily_sales WHERE units_sold < 0"
    ).fetchone()[0]
    results.append(_result("fact rows with negative units", 0, negative_units))
    bad_oil = connection.execute(
        "SELECT COUNT(*) FROM fact_daily_sales WHERE oil_price <= 0"
    ).fetchone()[0]
    results.append(_result("fact rows with non-positive oil price", 0, bad_oil))
    bad_traffic = connection.execute(
        "SELECT COUNT(*) FROM fact_daily_sales WHERE foot_traffic < 0"
    ).fetchone()[0]
    results.append(_result("fact rows with negative foot traffic", 0, bad_traffic))
    duplicate_keys = connection.execute(
        "SELECT COUNT(*) FROM (SELECT date, store_id, sku_id "
        "FROM fact_daily_sales GROUP BY date, store_id, sku_id "
        "HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    results.append(_result("duplicate (date, store, item) keys", 0, duplicate_keys))
    out_of_window = connection.execute(
        "SELECT COUNT(*) FROM fact_daily_sales WHERE date < ?",
        (WINDOW_START,),
    ).fetchone()[0]
    results.append(_result(
        "fact rows before the window start", 0, out_of_window,
        "window starts {}".format(WINDOW_START)))
    dim_store = connection.execute("SELECT COUNT(*) FROM dim_store").fetchone()[0]
    results.append(_result("dim_store rows", 8, dim_store))
    dim_product = connection.execute("SELECT COUNT(*) FROM dim_product").fetchone()[0]
    results.append(_result("dim_product rows", 30, dim_product))
    return results


def all_passed(results):
    return all(result["passed"] for result in results)
