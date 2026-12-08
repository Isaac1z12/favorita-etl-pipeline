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


def run_rossmann_checks(connection, mode, stats, prev_mart_rows=0):
    """Run the Rossmann quality gates. ``stats`` comes from the run itself:

    - extracted_sales: sales rows extracted this run
    - staged_sales: rows written to stg_rossmann_sales this run
    - closed_rows_dropped / promo_rows / state_holiday_a/b/c_rows /
      school_holiday_rows / truncated_rows / open_zero_sales_days /
      open_zero_customer_days: transform counts for this run
    - fact_rows_built: fact rows built this run

    ``prev_mart_rows`` is the fact row count before this run (0 on a
    full run). Full-run expectations are the locked counts from
    rossmann_config; incremental expectations are deltas against the
    previous mart. Sales are revenue in euros -- the checks never
    compare them with Favorita unit counts.
    """
    from rossmann_config import EXPECTED_ROSSMANN, ROSSMANN_WINDOW_START

    results = []
    fact_rows = connection.execute(
        "SELECT COUNT(*) FROM fact_rossmann_daily_sales").fetchone()[0]
    staged_rows = connection.execute(
        "SELECT COUNT(*) FROM stg_rossmann_sales").fetchone()[0]

    if mode == "full":
        results.append(_result(
            "staging rossmann sales rows", EXPECTED_ROSSMANN["train_rows"],
            staged_rows, "stg_rossmann_sales must hold the whole train.csv"))
        results.append(_result(
            "mart rossmann fact rows", EXPECTED_ROSSMANN["open_rows"],
            fact_rows, "844,392 = 1,017,209 rows minus 172,817 closed days"))
        results.append(_result(
            "closed rows dropped", EXPECTED_ROSSMANN["closed_rows_dropped"],
            stats["closed_rows_dropped"], "Open=0 days get no fact row"))
        results.append(_result(
            "missing (store, date) pairs with no row",
            EXPECTED_ROSSMANN["missing_pairs_no_row"],
            stats["missing_pairs_no_row"],
            "refurbishment closures -- no row invented for them"))
        # Extract level (all train.csv rows): proves the source file is
        # the expected file. Mart level (open rows only): proves the
        # fact table holds exactly the open days. Most public holidays
        # fall on closed days, so the two levels differ sharply.
        results.append(_result(
            "promo rows in source file",
            EXPECTED_ROSSMANN["promo_rows_all"],
            stats["promo_rows_all"]))
        results.append(_result(
            "promo rows on open days", EXPECTED_ROSSMANN["promo_rows"],
            stats["promo_rows"]))
        results.append(_result(
            "state holiday 'a' (public) rows in source file",
            EXPECTED_ROSSMANN["state_holiday_a_rows_all"],
            stats["state_holiday_a_rows_all"]))
        results.append(_result(
            "state holiday 'a' (public) rows on open days",
            EXPECTED_ROSSMANN["state_holiday_a_rows"],
            stats["state_holiday_a_rows"]))
        results.append(_result(
            "state holiday 'b' (Easter) rows in source file",
            EXPECTED_ROSSMANN["state_holiday_b_rows_all"],
            stats["state_holiday_b_rows_all"]))
        results.append(_result(
            "state holiday 'b' (Easter) rows on open days",
            EXPECTED_ROSSMANN["state_holiday_b_rows"],
            stats["state_holiday_b_rows"]))
        results.append(_result(
            "state holiday 'c' (Christmas) rows in source file",
            EXPECTED_ROSSMANN["state_holiday_c_rows_all"],
            stats["state_holiday_c_rows_all"]))
        results.append(_result(
            "state holiday 'c' (Christmas) rows on open days",
            EXPECTED_ROSSMANN["state_holiday_c_rows"],
            stats["state_holiday_c_rows"]))
        results.append(_result(
            "school holiday rows in source file",
            EXPECTED_ROSSMANN["school_holiday_rows_all"],
            stats["school_holiday_rows_all"]))
        results.append(_result(
            "school holiday rows on open days",
            EXPECTED_ROSSMANN["school_holiday_rows"],
            stats["school_holiday_rows"]))
        results.append(_result(
            "negative sales rows truncated",
            EXPECTED_ROSSMANN["negative_sales_rows"],
            stats["truncated_rows"]))
        results.append(_result(
            "open days with zero sales",
            EXPECTED_ROSSMANN["open_zero_sales_days"],
            stats["open_zero_sales_days"]))
        results.append(_result(
            "open days with zero customers",
            EXPECTED_ROSSMANN["open_zero_customer_days"],
            stats["open_zero_customer_days"]))
    else:
        results.append(_result(
            "mart rossmann fact rows grew by built rows",
            prev_mart_rows + stats["fact_rows_built"], fact_rows,
            "incremental load must add exactly the rows it built"))
        results.append(_result(
            "staged rossmann sales grew by extracted rows",
            stats["prev_staged_rows"] + stats["extracted_sales"],
            staged_rows, "staging appends only new rows"))
        new_rows_after_watermark = connection.execute(
            "SELECT COUNT(*) FROM fact_rossmann_daily_sales WHERE date > ?",
            (stats["watermark"],),
        ).fetchone()[0]
        results.append(_result(
            "new rossmann fact rows are all after the watermark",
            stats["fact_rows_built"], new_rows_after_watermark,
            "watermark was {}".format(stats["watermark"])))

    # Checks that apply to every run, full or incremental.
    null_keys = connection.execute(
        "SELECT COUNT(*) FROM fact_rossmann_daily_sales WHERE date IS NULL "
        "OR store_id IS NULL OR sales_eur IS NULL OR customers IS NULL"
    ).fetchone()[0]
    results.append(_result("rossmann fact rows with NULL keys", 0, null_keys))
    negative_sales = connection.execute(
        "SELECT COUNT(*) FROM fact_rossmann_daily_sales WHERE sales_eur < 0"
    ).fetchone()[0]
    results.append(_result("rossmann fact rows with negative sales", 0, negative_sales))
    negative_customers = connection.execute(
        "SELECT COUNT(*) FROM fact_rossmann_daily_sales WHERE customers < 0"
    ).fetchone()[0]
    results.append(_result("rossmann fact rows with negative customers", 0, negative_customers))
    duplicate_keys = connection.execute(
        "SELECT COUNT(*) FROM (SELECT date, store_id "
        "FROM fact_rossmann_daily_sales GROUP BY date, store_id "
        "HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    results.append(_result("duplicate (date, store) keys", 0, duplicate_keys))
    out_of_window = connection.execute(
        "SELECT COUNT(*) FROM fact_rossmann_daily_sales WHERE date < ?",
        (ROSSMANN_WINDOW_START,),
    ).fetchone()[0]
    results.append(_result(
        "rossmann fact rows before the window start", 0, out_of_window,
        "window starts {}".format(ROSSMANN_WINDOW_START)))
    dim_stores = connection.execute(
        "SELECT COUNT(*) FROM dim_rossmann_store").fetchone()[0]
    results.append(_result("dim_rossmann_store rows", 1115, dim_stores))
    return results


def all_passed(results):
    return all(result["passed"] for result in results)
