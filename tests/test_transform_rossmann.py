"""Standard-library unit tests for the Rossmann transform stage.

These tests only import the pure functions from transform_rossmann,
so a broken cleaning rule fails here in seconds, before anyone runs
the full pipeline.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from transform_rossmann import build_rossmann_fact_rows, map_state_holiday  # noqa: E402


class TestMapStateHoliday(unittest.TestCase):
    def test_all_four_codes(self):
        self.assertEqual(map_state_holiday("0"), "None")
        self.assertEqual(map_state_holiday("a"), "Public")
        self.assertEqual(map_state_holiday("b"), "Easter")
        self.assertEqual(map_state_holiday("c"), "Christmas")

    def test_unknown_code_raises(self):
        with self.assertRaises(ValueError):
            map_state_holiday("x")


def _record(sales=100, customers=50, open_flag=1, promo=0,
            state_holiday="0", school_holiday=0):
    return {
        "day_of_week": 1,
        "sales_eur": sales,
        "customers": customers,
        "open_flag": open_flag,
        "promo": promo,
        "state_holiday": state_holiday,
        "school_holiday": school_holiday,
    }


class TestBuildRossmannFactRows(unittest.TestCase):
    def setUp(self):
        self.stores = {1: {}, 2: {}}

    def test_closed_days_dropped_and_open_days_kept(self):
        sales = {
            (1, "2013-01-01"): _record(100, 50, 1),
            (1, "2013-01-02"): _record(0, 0, 0),  # closed: dropped
            (1, "2013-01-03"): _record(0, 10, 1),  # open, zero sales: kept
            (2, "2013-01-01"): _record(70, 30, 1),
        }
        rows, stats = build_rossmann_fact_rows(sales, self.stores)
        self.assertEqual(
            [(r["date"], r["store_id"]) for r in rows],
            [("2013-01-01", 1), ("2013-01-03", 1), ("2013-01-01", 2)])
        self.assertEqual(stats["closed_rows_dropped"], 1)
        self.assertEqual(stats["open_zero_sales_days"], 1)
        self.assertEqual(rows[1]["sales_eur"], 0)
        self.assertEqual(rows[1]["customers"], 10)

    def test_no_densification_for_missing_pairs(self):
        # Store 2 has rows on 01-01 and 01-03 but nothing on 01-02:
        # no zero row is invented for the gap.
        sales = {
            (2, "2013-01-01"): _record(50, 20, 1),
            (2, "2013-01-03"): _record(60, 25, 1),
        }
        rows, stats = build_rossmann_fact_rows(sales, self.stores)
        self.assertEqual(
            [(r["date"], r["store_id"]) for r in rows],
            [("2013-01-01", 2), ("2013-01-03", 2)])

    def test_promo_holiday_and_school_flags_mapped(self):
        sales = {
            (1, "2013-01-04"): _record(200, 80, 1, promo=1,
                                       state_holiday="a", school_holiday=1),
            (2, "2013-01-01"): _record(50, 20, 1, state_holiday="b"),
            (2, "2013-01-03"): _record(60, 25, 1, state_holiday="c"),
        }
        rows, stats = build_rossmann_fact_rows(sales, self.stores)
        by_key = {(r["date"], r["store_id"]): r for r in rows}
        self.assertEqual(by_key[("2013-01-04", 1)]["promo"], 1)
        self.assertEqual(by_key[("2013-01-04", 1)]["state_holiday"], "Public")
        self.assertEqual(by_key[("2013-01-04", 1)]["school_holiday"], 1)
        self.assertEqual(by_key[("2013-01-01", 2)]["state_holiday"], "Easter")
        self.assertEqual(by_key[("2013-01-03", 2)]["state_holiday"], "Christmas")
        self.assertEqual(stats["promo_rows"], 1)
        self.assertEqual(stats["state_holiday_a_rows"], 1)
        self.assertEqual(stats["state_holiday_b_rows"], 1)
        self.assertEqual(stats["state_holiday_c_rows"], 1)
        self.assertEqual(stats["school_holiday_rows"], 1)

    def test_negative_sale_truncated_to_zero(self):
        sales = {(1, "2013-01-01"): _record(-5, 50, 1)}
        rows, stats = build_rossmann_fact_rows(sales, self.stores)
        self.assertEqual(rows[0]["sales_eur"], 0)
        self.assertEqual(stats["truncated_rows"], 1)

    def test_unknown_store_raises(self):
        sales = {(99, "2013-01-01"): _record(100, 50, 1)}
        with self.assertRaises(ValueError):
            build_rossmann_fact_rows(sales, self.stores)


if __name__ == "__main__":
    unittest.main()
