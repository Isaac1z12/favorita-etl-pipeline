"""Standard-library unit tests for the transform stage.

These tests only import the pure functions from transform (rounding,
oil forward-fill, holiday mapping, densification), so a broken cleaning
rule fails here in seconds, before anyone runs the full pipeline.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from transform import (  # noqa: E402
    build_fact_rows,
    forward_fill_oil,
    kept_holiday_events,
    local_event_for,
    round_units,
    store_medians,
)


class TestRoundUnits(unittest.TestCase):
    def test_halves_round_up(self):
        self.assertEqual(round_units(2.5), 3)
        self.assertEqual(round_units(0.5), 1)

    def test_below_half_rounds_to_zero(self):
        self.assertEqual(round_units(0.4), 0)
        self.assertEqual(round_units(0.1), 0)

    def test_whole_values_unchanged(self):
        self.assertEqual(round_units(7.0), 7)
        self.assertEqual(round_units(0.0), 0)


class TestForwardFillOil(unittest.TestCase):
    def test_fills_weekend_gap(self):
        raw = {"2016-01-01": "50.0", "2016-01-04": "52.0"}
        prices, filled = forward_fill_oil(raw, end_date="2016-01-05")
        self.assertEqual(prices["2016-01-01"], 50.0)
        self.assertEqual(prices["2016-01-02"], 50.0)  # Saturday
        self.assertEqual(prices["2016-01-03"], 50.0)  # Sunday
        self.assertEqual(prices["2016-01-04"], 52.0)
        self.assertEqual(prices["2016-01-05"], 52.0)
        self.assertEqual(filled, 3)

    def test_empty_value_counts_as_missing(self):
        raw = {"2016-01-01": "50.0", "2016-01-02": "", "2016-01-03": "51.0"}
        prices, filled = forward_fill_oil(raw, end_date="2016-01-03")
        self.assertEqual(prices["2016-01-02"], 50.0)
        self.assertEqual(filled, 1)


class TestHolidayMapping(unittest.TestCase):
    def test_national_beats_regional_and_local(self):
        rows = [
            {"date": "2017-06-29", "type": "Holiday", "locale": "National",
             "locale_name": "Ecuador", "description": "", "transferred": "False"},
            {"date": "2017-06-29", "type": "Holiday", "locale": "Regional",
             "locale_name": "Pichincha", "description": "", "transferred": "False"},
        ]
        events, kept, dates = kept_holiday_events(rows)
        self.assertEqual((kept, dates), (2, 1))
        store = {"city": "Quito", "state": "Pichincha"}
        self.assertEqual(local_event_for(store, "2017-06-29", events), "National")

    def test_transfer_and_work_day_are_excluded(self):
        rows = [
            {"date": "2017-06-28", "type": "Transfer", "locale": "National",
             "locale_name": "Ecuador", "description": "", "transferred": "False"},
            {"date": "2017-06-28", "type": "Work Day", "locale": "National",
             "locale_name": "Ecuador", "description": "", "transferred": "False"},
        ]
        events, kept, dates = kept_holiday_events(rows)
        self.assertEqual((kept, dates), (0, 0))
        store = {"city": "Quito", "state": "Pichincha"}
        self.assertEqual(local_event_for(store, "2017-06-28", events), "None")

    def test_regional_matches_state_local_matches_city(self):
        rows = [
            {"date": "2017-06-30", "type": "Holiday", "locale": "Regional",
             "locale_name": "Pichincha", "description": "", "transferred": "False"},
            {"date": "2017-06-30", "type": "Holiday", "locale": "Local",
             "locale_name": "Guayaquil", "description": "", "transferred": "False"},
        ]
        events, _, _ = kept_holiday_events(rows)
        quito = {"city": "Quito", "state": "Pichincha"}
        guayaquil = {"city": "Guayaquil", "state": "Guayas"}
        self.assertEqual(local_event_for(quito, "2017-06-30", events), "Regional")
        self.assertEqual(local_event_for(guayaquil, "2017-06-30", events), "Local")


class TestDensify(unittest.TestCase):
    """Zero-fill only on store-open days; real sales kept on closed days."""

    def setUp(self):
        self.stores = {
            1: {"city": "Quito", "state": "Pichincha"},
            2: {"city": "Guayaquil", "state": "Guayas"},
        }
        # Store 1 closed on 2016-01-03; store 2 open every day.
        self.transactions = {
            (1, "2016-01-01"): 100, (1, "2016-01-02"): 110,
            (1, "2016-01-04"): 120, (1, "2016-01-05"): 130,
            (2, "2016-01-01"): 200, (2, "2016-01-02"): 210,
            (2, "2016-01-03"): 220, (2, "2016-01-04"): 230,
            (2, "2016-01-05"): 240,
        }
        self.oil = {d: 50.0 for d in
                    ["2016-01-0{}".format(i) for i in range(1, 6)]}
        self.events = {}
        self.medians = store_medians(self.transactions)

    def test_zero_fill_only_on_open_days(self):
        sales = {
            (1, 100, "2016-01-01"): (2.5, "False"),
            (1, 100, "2016-01-02"): (0.4, "False"),
            (1, 100, "2016-01-05"): (5.0, "True"),
        }
        rows, stats = build_fact_rows(
            sales, self.stores, self.transactions, self.oil,
            self.events, self.medians)
        by_date = {r["date"]: r for r in rows}
        self.assertEqual(sorted(by_date), ["2016-01-01", "2016-01-02",
                                           "2016-01-04", "2016-01-05"])
        self.assertEqual(by_date["2016-01-01"]["units_sold"], 3)  # 2.5 -> 3
        self.assertEqual(by_date["2016-01-02"]["units_sold"], 0)  # 0.4 -> 0
        self.assertEqual(by_date["2016-01-04"]["units_sold"], 0)  # zero-fill
        self.assertEqual(by_date["2016-01-05"]["units_sold"], 5)
        self.assertEqual(by_date["2016-01-05"]["online_campaign"], 1)
        self.assertEqual(stats["zero_fill_rows"], 1)
        self.assertEqual(stats["fractional_rows"], 2)
        self.assertEqual(stats["round_to_zero_rows"], 1)
        self.assertNotIn("2016-01-03", by_date)  # closed day: no row at all

    def test_real_sale_kept_on_closed_day_with_median_traffic(self):
        sales = {(1, 200, "2016-01-03"): (7.0, "False")}
        rows, stats = build_fact_rows(
            sales, self.stores, self.transactions, self.oil,
            self.events, self.medians)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["units_sold"], 7)
        self.assertEqual(rows[0]["foot_traffic"], 115)  # store 1 median
        self.assertEqual(stats["traffic_filled_rows"], 1)

    def test_negative_sale_truncated_to_zero(self):
        sales = {(2, 100, "2016-01-02"): (-2.0, "False")}
        rows, stats = build_fact_rows(
            sales, self.stores, self.transactions, self.oil,
            self.events, self.medians)
        self.assertEqual(rows[0]["units_sold"], 0)
        self.assertEqual(stats["truncated_rows"], 1)

    def test_pair_floor_limits_incremental_densify(self):
        sales = {
            (1, 100, "2016-01-01"): (2.5, "False"),
            (1, 100, "2016-01-02"): (0.4, "False"),
            (1, 100, "2016-01-05"): (5.0, "True"),
        }
        rows, stats = build_fact_rows(
            sales, self.stores, self.transactions, self.oil,
            self.events, self.medians,
            pair_floors={(1, 100): "2016-01-02"})
        self.assertEqual([r["date"] for r in rows],
                         ["2016-01-04", "2016-01-05"])
        self.assertEqual(stats["zero_fill_rows"], 1)


if __name__ == "__main__":
    unittest.main()
