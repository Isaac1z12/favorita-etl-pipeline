"""End-to-end tests for the Rossmann branch on a tiny synthetic fixture.

These tests drive extract -> transform -> load -> checks directly
against a temporary database (they do not call run_rossmann.main,
whose paths are rooted at the real project). The full-run locked
counts (1,017,209 / 844,392) are NOT asserted here -- no synthetic
fixture can reproduce them; they are verified by the real end-to-end
run. What is asserted here is the mechanism: closed-day dropping,
no densification, incremental growth, late-data rejection, and
idempotent re-runs.
"""

import csv
import shutil
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from checks import all_passed, run_rossmann_checks  # noqa: E402
from extract_rossmann import (  # noqa: E402
    ExtractError,
    extract_rossmann_all,
    extract_rossmann_drops,
)
from load import connect, init_schema  # noqa: E402
from load_rossmann import (  # noqa: E402
    get_rossmann_watermark,
    load_mart_rossmann_dimensions,
    load_mart_rossmann_fact,
    load_staging_rossmann_sales,
    load_staging_rossmann_stores,
)
from transform_rossmann import build_rossmann_fact_rows  # noqa: E402

TRAIN_HEADER = ["Store", "DayOfWeek", "Date", "Sales", "Customers",
                "Open", "Promo", "StateHoliday", "SchoolHoliday"]
STORE_HEADER = ["Store", "StoreType", "Assortment", "CompetitionDistance",
                "CompetitionOpenSinceMonth", "CompetitionOpenSinceYear",
                "Promo2", "Promo2SinceWeek", "Promo2SinceYear",
                "PromoInterval"]


def _write_csv(path, header, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


class RossmannFixtureTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.raw = self.tmp / "data" / "raw" / "rossmann"
        self.raw.mkdir(parents=True)
        (self.raw / "incremental").mkdir()
        self.db_path = self.tmp / "warehouse.sqlite"

        _write_csv(self.raw / "store.csv", STORE_HEADER, [
            [1, "c", "a", "1270.0", "9", "2008", "0", "", "", ""],
            [2, "a", "c", "", "", "", "1", "13", "2015", "Jan,Apr,Jul,Oct"],
            [3, "d", "a", "500.0", "3", "2010", "0", "", "", ""],
        ] + [[s, "c", "a", "100.0", "1", "2000", "0", "", "", ""]
             for s in range(4, 1116)])
        _write_csv(self.raw / "train.csv", TRAIN_HEADER, [
            [1, 2, "2013-01-01", 100, 50, 1, 0, "0", 0],
            [1, 3, "2013-01-02", 0, 0, 0, 0, "0", 0],
            [1, 4, "2013-01-03", 0, 10, 1, 0, "0", 0],
            [1, 5, "2013-01-04", 200, 80, 1, 1, "a", 1],
            [2, 2, "2013-01-01", 50, 20, 1, 0, "b", 0],
            # Store 2 has no row at all on 2013-01-02: no row invented.
            [2, 4, "2013-01-03", 60, 25, 1, 1, "c", 1],
            [3, 3, "2013-01-02", 70, 30, 1, 0, "0", 0],
        ])

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def _full_build(self):
        """Run extract -> transform -> load into the temp DB."""
        data, reports = extract_rossmann_all(raw_dir=self.raw)
        fact_rows, tstats = build_rossmann_fact_rows(
            data["sales"], data["stores"])
        conn = connect(self.db_path)
        try:
            init_schema(conn)
            load_staging_rossmann_stores(conn, data["stores"])
            load_staging_rossmann_sales(conn, data["sales"])
            load_mart_rossmann_fact(conn, fact_rows)
            load_mart_rossmann_dimensions(conn, data["stores"])
            conn.commit()
        finally:
            conn.close()
        return data, reports, fact_rows, tstats

    def _mart_rows(self):
        conn = sqlite3.connect(str(self.db_path))
        try:
            return conn.execute(
                "SELECT date, store_id, sales_eur, customers, promo, "
                "state_holiday, school_holiday "
                "FROM fact_rossmann_daily_sales ORDER BY date, store_id"
            ).fetchall()
        finally:
            conn.close()

    def test_full_build_drops_closed_days_and_never_densifies(self):
        data, reports, fact_rows, tstats = self._full_build()
        self.assertEqual(reports["sales"]["rows_read"], 7)
        self.assertEqual(reports["sales"]["missing_pairs_no_row"], 1)
        self.assertEqual(len(fact_rows), 6)
        self.assertEqual(tstats["closed_rows_dropped"], 1)
        self.assertEqual(tstats["open_zero_sales_days"], 1)
        rows = {(r[0], r[1]): r for r in self._mart_rows()}
        self.assertEqual(len(rows), 6)
        # Closed day has no row; the missing day has no row either.
        self.assertNotIn(("2013-01-02", 1), rows)
        self.assertNotIn(("2013-01-02", 2), rows)
        # Zero-sale open day is kept, with its observed customers.
        self.assertEqual(rows[("2013-01-03", 1)][2], 0)
        self.assertEqual(rows[("2013-01-03", 1)][3], 10)
        # Holiday codes mapped to words; promo and school flags kept.
        self.assertEqual(rows[("2013-01-04", 1)][5], "Public")
        self.assertEqual(rows[("2013-01-04", 1)][4], 1)
        self.assertEqual(rows[("2013-01-04", 1)][6], 1)
        self.assertEqual(rows[("2013-01-01", 2)][5], "Easter")
        self.assertEqual(rows[("2013-01-03", 2)][5], "Christmas")
        conn = sqlite3.connect(str(self.db_path))
        try:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM dim_rossmann_store").fetchone()[0],
                1115)
            self.assertIsNone(conn.execute(
                "SELECT competition_distance FROM dim_rossmann_store "
                "WHERE store_id = 2").fetchone()[0])
            self.assertAlmostEqual(conn.execute(
                "SELECT mean_daily_sales_eur FROM dim_rossmann_store "
                "WHERE store_id = 1").fetchone()[0], 100.0)
            self.assertAlmostEqual(conn.execute(
                "SELECT mean_daily_sales_eur FROM dim_rossmann_store "
                "WHERE store_id = 2").fetchone()[0], 55.0)
        finally:
            conn.close()

    def test_checks_pass_on_clean_build_and_catch_tampering(self):
        _, _, fact_rows, tstats = self._full_build()
        conn = connect(self.db_path)
        try:
            stats = {
                "extracted_sales": 7, "staged_sales": 7,
                "closed_rows_dropped": tstats["closed_rows_dropped"],
                "promo_rows": tstats["promo_rows"],
                "state_holiday_a_rows": tstats["state_holiday_a_rows"],
                "state_holiday_b_rows": tstats["state_holiday_b_rows"],
                "state_holiday_c_rows": tstats["state_holiday_c_rows"],
                "school_holiday_rows": tstats["school_holiday_rows"],
                "truncated_rows": tstats["truncated_rows"],
                "open_zero_sales_days": tstats["open_zero_sales_days"],
                "open_zero_customer_days": tstats["open_zero_customer_days"],
                "missing_pairs_no_row": 1,
                "fact_rows_built": len(fact_rows),
                "prev_staged_rows": 0,
                "watermark": "2012-12-31",
            }
            results = run_rossmann_checks(conn, "incremental", stats,
                                          prev_mart_rows=0)
            failed = [r for r in results if not r["passed"]]
            self.assertEqual(failed, [],
                             "expected all checks to pass, got: {}".format(failed))
            self.assertTrue(all_passed(results))
            # Tamper: a negative sale must trip the universal check.
            conn.execute(
                "UPDATE fact_rossmann_daily_sales SET sales_eur = -5 "
                "WHERE date = '2013-01-01' AND store_id = 1")
            results = run_rossmann_checks(conn, "incremental", stats,
                                          prev_mart_rows=0)
            failed_names = [r["name"] for r in results if not r["passed"]]
            self.assertIn("rossmann fact rows with negative sales", failed_names)
        finally:
            conn.close()

    def test_incremental_grows_mart_and_rejects_late_data(self):
        self._full_build()
        _write_csv(self.raw / "incremental" / "rossmann_sales_20130105.csv",
                   TRAIN_HEADER, [
                       [1, 6, "2013-01-05", 120, 55, 1, 0, "0", 0],
                       [2, 6, "2013-01-05", 65, 28, 1, 1, "0", 0],
                   ])
        conn = connect(self.db_path)
        try:
            watermark = get_rossmann_watermark(conn)
        finally:
            conn.close()
        self.assertEqual(watermark, "2013-01-04")
        drop_sales, _ = extract_rossmann_drops(
            drop_dir=self.raw / "incremental", watermark=watermark)
        self.assertEqual(len(drop_sales), 2)
        data, _ = extract_rossmann_all(raw_dir=self.raw, watermark=watermark)
        fact_rows, _ = build_rossmann_fact_rows(drop_sales, data["stores"])
        self.assertEqual(len(fact_rows), 2)
        conn = connect(self.db_path)
        try:
            load_staging_rossmann_sales(conn, drop_sales)
            load_mart_rossmann_fact(conn, fact_rows)
            load_mart_rossmann_dimensions(conn, data["stores"])
            conn.commit()
        finally:
            conn.close()
        rows = {(r[0], r[1]): r for r in self._mart_rows()}
        self.assertEqual(len(rows), 8)
        self.assertEqual(rows[("2013-01-05", 1)][2], 120)
        # Re-running the same fact rows is a no-op (INSERT OR REPLACE).
        conn = connect(self.db_path)
        try:
            load_mart_rossmann_fact(conn, fact_rows)
            conn.commit()
            count = conn.execute(
                "SELECT COUNT(*) FROM fact_rossmann_daily_sales").fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(count, 8)

        # Late data (on or before the watermark) is refused.
        _write_csv(self.raw / "incremental" / "rossmann_sales_late.csv",
                   TRAIN_HEADER,
                   [[1, 4, "2013-01-03", 5, 10, 1, 0, "0", 0]])
        with self.assertRaises(ExtractError):
            extract_rossmann_drops(
                drop_dir=self.raw / "incremental", watermark="2013-01-05")


if __name__ == "__main__":
    unittest.main()
