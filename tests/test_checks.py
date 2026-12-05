"""Unit tests for the checks stage.

These tests build a tiny in-memory warehouse and run the incremental
checks against it, so a broken check fails here instead of on the real
warehouse. The full-run locked counts (113,906 / 124,007 / ...) are
not covered here -- they are verified by the real end-to-end run,
because no synthetic fixture can reproduce them.
"""

import sqlite3
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from checks import all_passed, run_checks  # noqa: E402
from load import init_schema  # noqa: E402


def _fact_row(date, store=1, item=100, units=5):
    return (date, store, item, units, 100, 50.0, "None", 0)


class TestIncrementalChecks(unittest.TestCase):
    def setUp(self):
        self.connection = sqlite3.connect(":memory:")
        init_schema(self.connection)
        self.connection.executemany(
            "INSERT INTO dim_store VALUES (?, ?, ?, ?, ?)",
            [(i, "Quito", "Pichincha", "D", 13) for i in range(1, 9)],
        )
        self.connection.executemany(
            "INSERT INTO dim_product VALUES (?, ?, ?, ?, ?)",
            [(100 + i, "GROCERY I", 0, 1, 5.0) for i in range(30)],
        )
        # 10 staged rows and 10 mart rows already loaded, watermark 2017-08-15.
        self.connection.executemany(
            "INSERT INTO stg_sales VALUES (?, ?, ?, ?, ?)",
            [("2017-08-1{}".format(i % 6), 1, 100 + i, 5.0, "False")
             for i in range(10)],
        )
        self.connection.executemany(
            "INSERT INTO fact_daily_sales VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [_fact_row("2017-08-1{}".format(i % 5 + 1), item=100 + i)
             for i in range(10)],
        )
        self.stats = {
            "extracted_sales": 3,
            "prev_staged_rows": 10,
            "fact_rows_built": 3,
            "watermark": "2017-08-15",
        }

    def tearDown(self):
        self.connection.close()

    def test_clean_incremental_load_passes(self):
        self.connection.executemany(
            "INSERT INTO stg_sales VALUES (?, ?, ?, ?, ?)",
            [("2017-08-16", 1, 100, 5.0, "False"),
             ("2017-08-17", 1, 100, 5.0, "False"),
             ("2017-08-18", 1, 100, 5.0, "False")],
        )
        self.connection.executemany(
            "INSERT INTO fact_daily_sales VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [_fact_row("2017-08-16"), _fact_row("2017-08-17"),
             _fact_row("2017-08-18")],
        )
        results = run_checks(self.connection, "incremental", self.stats,
                             prev_mart_rows=10)
        failed = [r for r in results if not r["passed"]]
        self.assertEqual(failed, [], "expected all checks to pass, got: {}".format(failed))
        self.assertTrue(all_passed(results))

    def test_mart_growth_mismatch_fails(self):
        # stats claim 3 new fact rows but only 2 were inserted: the
        # growth check must catch the shortfall.
        self.connection.executemany(
            "INSERT INTO fact_daily_sales VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            [_fact_row("2017-08-16"), _fact_row("2017-08-17")],
        )
        results = run_checks(self.connection, "incremental", self.stats,
                             prev_mart_rows=10)
        by_name = {r["name"]: r for r in results}
        self.assertFalse(
            by_name["mart fact rows grew by built rows"]["passed"])
        self.assertFalse(all_passed(results))

    def test_negative_units_fails(self):
        self.connection.execute(
            "INSERT INTO fact_daily_sales VALUES "
            "('2017-08-16', 1, 100, -3, 100, 50.0, 'None', 0)")
        results = run_checks(self.connection, "incremental", self.stats,
                             prev_mart_rows=10)
        by_name = {r["name"]: r for r in results}
        self.assertFalse(by_name["fact rows with negative units"]["passed"])
        self.assertFalse(all_passed(results))

    def test_null_keys_blocked_by_schema_and_check(self):
        # Defense in depth: the schema itself rejects a NULL key, so the
        # NULL-keys check can never see one on this table. Verify both
        # layers: the check passes on clean data, and the INSERT fails.
        with self.assertRaises(sqlite3.IntegrityError):
            self.connection.execute(
                "INSERT INTO fact_daily_sales VALUES "
                "(NULL, 1, 100, 5, 100, 50.0, 'None', 0)")
        results = run_checks(self.connection, "incremental", self.stats,
                             prev_mart_rows=10)
        by_name = {r["name"]: r for r in results}
        self.assertTrue(by_name["fact rows with NULL keys"]["passed"])


if __name__ == "__main__":
    unittest.main()
