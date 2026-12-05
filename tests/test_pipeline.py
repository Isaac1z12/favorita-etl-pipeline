"""End-to-end tests for the pipeline stages on a tiny synthetic fixture.

These tests drive extract -> transform -> load directly against a
temporary directory (they do not call run_pipeline.main, whose paths
are rooted at the real project). The full-run locked counts
(113,906 / 124,007) are NOT asserted here -- no synthetic fixture can
reproduce them; they are verified by the real end-to-end run. What is
asserted here is the mechanism: densification, incremental growth,
late-data rejection, and drop archiving.
"""

import csv
import shutil
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from extract import ExtractError, extract_all, extract_incremental_drops  # noqa: E402
from load import (  # noqa: E402
    connect,
    get_pair_max_dates,
    get_watermark,
    init_schema,
    load_mart_dimensions,
    load_mart_fact,
    load_staging_reference,
    load_staging_sales,
)
from run_pipeline import archive_drop_files  # noqa: E402
from transform import (  # noqa: E402
    build_fact_rows,
    forward_fill_oil,
    kept_holiday_events,
    store_medians,
)

REAL_RAW = (Path(__file__).resolve().parents[2]
            / "github-work" / "data" / "favorita_source")
REAL_SCHEMA = (Path(__file__).resolve().parents[1] / "sql" / "schema.sql")


def _write_csv(path, header, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(header)
        writer.writerows(rows)


class PipelineFixtureTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.raw = self.tmp / "data" / "raw"
        self.raw.mkdir(parents=True)
        (self.raw / "incremental").mkdir()
        self.db_path = self.tmp / "warehouse.sqlite"

        # Reference files: real stores/items filtered to the locked subset,
        # tiny hand-written oil / holidays / transactions.
        stores = []
        with (REAL_RAW / "stores.csv").open(newline="", encoding="utf-8") as h:
            for row in csv.DictReader(h):
                if int(row["store_nbr"]) in {1, 12, 18, 28, 30, 31, 44, 51}:
                    stores.append([row["store_nbr"], row["city"], row["state"],
                                   row["type"], row["cluster"]])
        _write_csv(self.raw / "stores.csv",
                   ["store_nbr", "city", "state", "type", "cluster"], stores)
        items = []
        locked = {264299, 265559, 314384, 314393, 364606, 502331, 559870,
                  564287, 581078, 819932, 852110, 939207, 1047679, 1052563,
                  1239809, 1309246, 1333307, 1346638, 1427659, 1430040,
                  1463992, 1463993, 1473474, 1503844, 1503847, 1642399,
                  1695835, 1963265, 1963277, 1978835}
        with (REAL_RAW / "items.csv").open(newline="", encoding="utf-8") as h:
            for row in csv.DictReader(h):
                if int(row["item_nbr"]) in locked:
                    items.append([row["item_nbr"], row["family"],
                                  row["class"], row["perishable"]])
        _write_csv(self.raw / "items.csv",
                   ["item_nbr", "family", "class", "perishable"], items)
        _write_csv(self.raw / "oil.csv", ["date", "dcoilwtico"], [
            ["2015-12-31", "40.0"],
            ["2017-06-28", "45.0"],
            ["2017-06-30", "46.0"],
            ["2017-07-02", "47.0"],
        ])
        _write_csv(self.raw / "holidays_events.csv",
                   ["date", "type", "locale", "locale_name", "description",
                    "transferred"], [
                       ["2017-06-28", "Transfer", "National", "Ecuador", "", "False"],
                       ["2017-06-29", "Holiday", "National", "Ecuador", "", "False"],
                       ["2017-06-30", "Holiday", "Local", "Quito", "", "False"],
                   ])
        transactions = []
        for store, base in ((1, 100), (12, 200)):
            for i, day in enumerate(["2017-06-28", "2017-06-29", "2017-06-30",
                                     "2017-07-01", "2017-07-02", "2017-07-03"]):
                transactions.append([day, store, base + 10 * i])
        _write_csv(self.raw / "transactions.csv",
                   ["date", "store_nbr", "transactions"], transactions)
        _write_csv(self.raw / "subset_favorita_raw.csv",
                   ["date", "store_nbr", "item_nbr", "unit_sales", "onpromotion"], [
                       ["2017-06-28", 1, 264299, 10.0, "False"],
                       ["2017-06-30", 1, 264299, 5.5, "False"],
                       ["2017-06-29", 1, 265559, 3.0, "False"],
                       ["2017-06-28", 12, 264299, 7.0, "False"],
                   ])

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def _full_build(self):
        """Run extract -> transform -> load into the temp DB. Returns stats."""
        data, _ = extract_all(raw_dir=self.raw)
        oil, _ = forward_fill_oil(data["oil_raw"])
        events, _, _ = kept_holiday_events(data["holiday_rows"])
        medians = store_medians(data["transactions"])
        fact_rows, tstats = build_fact_rows(
            data["sales"], data["stores"], data["transactions"],
            oil, events, medians)
        conn = connect(self.db_path)
        try:
            init_schema(conn)
            load_staging_reference(conn, data)
            load_staging_sales(conn, data["sales"])
            load_mart_fact(conn, fact_rows)
            load_mart_dimensions(conn, data)
            conn.commit()
        finally:
            conn.close()
        return fact_rows, tstats

    def _mart_rows(self):
        conn = sqlite3.connect(str(self.db_path))
        try:
            return conn.execute(
                "SELECT date, store_id, sku_id, units_sold, foot_traffic, "
                "oil_price, local_event, online_campaign "
                "FROM fact_daily_sales ORDER BY date, store_id, sku_id"
            ).fetchall()
        finally:
            conn.close()

    def test_full_build_densifies_and_maps_events(self):
        fact_rows, tstats = self._full_build()
        self.assertEqual(len(fact_rows), 5)
        self.assertEqual(tstats["zero_fill_rows"], 1)
        self.assertEqual(tstats["fractional_rows"], 1)
        rows = {(r[0], r[1], r[2]): r for r in self._mart_rows()}
        # 5.5 rounds up to 6; 2017-06-29 is a zero-fill for (1, 264299).
        self.assertEqual(rows[("2017-06-30", 1, 264299)][3], 6)
        self.assertEqual(rows[("2017-06-29", 1, 264299)][3], 0)
        self.assertEqual(rows[("2017-06-29", 1, 264299)][6], "National")
        # The 2017-06-30 Local holiday is for Quito only.
        self.assertEqual(rows[("2017-06-30", 1, 264299)][6], "Local")
        self.assertEqual(rows[("2017-06-28", 12, 264299)][6], "None")
        # Oil forward-fill: 2017-06-29 takes the 06-28 price.
        self.assertEqual(rows[("2017-06-29", 1, 264299)][5], 45.0)
        self.assertEqual(rows[("2017-06-30", 1, 264299)][5], 46.0)
        conn = sqlite3.connect(str(self.db_path))
        try:
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM dim_store").fetchone()[0], 8)
            self.assertEqual(conn.execute(
                "SELECT COUNT(*) FROM dim_product").fetchone()[0], 30)
            self.assertAlmostEqual(conn.execute(
                "SELECT base_daily_units FROM dim_product "
                "WHERE sku_id = 264299").fetchone()[0], 5.75)
        finally:
            conn.close()

    def test_incremental_grows_mart_and_rejects_late_data(self):
        self._full_build()
        _write_csv(self.raw / "incremental" / "sales_20170701.csv",
                   ["date", "store_nbr", "item_nbr", "unit_sales", "onpromotion"], [
                       ["2017-07-01", 1, 264299, 4.0, "False"],
                       ["2017-07-03", 1, 264299, 6.0, "False"],
                       ["2017-07-02", 1, 265559, 2.0, "False"],
                   ])
        conn = connect(self.db_path)
        try:
            watermark = get_watermark(conn)
            pair_floors = get_pair_max_dates(conn)
        finally:
            conn.close()
        self.assertEqual(watermark, "2017-06-30")
        drop_sales, _ = extract_incremental_drops(
            drop_dir=self.raw / "incremental", watermark=watermark)
        self.assertEqual(len(drop_sales), 3)
        data, _ = extract_all(raw_dir=self.raw, watermark=watermark)
        oil, _ = forward_fill_oil(data["oil_raw"], end_date="2017-07-03")
        events, _, _ = kept_holiday_events(data["holiday_rows"])
        medians = store_medians(data["transactions"])
        fact_rows, tstats = build_fact_rows(
            drop_sales, data["stores"], data["transactions"],
            oil, events, medians, pair_floors=pair_floors)
        self.assertEqual(len(fact_rows), 6)
        self.assertEqual(tstats["zero_fill_rows"], 3)
        conn = connect(self.db_path)
        try:
            load_staging_sales(conn, drop_sales)
            load_mart_fact(conn, fact_rows)
            load_mart_dimensions(conn, data)
            conn.commit()
        finally:
            conn.close()
        rows = {(r[0], r[1], r[2]): r for r in self._mart_rows()}
        self.assertEqual(len(rows), 11)
        # Gap days between the old last sale and the new sales are filled.
        self.assertEqual(rows[("2017-07-02", 1, 264299)][3], 0)
        self.assertEqual(rows[("2017-06-30", 1, 265559)][3], 0)
        self.assertEqual(rows[("2017-07-01", 1, 265559)][3], 0)
        self.assertEqual(rows[("2017-07-02", 1, 265559)][3], 2)
        self.assertEqual(rows[("2017-07-01", 1, 264299)][5], 46.0)
        self.assertEqual(rows[("2017-07-02", 1, 264299)][5], 47.0)

        # Late data (on or before the watermark) is refused.
        _write_csv(self.raw / "incremental" / "sales_late.csv",
                   ["date", "store_nbr", "item_nbr", "unit_sales", "onpromotion"],
                   [["2017-06-15", 1, 264299, 1.0, "False"]])
        with self.assertRaises(ExtractError):
            extract_incremental_drops(
                drop_dir=self.raw / "incremental", watermark="2017-07-03")

    def test_archive_moves_processed_drops(self):
        _write_csv(self.raw / "incremental" / "sales_20170701.csv",
                   ["date", "store_nbr", "item_nbr", "unit_sales", "onpromotion"],
                   [["2017-07-01", 1, 264299, 4.0, "False"]])

        class _Logger:
            def log(self, message):
                pass

        moved = archive_drop_files(self.raw / "incremental", _Logger())
        self.assertEqual(moved, ["sales_20170701.csv"])
        self.assertFalse((self.raw / "incremental" / "sales_20170701.csv").exists())
        self.assertEqual(
            len(list((self.raw / "incremental" / "archive").glob("*.csv"))), 1)


if __name__ == "__main__":
    unittest.main()
