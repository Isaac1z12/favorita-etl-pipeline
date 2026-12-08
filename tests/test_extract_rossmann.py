"""Unit tests for the Rossmann extract stage.

These tests write tiny synthetic Rossmann CSVs to a temp directory
and drive the extract functions directly -- no real data needed.
"""

import csv
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from extract_rossmann import (  # noqa: E402
    ExtractError,
    extract_rossmann_all,
    extract_rossmann_drops,
    read_rossmann_stores,
    read_rossmann_train_file,
)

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


def _train_row(store=1, date="2013-01-01", sales=100, customers=50,
               open_flag=1, promo=0, holiday="0", school=0, dow=2):
    return [store, dow, date, sales, customers, open_flag, promo,
            holiday, school]


class TestReadTrainFile(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.path = self.tmp / "train.csv"

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_counts_rows_and_holidays(self):
        _write_csv(self.path, TRAIN_HEADER, [
            _train_row(1, "2013-01-01", 100, 50, 1, 0, "0", 0),
            _train_row(1, "2013-01-02", 0, 0, 0, 0, "0", 0),
            _train_row(1, "2013-01-03", 0, 10, 1, 1, "a", 1),
            _train_row(2, "2013-01-01", 50, 20, 1, 0, "b", 0),
            _train_row(2, "2013-01-03", 60, 25, 1, 1, "c", 1),
        ])
        sales, report = read_rossmann_train_file(self.path)
        self.assertEqual(report["rows_read"], 5)
        self.assertEqual(report["open_rows"], 4)
        self.assertEqual(report["closed_rows"], 1)
        self.assertEqual(report["promo_rows"], 2)
        self.assertEqual(report["state_holiday_a_rows"], 1)
        self.assertEqual(report["state_holiday_b_rows"], 1)
        self.assertEqual(report["state_holiday_c_rows"], 1)
        self.assertEqual(report["school_holiday_rows"], 2)
        self.assertEqual(report["missing_pairs_no_row"], 1)  # store 2 gap
        self.assertEqual(len(sales), 5)

    def test_wrong_header_raises(self):
        _write_csv(self.path, ["Store", "Date", "Sales"], [[1, "2013-01-01", 5]])
        with self.assertRaises(ExtractError):
            read_rossmann_train_file(self.path)

    def test_bad_state_holiday_raises(self):
        _write_csv(self.path, TRAIN_HEADER, [
            _train_row(1, "2013-01-01", holiday="z")])
        with self.assertRaises(ExtractError):
            read_rossmann_train_file(self.path)

    def test_duplicate_key_raises(self):
        _write_csv(self.path, TRAIN_HEADER, [
            _train_row(1, "2013-01-01", 100),
            _train_row(1, "2013-01-01", 110)])
        with self.assertRaises(ExtractError):
            read_rossmann_train_file(self.path)

    def test_row_outside_window_raises(self):
        _write_csv(self.path, TRAIN_HEADER, [
            _train_row(1, "2012-12-31", 100)])
        with self.assertRaises(ExtractError):
            read_rossmann_train_file(self.path)

    def test_unknown_store_raises(self):
        _write_csv(self.path, TRAIN_HEADER, [
            _train_row(9999, "2013-01-01", 100)])
        with self.assertRaises(ExtractError):
            read_rossmann_train_file(self.path)


class TestReadStores(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.path = self.tmp / "store.csv"

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def _all_stores(self):
        rows = []
        for store in range(1, 1116):
            rows.append([store, "c", "a", "1270.0", "9", "2008",
                         "0", "", "", ""])
        return rows

    def test_missing_competition_distance_stays_none(self):
        rows = self._all_stores()
        rows[0][3] = ""  # store 1 has no competitor distance
        _write_csv(self.path, STORE_HEADER, rows)
        stores = read_rossmann_stores(self.path)
        self.assertEqual(len(stores), 1115)
        self.assertIsNone(stores[1]["competition_distance"])
        self.assertEqual(stores[2]["competition_distance"], 1270.0)
        self.assertEqual(stores[1]["promo2"], 0)
        self.assertIsNone(stores[1]["promo2_since_week"])
        self.assertEqual(stores[1]["promo_interval"], "")

    def test_missing_store_raises(self):
        rows = self._all_stores()[:-1]  # drop store 1115
        _write_csv(self.path, STORE_HEADER, rows)
        with self.assertRaises(ExtractError):
            read_rossmann_stores(self.path)


class TestWatermarkAndDrops(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.raw = self.tmp / "raw"
        self.raw.mkdir()
        (self.raw / "incremental").mkdir()
        _write_csv(self.raw / "train.csv", TRAIN_HEADER, [
            _train_row(1, "2013-01-01", 100),
            _train_row(1, "2013-01-02", 110),
        ])
        rows = [[s, "c", "a", "1270.0", "9", "2008", "0", "", "", ""]
                for s in range(1, 1116)]
        _write_csv(self.raw / "store.csv", STORE_HEADER, rows)

    def tearDown(self):
        shutil.rmtree(self.tmp)

    def test_watermark_filters_sales(self):
        data, reports = extract_rossmann_all(
            raw_dir=self.raw, watermark="2013-01-01")
        self.assertEqual(len(data["sales"]), 1)
        self.assertIn((1, "2013-01-02"), data["sales"])
        self.assertEqual(
            reports["sales"]["rows_at_or_before_watermark"], 1)

    def test_late_drop_row_is_refused(self):
        _write_csv(self.raw / "incremental" / "rossmann_sales_late.csv",
                   TRAIN_HEADER, [_train_row(1, "2013-01-01", 100)])
        with self.assertRaises(ExtractError):
            extract_rossmann_drops(
                drop_dir=self.raw / "incremental", watermark="2013-01-02")

    def test_empty_drop_folder_returns_nothing(self):
        sales, reports = extract_rossmann_drops(
            drop_dir=self.raw / "incremental", watermark="2013-01-01")
        self.assertEqual((sales, reports), ({}, []))


if __name__ == "__main__":
    unittest.main()
