"""check and check_table on tables: zones per row, rejected rows and exit codes."""

import contextlib
import io
import json
import os
import shutil
import sys
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock, skipUnless

import tzskew
from test_zones import EXAMPLE, run_main

try:
    import pyarrow
    import pyarrow.parquet
except ImportError:
    pyarrow = None

MIXED = """id,timestamp,zone,note
txn-1,2026-11-02T06:30:00Z,America/Vancouver,a
txn-2,2026-11-02T07:30:00Z,America/Vancouver,b
txn-3,2026-11-02T08:30:00Z,America/Vancouver,c
utc-1,2026-11-02T07:30:00Z,UTC,d
utc-2,2026-11-02T23:30:00Z,UTC,e
"""
BAD = "utc-2,2026-11-03T00:00:00Z,UTC,f\nmars,2026-11-03T00:00:00Z,Mars/Base,g\n"
REJECTED = {
    "count": 3, "by_reason": {"duplicate_id": 2, "unknown_zone": 1},
    "rows": [{"row": 6, "id": "utc-2", "reason": "duplicate_id"},
             {"row": 7, "id": "utc-2", "reason": "duplicate_id"},
             {"row": 8, "id": "mars", "reason": "unknown_zone"}],
}


class TableCase(TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(TemporaryDirectory()))

    def write(self, text, name="events.csv"):
        path = self.directory / name
        path.write_text(text, encoding="utf-8")
        return str(path)

    def assert_exits_two(self, *args, message):
        with (contextlib.redirect_stderr(io.StringIO()) as err,
              contextlib.redirect_stdout(io.StringIO()) as out,
              self.assertRaises(SystemExit) as raised):
            run_main(*args)
        self.assertEqual(raised.exception.code, 2)
        self.assertEqual(out.getvalue(), "")
        self.assertRegex(err.getvalue(), message)
        return err.getvalue()


class CheckTableTests(TableCase):
    def test_each_row_is_checked_in_its_own_zone(self):
        status, report = run_main("check", "--zone-col", "zone", self.write(MIXED),
                                  shifted={"America/Vancouver"})
        self.assertEqual(status, 1)
        self.assertEqual(report["zones"], ["America/Vancouver", "UTC"])
        self.assertEqual([(r["rows"], r["checked"], [m["id"] for m in r["moved_transactions"]])
                          for r in report["reports"]], [(3, 3, ["txn-2"]), (2, 2, [])])
        self.assertEqual(report["summary"], {
            "zones": 2, "agree": 1, "disagree": 1, "postgres_unrecognized": [],
            "python_unrecognized": [], "disagreeing": ["America/Vancouver"], "rejected": 0,
        })
        self.assertEqual(report["rejected"], {"count": 0, "by_reason": {}, "rows": []})

    def test_one_zone_in_the_column_keeps_the_multi_zone_shape(self):
        status, report = run_main("check", "--zone-col", "zone",
                                  self.write("id,timestamp,zone\na,2026-11-02T06:30:00Z,UTC\n"))
        self.assertEqual((status, report["zones"], report["reports"][0]["rows"]), (0, ["UTC"], 1))

    def test_bad_rows_modes(self):
        path = self.write(MIXED + BAD)
        self.assert_exits_two("check", "--zone-col", "zone", path, message="CSV line 7")
        for mode, expected in (("report", 1), ("ignore", 0)):
            with self.subTest(mode=mode):
                status, report = run_main("check", "--zone-col", "zone", "--bad-rows", mode, path)
                self.assertEqual(status, expected)
                self.assertEqual(report["rejected"], REJECTED)
                self.assertEqual(report["summary"]["rejected"], 3)
        status, _ = run_main("check", "--zone-col", "zone", "--bad-rows", "ignore", path,
                             shifted={"America/Vancouver"})
        self.assertEqual(status, 1, "ignored rows must not hide a disagreement")

    def test_one_requested_zone_keeps_its_report_shape(self):
        path = self.write("id,timestamp\na,2026-11-02T06:30:00Z\nb,\n")
        status, report = run_main("check", "--zone", "UTC", "--bad-rows", "report", path)
        self.assertEqual((status, report["zone"], report["checked"]), (1, "UTC", 1))
        self.assertEqual(report["rejected"]["by_reason"], {"null_timestamp": 1})
        self.assertNotIn("rejected", run_main("check", "--zone", "UTC", str(EXAMPLE))[1])

    def test_naive_as_utc_and_column_names(self):
        path = self.write("key,at,cents\na,2026-11-02T06:30:00,5\n")
        columns = ["--id-col", "key", "--ts-col", "at", "--amount-col", "cents", "--zone", "UTC", path]
        self.assert_exits_two("check", *columns, message="UTC offset")
        self.assertEqual(run_main("check", "--naive-as-utc", *columns)[0], 0)

    def test_usage_errors(self):
        path = self.write(MIXED)
        self.assert_exits_two("check", "--zone", "UTC", "--zone-col", "zone", path, message="not allowed")
        self.assert_exits_two("check", path, message="required")
        self.assert_exits_two("check", "--zone", "all", path, message="--zone all is only supported by probe")
        self.assert_exits_two("check", "--zone", "UTC", path, message="CSV header must be id,timestamp")
        self.assert_exits_two("check", "--zone-col", "tz", path, message="tz")

    def test_default_flags_read_any_other_file_name_as_csv(self):
        path = self.directory / "probe"
        shutil.copy(EXAMPLE, path)
        self.assertEqual(run_main("check", "--zone", "UTC", str(path))[1]["checked"], 3)
        self.assert_exits_two("check", "--zone", "UTC", "--bad-rows", "report", str(path), message="Parquet")

    def test_explicit_default_options_allow_extra_columns(self):
        path = self.write(MIXED)
        self.assert_exits_two("check", "--zone", "UTC", path, message="CSV header must be id,timestamp")
        for option in (("--id-col", "id"), ("--ts-col", "timestamp"), ("--bad-rows", "fail")):
            with self.subTest(option=option):
                status, report = run_main("check", "--zone", "UTC", *option, path)
                self.assertEqual((status, report["checked"]), (0, 5))
                self.assertNotIn("rejected", report)

    def test_zone_abbreviations_do_not_change_filenames_after_separator(self):
        with contextlib.chdir(self.directory):
            self.write("id,timestamp\na,2026-11-01T00:00Z\n", "--zon")
            self.write("id,timestamp\na,2026-11-01T00:00Z\n", "--z=orders.csv")
            self.assertEqual(run_main("baseline", "capture", "--zone", "UTC", "--", "--zon")[0], 0)
            self.assertEqual(run_main("check", "--z", "UTC", "--", "--z=orders.csv")[0], 0)

    def test_abbreviations_of_zone_still_work(self):
        for flag in ("--z", "--zo", "--zon"):
            with self.subTest(flag=flag):
                self.assertEqual(run_main("check", flag, "UTC", str(EXAMPLE))[1]["zone"], "UTC")
                self.assertEqual(run_main("--zone", "UTC", f"{flag}=Asia/Kolkata", str(EXAMPLE))[1]["zones"],
                                 ["UTC", "Asia/Kolkata"])

    def test_empty_amount_column_is_an_error(self):
        self.assert_exits_two("check", "--zone", "UTC", "--amount-col", "", str(EXAMPLE), message="no column")

    def test_zone_names_only_windows_accepts_are_unknown(self):
        for zone in ("UTC.", "America\\Vancouver", "UTC::$DATA"):
            with self.subTest(zone=zone):
                path = self.write(f"id,timestamp,zone\na,2026-11-02T06:30:00Z,{zone}\n")
                self.assert_exits_two("check", "--zone-col", "zone", path, message="unknown timezone")

    def test_parquet_errors_are_one_line(self):
        path = self.write("not parquet", "events.parquet")
        with mock.patch.dict(sys.modules, {"pyarrow": None, "pyarrow.parquet": None}):
            self.assert_exits_two("check", "--zone", "UTC", path, message=r"pip install 'tzskew\[parquet\]'")
        if pyarrow:
            error = self.assert_exits_two("check", "--zone", "UTC", path, message="^tzskew: ")
            self.assertEqual(error.count("\n"), 1)

    @skipUnless(pyarrow, "Install pyarrow to run the Parquet tests")
    def test_parquet_with_the_default_flags(self):
        path = self.directory / "events.parquet"
        pyarrow.parquet.write_table(pyarrow.table(
            {"id": ["a"], "timestamp": ["2026-11-02T06:30:00Z"], "other": [1]}), path)
        self.assertEqual(run_main("check", "--zone", "UTC", str(path))[1]["checked"], 1)


class CheckTableApiTests(TableCase):
    def test_arguments_are_checked_before_connecting(self):
        path = self.write(MIXED)
        with mock.patch("tzskew.psycopg.connect") as connect:
            for options in ({}, {"zone": "UTC", "zone_col": "zone"}, {"zone": "UTC", "library": "dateutil"},
                            {"zone": "UTC", "bad_rows": "drop"}):
                with self.subTest(options=options), self.assertRaises(ValueError):
                    tzskew.check_table(path, dsn="host=unused", **options)
            connect.assert_not_called()

    @skipUnless(os.environ.get("TZSKEW_DSN"), "Set TZSKEW_DSN for PostgreSQL")
    def test_vancouver_rows_move_only_in_vancouver(self):
        report = tzskew.check_table(self.write(MIXED + BAD), zone_col="zone")
        vancouver, utc = report["reports"]
        self.assertEqual([row["id"] for row in vancouver["moved_transactions"]], ["txn-2"])
        self.assertEqual((utc["zone"], utc["moved_transactions"], utc["rows"]), ("UTC", [], 1))
        self.assertEqual(report["rejected"], REJECTED)
        with contextlib.redirect_stdout(io.StringIO()) as out:
            status = tzskew.main(["check", "--zone-col", "zone", "--bad-rows", "report",
                                  str(self.directory / "events.csv")])
        self.assertEqual((status, json.loads(out.getvalue())), (1, report))
