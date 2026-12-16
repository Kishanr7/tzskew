"""The upgrade-check gate: which rows change reporting date between two timezone sources."""

import contextlib
import io
import json
import unittest
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import tzskew
from tests.tzif import write_zones

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pa = None
try:
    import pandas as pd
except ImportError:
    pd = None

EXAMPLE = Path(__file__).parents[1] / "examples" / "vancouver-zones.csv"
VANCOUVER = "America/Vancouver"
PACIFIC = "PST8PDT,M3.2.0,M11.1.0"
SAME_ZONES = {"Asia/Kolkata": "IST-5:30", "Europe/London": "GMT0BST,M3.5.0/1,M10.5.0"}
BY_ZONE = ["--zone-col", "zone"]
AMOUNTS = ["--amount-col", "amount_minor"]

# 07:30 UTC is 23:30 on 1 November at -08:00 and 00:30 on 2 November at -07:00.
# 06:30 UTC (22:30, 23:30) and 08:30 UTC (00:30, 01:30) keep their dates.
MOVED = {"id": "txn-2", "zone": VANCOUVER, "timestamp_utc": "2026-11-02T07:30:00+00:00",
         "old_date": "2026-11-01", "new_date": "2026-11-02", "amount_minor": 25000}
IMPACT = [
    {"zone": VANCOUVER, "date": "2026-11-01", "old_count": 2, "new_count": 1, "count_delta": -1,
     "old_amount_minor": 35000, "new_amount_minor": 10000, "amount_delta_minor": -25000},
    {"zone": VANCOUVER, "date": "2026-11-02", "old_count": 1, "new_count": 2, "count_delta": 1,
     "old_amount_minor": 5000, "new_amount_minor": 30000, "amount_delta_minor": 25000},
]
RECURRENCE = {"years_checked": [2027, 2028, 2029], "years_with_differences": [2027, 2028, 2029],
              "every_year": True}
CLEAN = {"count": 0, "by_reason": {}, "rows": []}


def without_amounts(row):
    return {key: value for key, value in row.items() if "amount" not in key}


class UpgradeCheckTests(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.old = str(write_zones(self.root / "old", {
            VANCOUVER: PACIFIC, "Test/Twin": PACIFIC, "Test/Gone": "UTC0", **SAME_ZONES}))
        self.new = str(write_zones(self.root / "new", {
            VANCOUVER: "MST7", "Test/Twin": "MST7", "Test/Added": "UTC0", **SAME_ZONES}))
        self.out = self.root / "reports" / "out"
        for target in ("tzskew.postgres_connection", "psycopg.connect"):
            self.enterContext(mock.patch(target, side_effect=AssertionError("connected to PostgreSQL")))

    def run_main(self, data, *args, old=None, new=None):
        """Return (exit code, parsed report or None, stderr)."""
        with (contextlib.redirect_stdout(io.StringIO()) as out,
              contextlib.redirect_stderr(io.StringIO()) as err):
            try:
                status = tzskew.main(["upgrade-check", str(data), "--old", old or self.old,
                                      "--new", new or self.new, *args])
            except SystemExit as exc:
                status = exc.code
        return status, json.loads(out.getvalue()) if out.getvalue() else None, err.getvalue()

    def assert_error(self, message, data, *args, **sources):
        status, report, err = self.run_main(data, *args, **sources)
        self.assertEqual((status, report), (2, None))
        self.assertIn(message, err)
        self.assertEqual(err.count("\n"), 1)

    def write(self, *lines, name="data.csv"):
        path = self.root / name
        path.write_text("\n".join(("id,timestamp,zone,amount_minor", *lines)) + "\n", encoding="utf-8")
        return path

    def api(self, data, **options):
        return tzskew.upgrade_check(data, old=self.old, new=self.new, **options)

    def read_out(self):
        return {path.name: path.read_bytes().decode("utf-8") for path in self.out.iterdir()}

    def test_example_with_a_zone_per_row(self):
        status, report, err = self.run_main(EXAMPLE, *BY_ZONE, *AMOUNTS)
        self.assertEqual((status, err), (1, ""))
        self.assertEqual(report, {
            "old": {"source": self.old, "iana_version": None},
            "new": {"source": self.new, "iana_version": None},
            "checked": 7, "moved_rows": [MOVED], "daily_impact": IMPACT,
            "recurrence": {VANCOUVER: RECURRENCE}, "rejected": CLEAN,
        })
        self.assertEqual(self.api(EXAMPLE, zone_col="zone", amount_col="amount_minor"), report)

    def test_amount_fields_need_an_amount_column(self):
        report = self.run_main(EXAMPLE, *BY_ZONE)[1]
        self.assertEqual(report["moved_rows"], [without_amounts(MOVED)])
        self.assertEqual(report["daily_impact"], [without_amounts(day) for day in IMPACT])

    def test_one_zone_for_every_row(self):
        data = self.write("a,2026-11-02T07:45:00Z,,", "b,2026-11-02T12:00:00Z,,", "c,2026-11-02T07:00:00Z,,")
        status, report, _ = self.run_main(data, "--zone", VANCOUVER)
        self.assertEqual((status, report["checked"], report["rejected"]), (1, 3, CLEAN))
        self.assertEqual([(row["id"], row["zone"]) for row in report["moved_rows"]],
                         [("a", VANCOUVER), ("c", VANCOUVER)])

    def test_exit_zero_when_nothing_moves(self):
        for args, sources in ((BY_ZONE, {"new": self.old}), (["--zone", "Europe/London"], {})):
            with self.subTest(args=args):
                status, report, _ = self.run_main(EXAMPLE, *args, **sources)
                self.assertEqual((status, report["checked"]), (0, 7))
                self.assertEqual((report["moved_rows"], report["daily_impact"], report["recurrence"]),
                                 ([], [], {}))

    def test_amounts_can_move_while_counts_stay_equal(self):
        # One row leaves 2 November and another arrives.
        data = self.write(f"a,2026-11-02T07:30:00Z,{VANCOUVER},100", f"b,2026-11-03T07:30:00Z,{VANCOUVER},40")
        impact = self.run_main(data, *BY_ZONE, *AMOUNTS)[1]["daily_impact"]
        self.assertEqual([tuple(day.values())[1:] for day in impact], [
            ("2026-11-01", 1, 0, -1, 100, 0, -100),
            ("2026-11-02", 1, 1, 0, 40, 100, 60),
            ("2026-11-03", 0, 1, 1, 0, 40, 40),
        ])
        impact = self.run_main(data, *BY_ZONE)[1]["daily_impact"]
        self.assertEqual([day["date"] for day in impact], ["2026-11-01", "2026-11-03"])

    def test_amounts_are_never_summed_across_zones(self):
        data = self.write("a,2026-11-02T07:30:00Z,Test/Twin,100", f"b,2026-11-02T07:30:00Z,{VANCOUVER},100")
        report = self.run_main(data, *BY_ZONE, *AMOUNTS)[1]
        self.assertEqual([row["id"] for row in report["moved_rows"]], ["a", "b"])
        self.assertEqual([tuple(day.values()) for day in report["daily_impact"]], [
            (zone, *day) for zone in (VANCOUVER, "Test/Twin")
            for day in (("2026-11-01", 1, 0, -1, 100, 0, -100), ("2026-11-02", 0, 1, 1, 0, 100, 100))
        ])
        self.assertEqual(list(report["recurrence"]), [VANCOUVER, "Test/Twin"])

    def test_recurrence_starts_after_the_latest_valid_row_of_any_zone(self):
        data = self.write(f"a,2026-11-02T07:30:00Z,{VANCOUVER},1", "b,2030-01-01T00:00:00Z,Europe/London,1",
                          "c,2040-01-01T00:00:00Z,Mars/Base,1")
        report = self.run_main(data, *BY_ZONE, "--bad-rows", "ignore")[1]
        self.assertEqual(report["recurrence"][VANCOUVER]["years_checked"], [2031, 2032, 2033])

    def test_csv_output(self):
        data = self.write(*EXAMPLE.read_text(encoding="utf-8").splitlines()[1:], "bad é,,Asia/Kolkata,1")
        status, report, err = self.run_main(
            data, *BY_ZONE, *AMOUNTS, "--bad-rows", "report", "--format", "csv", "--out", str(self.out))
        self.assertEqual((status, err), (1, ""))
        self.assertEqual(report, {
            "old": {"source": self.old, "iana_version": None},
            "new": {"source": self.new, "iana_version": None},
            "checked": 7, "daily_impact": IMPACT, "recurrence": {VANCOUVER: RECURRENCE},
            "rejected": {"count": 1, "by_reason": {"null_timestamp": 1}},
        })
        self.assertEqual(self.read_out(), {
            "moved_rows.csv":
                "id,zone,timestamp_utc,old_date,new_date,amount_minor\r\n"
                "txn-2,America/Vancouver,2026-11-02T07:30:00+00:00,2026-11-01,2026-11-02,25000\r\n",
            "daily_impact.csv":
                "zone,date,old_count,new_count,count_delta,"
                "old_amount_minor,new_amount_minor,amount_delta_minor\r\n"
                "America/Vancouver,2026-11-01,2,1,-1,35000,10000,-25000\r\n"
                "America/Vancouver,2026-11-02,1,2,1,5000,30000,25000\r\n",
            "rejected_rows.csv": "row,id,reason\r\n9,bad é,null_timestamp\r\n",
        })

    def test_csv_output_without_moves_has_only_headers(self):
        status = self.run_main(EXAMPLE, *BY_ZONE, "--format", "csv", "--out", str(self.out), new=self.old)[0]
        self.assertEqual(status, 0)
        self.assertEqual(self.read_out(), {
            "moved_rows.csv": "id,zone,timestamp_utc,old_date,new_date\r\n",
            "daily_impact.csv": "zone,date,old_count,new_count,count_delta\r\n",
        })

    def test_csv_output_never_mixes_with_an_earlier_result(self):
        for name in ("moved_rows.csv", "daily_impact.csv", "rejected_rows.csv"):
            with self.subTest(name=name):
                self.out = self.root / name.removesuffix(".csv")
                self.out.mkdir()
                (self.out / name).write_text("earlier", encoding="utf-8")
                # The missing sources show that the check comes before any work.
                self.assert_error("Refusing to overwrite", EXAMPLE, *BY_ZONE, "--format", "csv",
                                  "--out", str(self.out), old="missing", new="missing")
                self.assertEqual(self.read_out(), {name: "earlier"})

    def test_failed_run_writes_nothing(self):
        data = self.write("a,,Asia/Kolkata,1")
        self.assert_error("has no timestamp", data, *BY_ZONE, "--format", "csv", "--out", str(self.out))
        self.assertFalse(self.out.exists())

    def test_bad_rows(self):
        data = self.write("a,2026-11-02T12:00:00Z,Europe/London,1", "b,2026-11-02T12:00:00Z,Test/Gone,1",
                          "c,2026-11-02T12:00:00Z,Test/Added,1", "d,2026-11-02T12:00:00Z,../old/Test/Gone,1")
        self.assert_error("CSV line 3 has an unknown timezone 'Test/Gone'", data, *BY_ZONE)
        rejected = {"count": 3, "by_reason": {"unknown_zone": 3}, "rows": [
            {"row": line, "id": key, "reason": "unknown_zone"} for line, key in ((3, "b"), (4, "c"), (5, "d"))]}
        for mode, expected in (("report", 1), ("ignore", 0)):
            with self.subTest(mode=mode):
                status, report, _ = self.run_main(data, *BY_ZONE, "--bad-rows", mode)
                self.assertEqual((status, report["checked"], report["moved_rows"]), (expected, 1, []))
                self.assertEqual(report["rejected"], rejected)
        self.assertEqual(self.api(data, zone_col="zone")["rejected"], rejected)

    def test_corrupt_zone_is_an_error_and_not_a_bad_row(self):
        write_zones(Path(self.new), {VANCOUVER: b"TZif damaged"})
        for args in (BY_ZONE, ["--zone", VANCOUVER]):
            with self.subTest(args=args):
                self.assert_error(f"Corrupt time zone {VANCOUVER!r} in {self.new}", EXAMPLE, *args,
                                  "--bad-rows", "ignore")

    def test_zone_errors_come_before_reading_data(self):
        for args, message in [
            (["--zone", "Test/Gone"], f"The new source {self.new} has no time zone 'Test/Gone'"),
            (["--zone", "Test/Added"], f"The old source {self.old} has no time zone 'Test/Added'"),
            (["--zone", "../Test/Gone"], "Invalid time zone name"),
            (["--zone", "all"], "--zone all is not supported"),
            (["--zone", VANCOUVER, "--zone", "Europe/London"], "takes one --zone"),
        ]:
            with self.subTest(args=args):
                self.assert_error(message, self.root / "missing.csv", *args)

    def test_format_and_out_go_together(self):
        for args in (["--format", "csv"], ["--out", str(self.out)]):
            with self.subTest(args=args):
                self.assert_error("--format csv and --out DIR must be used together", EXAMPLE, *BY_ZONE, *args)

    def test_date_outside_the_supported_range(self):
        data = self.write("a,9999-12-31T23:00:00Z,Asia/Kolkata,1", "b,0001-01-01T00:00:00Z,Asia/Kolkata,1",
                          "c,2026-11-02T07:30:00Z,Asia/Kolkata,1")
        self.assert_error("CSV line 2 has a timestamp outside the supported range", data, *BY_ZONE)
        _, report = self.run_main(data, *BY_ZONE, "--bad-rows", "ignore")[:2]
        self.assertEqual((report["checked"], report["rejected"]["by_reason"]), (1, {"invalid_timestamp": 2}))

    def test_factory_is_available_as_a_row_zone(self):
        source = str(write_zones(self.root / "factory", {"Factory": "UTC0", "UTC": "UTC0"}))
        data = self.write("a,2026-11-02T07:30:00Z,Factory,10")
        status, report, err = self.run_main(data, *BY_ZONE, old=source, new=source)
        self.assertEqual((status, report["checked"], err), (0, 1, ""))

    def test_api_takes_exactly_one_of_zone_and_zone_col(self):
        for options in ({}, {"zone": VANCOUVER, "zone_col": "zone"}):
            with self.subTest(options=options), self.assertRaisesRegex(ValueError, "exactly one"):
                self.api(EXAMPLE, **options)

    @unittest.skipUnless(pa, "pyarrow is not installed")
    def test_ambiguous_fields_in_any_fragment_stop_the_gate(self):
        folder = self.root / "parts"
        folder.mkdir()
        later = datetime(2026, 11, 2, 10, 30, tzinfo=UTC)
        moved = later.replace(hour=7)

        def part(key):
            return pa.table({"id": [key], "timestamp": [later], "zone": [VANCOUVER], "amount_minor": [12]})

        for field, value in (("timestamp", moved), ("amount_minor", 25), ("zone", "Asia/Kolkata"), ("id", "c")):
            duplicate = part("b").append_column(field, pa.array([value]))
            for first in (True, False):
                with self.subTest(field=field, first=first):
                    pq.write_table(duplicate if first else part("a"), folder / "a.parquet")
                    pq.write_table(part("a") if first else duplicate, folder / "b.parquet")
                    out = self.root / f"result-{field}-{first}"
                    # Arrow itself may reject duplicate names in the first file during discovery.
                    self.assert_error("Parquet input", folder, *BY_ZONE, *AMOUNTS,
                                      "--bad-rows", "ignore", "--format", "csv", "--out", str(out))
                    self.assertFalse(out.exists())

    @unittest.skipUnless(pa, "pyarrow is not installed")
    def test_timestamp_cannot_double_as_money(self):
        data = pa.table({"id": ["a"], "at": [datetime(2026, 11, 2, 7, 30, tzinfo=UTC)]})
        path = self.root / "data.parquet"
        pq.write_table(data, path)
        self.assert_error("different columns", path, "--zone", VANCOUVER, "--ts-col", "at", "--amount-col", "at")
        with self.assertRaisesRegex(ValueError, "different columns"):
            self.api(data, zone=VANCOUVER, ts_col="at", amount_col="at")

    def test_id_cannot_double_as_money(self):
        path = self.write(f"100,2026-11-02T07:30:00Z,{VANCOUVER},5")
        self.assert_error("ID and amount must use different columns", path, *BY_ZONE, "--amount-col", "id")
        with self.assertRaisesRegex(ValueError, "ID and amount must use different columns"):
            self.api(path, zone_col="zone", amount_col="id")

    @unittest.skipUnless(pa, "pyarrow is not installed")
    def test_parquet(self):
        path = self.root / "data.parquet"
        pq.write_table(pa.table({
            "key": [1, 2, 3], "at": [datetime(2026, 11, 2, 7, 30, tzinfo=UTC)] * 2 + [None],
            "zone": [VANCOUVER, "Asia/Kolkata", VANCOUVER]}), path)
        status, report, _ = self.run_main(
            path, *BY_ZONE, "--id-col", "key", "--ts-col", "at", "--bad-rows", "report",
            "--format", "csv", "--out", str(self.out))
        self.assertEqual((status, report["checked"]), (1, 2))
        files = self.read_out()
        self.assertEqual(files["moved_rows.csv"].splitlines()[1:],
                         ["1,America/Vancouver,2026-11-02T07:30:00+00:00,2026-11-01,2026-11-02"])
        self.assertEqual(files["rejected_rows.csv"], "row_index,id,reason\r\n2,3,null_timestamp\r\n")

    @unittest.skipUnless(pa and pd, "needs pandas and pyarrow")
    def test_dataframe(self):
        frame = pd.read_csv(EXAMPLE, parse_dates=["timestamp"])
        options = {"zone_col": "zone", "amount_col": "amount_minor"}
        self.assertEqual(self.api(frame, **options), self.api(EXAMPLE, **options))


if __name__ == "__main__":
    unittest.main()
