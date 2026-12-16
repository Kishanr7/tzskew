"""The diff-rules command line. The comparison itself is covered in test_rules.py."""

import contextlib
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase, mock

import tzskew
from tests.tzif import write_zones

RANGE = ["--start", "2026-12-01", "--end", "2026-12-03"]


class DiffRulesCommandTests(TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.old = str(write_zones(root / "old", {
            "Test/Zone": "PST8PDT,M3.2.0,M11.1.0", "Test/Same": "UTC0", "Test/Gone": "UTC0"}))
        self.new = str(write_zones(root / "new", {"Test/Zone": "MST7", "Test/Same": "UTC0"}))

    def run_main(self, *args, old=None, new=None):
        """Return (exit code, parsed report or None, stderr)."""
        with (contextlib.redirect_stdout(io.StringIO()) as out,
              contextlib.redirect_stderr(io.StringIO()) as err,
              mock.patch.object(tzskew, "postgres_connection", side_effect=AssertionError("connected"))):
            try:
                status = tzskew.main(["diff-rules", "--old", old or self.old, "--new", new or self.new, *args])
            except SystemExit as exc:
                status = exc.code
        return status, json.loads(out.getvalue()) if out.getvalue() else None, err.getvalue()

    def test_one_zone(self):
        status, report, err = self.run_main("--zone", "Test/Zone", *RANGE)
        self.assertEqual((status, err), (1, ""))
        self.assertEqual((report["step_minutes"], report["checked"]), (15, 192))
        self.assertEqual(report["old"], {"source": self.old, "iana_version": None})
        # Two days at 15 minutes. 07:00-07:45 UTC is 23:xx at -08:00 and 00:xx at -07:00.
        self.assertEqual(report["differences"], [{
            "first_utc": "2026-12-01T00:00:00+00:00", "last_utc": "2026-12-02T23:45:00+00:00",
            "old_offset": "-08:00", "new_offset": "-07:00", "samples": 192, "samples_on_other_date": 8,
        }])
        self.assertEqual(report["recurrence"], {
            "years_checked": [2027, 2028, 2029], "years_with_differences": [2027, 2028, 2029],
            "every_year": True,
        })

    def test_exit_zero_without_differences(self):
        self.assertEqual(self.run_main("--zone", "Test/Same", *RANGE)[0], 0)
        self.assertEqual(self.run_main("--zone", "Test/Zone", *RANGE, new=self.old)[0], 0)

    def test_all_prints_an_estimate_and_lists_missing_zones(self):
        status, report, err = self.run_main("--zone", "all", *RANGE)
        self.assertEqual(status, 1)
        self.assertEqual(err, "tzskew: comparing 3 zones at 60 min; 1 with different data, each sampled 48 times "
                              "in the range and 26304 times in the three later years (~26352 samples)\n")
        self.assertEqual(report["reports"][0], {"zone": "Test/Gone", "new_has_zone": False})
        self.assertEqual(report["summary"], {
            "zones": 3, "agree": 1, "disagree": 2, "postgres_unrecognized": [],
            "python_unrecognized": [], "disagreeing": ["Test/Gone", "Test/Zone"],
        })

    def test_empty_inventory_exits_two_without_estimate(self):
        root = Path(self.old).parent
        old = str(write_zones(root / "factory-old", {"Factory": "UTC0"}))
        new = str(write_zones(root / "factory-new", {"Factory": "MST7"}))
        status, report, err = self.run_main("--zone", "all", *RANGE, old=old, new=new)
        self.assertEqual((status, report, err), (2, None, "tzskew: No eligible time zones for --zone all\n"))
        status, report, err = self.run_main("--zone", "Factory", *RANGE, old=old, new=new)
        self.assertEqual((status, report["zone"], err), (1, "Factory", ""))

    def test_seconds_stay_seconds(self):
        report = self.run_main("--zone", "Test/Zone", *RANGE, "--step-seconds", "900")[1]
        self.assertEqual(report["step_seconds"], 900)
        self.assertNotIn("step_minutes", report)

    def test_errors_exit_two_with_one_line(self):
        wheel = Path(self.old).parent / "broken.whl"
        wheel.write_bytes(b"not a wheel")
        for args, sources, message in [
            (["--zone", "../Test/Zone"], {}, "Invalid time zone name"),
            (["--zone", "/Test/Zone"], {}, "Invalid time zone name"),
            (["--zone", "Test/None"], {}, "Neither source has time zone 'Test/None'"),
            (["--zone", "all", "--zone", "Test/Zone"], {}, "must be used on its own"),
            (["--zone", "all", "--zone", "all"], {}, "must be used on its own"),
            (["--zone", "Test/Zone", "--step-minutes", "0"], {}, "between 1 and 1440"),
            (["--zone", "Test/Zone", "--max-samples", "10"], {}, "limit 10"),
            (["--zone", "Test/Zone"], {"old": str(wheel)}, "Cannot read time zones from wheel"),
            (["--zone", "Test/Zone"], {"new": "2025.2"}, "Time zone source not found: 2025.2"),
            (["--zone", "Test/Zone"], {"new": "missing\npath\rname"}, r"missing\npath\rname"),
        ]:
            with self.subTest(args=args, sources=sources):
                status, report, err = self.run_main(*RANGE, *args, **sources)
                self.assertEqual((status, report), (2, None))
                self.assertIn(message, err)
                self.assertEqual(err.count("\n"), 1)
        with mock.patch("zoneinfo.TZPATH", ()):
            status, _, err = self.run_main("--zone", "Test/Zone", *RANGE, old="system")
        self.assertEqual(status, 2)
        self.assertIn("PYTHONTZPATH", err)
