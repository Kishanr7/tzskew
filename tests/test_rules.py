"""Comparing two copies of the timezone database, with no PostgreSQL and no network.

Expected dates and counts are worked out from the rules in the comments.
"""

import importlib
import sys
import tempfile
import zipfile
import zoneinfo
from datetime import UTC, date, datetime, timedelta
from importlib import util
from io import BytesIO
from pathlib import Path
from unittest import TestCase, mock, skipUnless
from zoneinfo import ZoneInfo

import tzskew_rules as rules
from tests.tzif import write_zones, zone_bytes


HOUR = timedelta(hours=1)
PACIFIC = "PST8PDT,M3.2.0,M11.1.0"
MST = (-7 * 3600, 0, "MST")
# Permanent -07:00, except -06:00 for June 2027 (UTC).
ONE_YEAR = {
    "footer": "MST7", "first": MST,
    "transitions": [(datetime(2027, 6, 1, tzinfo=UTC), (-6 * 3600, 1, "MDT")),
                    (datetime(2027, 7, 1, tzinfo=UTC), MST)],
}
WINTER = {"start": date(2026, 10, 1), "end": date(2027, 4, 1), "step": HOUR}
DAY = {"start": date(2026, 7, 1), "end": date(2026, 7, 2), "step": HOUR}
# Importing the wheel would hit the raise.
TZDATA_INIT = '__version__ = "2099.1"\nIANA_VERSION = "2099a"\nraise RuntimeError("executed")\n'


class RulesTestCase(TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))

    def zones(self, folder, zones):
        return write_zones(self.root / folder, zones)

    def wheel(self, members, name="test.whl"):
        path = self.root / name
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as wheel:
            for member, content in members.items():
                wheel.writestr(member, content)
        return path


class TzifHelperTests(TestCase):
    def offset(self, spec, *when):
        zone = ZoneInfo.from_file(BytesIO(zone_bytes(spec)), key="Test/Zone")
        return datetime(*when, tzinfo=UTC).astimezone(zone).utcoffset() / HOUR

    def test_footer_rules(self):
        for year in (1960, 2026, 2060):
            self.assertEqual(self.offset(PACIFIC, year, 1, 15), -8)
            self.assertEqual(self.offset(PACIFIC, year, 7, 15), -7)
            self.assertEqual(self.offset("MST7", year, 1, 15), -7)
            self.assertEqual(self.offset("MST7", year, 7, 15), -7)

    def test_fixed_transitions(self):
        for when, expected in (
            ((2026, 1, 15), -7), ((2026, 7, 15), -7), ((2027, 1, 15), -7),
            ((2027, 5, 31, 23, 59, 59), -7), ((2027, 6, 1), -6), ((2027, 6, 30, 23, 59, 59), -6),
            ((2027, 7, 1), -7), ((2027, 7, 15), -7), ((2028, 1, 15), -7), ((2028, 7, 15), -7),
        ):
            self.assertEqual(self.offset(ONE_YEAR, *when), expected, when)


class DiffTests(RulesTestCase):
    def test_permanent_offset_differs_every_winter(self):
        old = self.zones("old", {"Test/Zone": PACIFIC, "tzdata.zi": b"# version 2099a\n"})
        new = self.zones("new", {"Test/Zone": "MST7", "+VERSION": b"2099b\n"})
        report, status = rules.diff_report("Test/Zone", old=str(old), new=str(new), **WINTER)
        self.assertEqual(status, 1)
        self.assertEqual(list(report), [
            "zone", "old", "new", "start", "end", "step_minutes", "checked", "differences", "recurrence",
        ])
        # PDT ends Sunday 1 Nov 2026 at 02:00 PDT = 09:00 UTC, and that sample already has PST.
        # It returns Sunday 14 Mar 2027 at 02:00 PST = 10:00 UTC, so 09:00 is the last difference.
        # That is 133 days and one hour: 133 * 24 + 1 = 3193 hourly samples.
        # -07:00 and -08:00 fall on different dates only from 07:00 to 08:00 UTC: one hourly
        # sample a day, on the 133 days from 2 Nov to 14 Mar.
        # October to March is 31 + 30 + 31 + 31 + 28 + 31 = 182 days = 4368 samples.
        self.assertEqual(report, {
            "zone": "Test/Zone",
            "old": {"source": str(old), "iana_version": "2099a"},
            "new": {"source": str(new), "iana_version": "2099b"},
            "start": "2026-10-01", "end": "2027-04-01", "step_minutes": 60, "checked": 4368,
            "differences": [{
                "first_utc": "2026-11-01T09:00:00+00:00", "last_utc": "2027-03-14T09:00:00+00:00",
                "old_offset": "-08:00", "new_offset": "-07:00",
                "samples": 3193, "samples_on_other_date": 133,
            }],
            "recurrence": {"years_checked": [2028, 2029, 2030],
                           "years_with_differences": [2028, 2029, 2030], "every_year": True},
        })

    def test_difference_in_one_year_does_not_recur(self):
        old = self.zones("old", {"Test/Zone": "MST7"})
        new = self.zones("new", {"Test/Zone": ONE_YEAR})
        # The last sample is in 2026 although --end is in 2027, so 2027 is the first year scanned.
        report, status = rules.diff_report(
            "Test/Zone", old=old, new=new, start=date(2026, 12, 1), end=date(2027, 1, 1), step=HOUR)
        self.assertEqual((report["differences"], status), ([], 0))
        self.assertEqual(report["recurrence"], {
            "years_checked": [2027, 2028, 2029], "years_with_differences": [2027], "every_year": False,
        })
        # June is 30 days = 720 samples; -07:00 and -06:00 split the date at 06:00 UTC each day.
        report = rules.diff_rules("Test/Zone", old=old, new=new,
                                  start=date(2027, 1, 1), end=date(2028, 1, 1), step=HOUR)
        self.assertEqual(report["differences"], [{
            "first_utc": "2027-06-01T00:00:00+00:00", "last_utc": "2027-06-30T23:00:00+00:00",
            "old_offset": "-07:00", "new_offset": "-06:00", "samples": 720, "samples_on_other_date": 30,
        }])
        self.assertEqual(report["recurrence"], {
            "years_checked": [2028, 2029, 2030], "years_with_differences": [], "every_year": False,
        })

    def test_identical_files_skip_sampling_with_the_same_report(self):
        old = self.zones("old", {"Test/Zone": "MST7"})
        # The same offsets in different bytes, so this one is sampled.
        renamed = self.zones("renamed", {"Test/Zone": "XST7"})
        sampled, status = rules.diff_report("Test/Zone", old=old, new=renamed, **DAY, max_samples=100)
        self.assertEqual((sampled["checked"], sampled["differences"], status), (24, [], 0))
        with mock.patch.object(rules, "iter_probe_instants", side_effect=AssertionError("sampled")):
            skipped, status = rules.diff_report("Test/Zone", old=old, new=old, **DAY, max_samples=100)
        self.assertEqual(status, 0)
        self.assertEqual(skipped, {**sampled, "new": sampled["old"]})

    def test_zone_missing_on_one_side(self):
        full = self.zones("full", {"UTC": "UTC0", "Test/Zone": "MST7"})
        less = self.zones("less", {"UTC": "UTC0"})
        self.assertEqual(rules.diff_report("Test/Zone", old=less, new=full, **DAY),
                         ({"zone": "Test/Zone", "old_has_zone": False}, 1))
        self.assertEqual(rules.diff_report("Test/Zone", old=full, new=less, **DAY),
                         ({"zone": "Test/Zone", "new_has_zone": False}, 1))

    def test_zone_missing_on_both_sides(self):
        source = self.zones("old", {"UTC": "UTC0"})
        with self.assertRaisesRegex(ValueError, "Neither source has time zone 'Mars/Base'"):
            rules.diff_rules(["UTC", "Mars/Base"], old=source, new=source, **DAY)

    def test_several_zones_and_all(self):
        old = rules.open_source(self.zones("old", {"UTC": "UTC0", "Test/Zone": PACIFIC, "Test/Old": "MST7"}))
        new = rules.open_source(self.zones("new", {"UTC": "UTC0", "Test/Zone": "MST7", "Test/New": "MST7"}))
        several, status = rules.diff_report(["UTC", "Test/Zone", "UTC"], old=old, new=new, **WINTER)
        self.assertEqual(status, 1)
        self.assertEqual(list(several), ["zones", "reports", "summary"])
        self.assertEqual(several["zones"], ["UTC", "Test/Zone"])
        self.assertEqual([len(report["differences"]) for report in several["reports"]], [0, 1])
        self.assertEqual(several["summary"], {
            "zones": 2, "agree": 1, "disagree": 1, "postgres_unrecognized": [],
            "python_unrecognized": [], "disagreeing": ["Test/Zone"],
        })

        everything = rules.diff_rules("all", old=old, new=new, **WINTER)
        self.assertEqual(everything["zones"], ["Test/New", "Test/Old", "Test/Zone", "UTC"])
        self.assertEqual(everything["reports"][:2], [
            {"zone": "Test/New", "old_has_zone": False}, {"zone": "Test/Old", "new_has_zone": False},
        ])
        self.assertEqual(everything["reports"][2:], several["reports"][::-1])
        self.assertEqual(everything["summary"], {
            "zones": 4, "agree": 1, "disagree": 3, "postgres_unrecognized": [],
            "python_unrecognized": [], "disagreeing": ["Test/New", "Test/Old", "Test/Zone"],
        })
        self.assertEqual(rules.diff_rules(["all"], old=old, new=new, **WINTER), everything)

    def test_all_keeps_its_shape_for_one_zone(self):
        source = self.zones("old", {"UTC": "UTC0"})
        report, status = rules.diff_report("all", old=source, new=source, **DAY)
        self.assertEqual((report["zones"], report["summary"]["agree"], status), (["UTC"], 1, 0))

    def test_all_requires_at_least_one_eligible_zone_across_both_sources(self):
        factory = self.zones("factory", {"Factory": "UTC0"})
        with self.assertRaisesRegex(ValueError, "No eligible time zones"):
            rules.diff_rules("all", old=factory, new=factory, **DAY)
        utc = self.zones("utc", {"UTC": "UTC0"})
        report, status = rules.diff_report("all", old=factory, new=utc, **DAY)
        self.assertEqual(status, 1)
        self.assertEqual(report["reports"], [{"zone": "UTC", "old_has_zone": False}])

    def test_step_label(self):
        source = rules.open_source(self.zones("old", {"UTC": "UTC0"}))

        def labels(seconds, **options):
            report, _ = rules.diff_report("UTC", old=source, new=source, start=DAY["start"], end=DAY["end"],
                                          step=timedelta(seconds=seconds), **options)
            return {key: value for key, value in report.items() if key.startswith("step_")}

        self.assertEqual(labels(900), {"step_minutes": 15})
        self.assertEqual(labels(61), {"step_seconds": 61})
        self.assertEqual(labels(900, spacing={"step_seconds": 900}), {"step_seconds": 900})

    def test_recurrence_stops_at_the_last_year_datetime_can_scan(self):
        zone = ZoneInfo.from_file(BytesIO(zone_bytes("UTC0")))
        self.assertEqual(rules.recurrence(zone, zone, 9996, HOUR)["years_checked"], [9997, 9998])
        self.assertEqual(rules.recurrence(zone, zone, 9999, HOUR), {
            "years_checked": [], "years_with_differences": [], "every_year": None})

    def test_recurrence_coarsens_a_fine_grid(self):
        old = ZoneInfo.from_file(BytesIO(zone_bytes("MST7")))
        new = ZoneInfo.from_file(BytesIO(zone_bytes(ONE_YEAR)))
        # 31,536,000 s / 500,000 = 63.07 and the leap year's 31,622,400 s / 500,000 = 63.24.
        self.assertEqual(rules.recurrence(old, new, 2026, timedelta(seconds=1)), {
            "years_checked": [2027, 2028, 2029], "years_with_differences": [2027],
            "every_year": False, "step_seconds": 64,
        })
        # 2028 is a leap year of 8784 hours: it fits exactly, or with one sample less
        # needs 31,622,400 / 8783 = 3600.4 s.
        self.assertNotIn("step_seconds", rules.recurrence(old, old, 2026, HOUR, 8784))
        self.assertEqual(rules.recurrence(old, old, 2026, HOUR, 8783)["step_seconds"], 3601)

    def test_invalid_requests(self):
        source = self.zones("old", {"UTC": "UTC0"})
        for message, zones, options in (
            ("--end must be after --start", "UTC", {"end": DAY["start"]}),
            ("must be positive", "UTC", {"step": timedelta(0)}),
            ("Probe would check 24 instants", "UTC", {"max_samples": 23}),
            ("whole number of seconds", "UTC", {"step": timedelta(seconds=1.5)}),
            ("at least one time zone", [], {}),
            ("--zone all must be used on its own", ["all", "UTC"], {}),
        ):
            with self.subTest(message), self.assertRaisesRegex(ValueError, message):
                rules.diff_rules(zones, old=source, new=source, **{**DAY, **options})

    def test_datetime_bounds_are_not_silently_sampled_from_midnight(self):
        old = self.zones("old", {"Test/Zone": PACIFIC})
        new = self.zones("new", {"Test/Zone": "MST7"})
        noon = datetime(2026, 11, 1, 12)
        with self.assertRaisesRegex(ValueError, "date"):
            rules.diff_rules("Test/Zone", old=old, new=new, start=noon, end=noon + HOUR)
        for bound in ("start", "end"):
            for tz in (None, UTC):
                options = {**WINTER, bound: datetime(2026, 11, 1, 12, tzinfo=tz)}
                with self.subTest(bound=bound, tz=tz), self.assertRaisesRegex(ValueError, "date"):
                    rules.diff_rules("Test/Zone", old=old, new=new, **options)

    def test_default_range_is_731_days_from_today(self):
        source = self.zones("old", {"UTC": "UTC0"})
        report = rules.diff_rules("UTC", old=source, new=source)
        start, end = (date.fromisoformat(report[key]) for key in ("start", "end"))
        self.assertLessEqual(abs(datetime.now(UTC).date() - start), timedelta(days=1))
        self.assertEqual((end - start).days, 731)
        self.assertEqual(report["checked"], 731 * 96)


class SummarizeTests(TestCase):
    def test_probe_labels_are_the_default(self):
        instant = datetime(2026, 1, 1, 12, tzinfo=UTC)
        self.assertEqual(list(rules.summarize_spans([(instant, 0, 3600)], HOUR)[0]), [
            "first_utc", "last_utc", "python_offset", "postgres_offset", "samples", "samples_on_other_date",
        ])


class SourceTests(RulesTestCase):
    def test_names_exclude_everything_but_zones(self):
        real = {"UTC": "UTC0", "Test/Deep/Zone": "MST7"}
        files = {
            **real, "localtime": "MST7", "posixrules": "MST7", "Factory": "UTC0",
            "posix/UTC": "UTC0", "right/UTC": "UTC0", "zone.tab": b"# text\n", "Test/empty": b"",
        }
        sources = [
            rules.open_source(self.zones("tz", files)),
            rules.open_source(self.wheel({
                f"tzdata/zoneinfo/{name}": zone_bytes(spec) for name, spec in files.items()})),
        ]
        for source in sources:
            with self.subTest(source.label):
                self.assertEqual(source.names(), set(real))
                self.assertEqual(source.zone("Factory").key, "Factory")
                self.assertEqual(rules.diff_rules("Factory", old=source, new=source, **DAY)["differences"], [])
                self.assertEqual(source.zone("UTC").key, "UTC")
                self.assertIs(source.zone("UTC"), source.zone("UTC"))
                # A folder, a text file, and a name that only a case-blind file system would find.
                for name in ("Test", "zone.tab", "utc", "Mars/Base"):
                    self.assertIsNone(source.zone(name), name)

    def test_unsafe_names(self):
        source = rules.open_source(self.zones("tz", {"UTC": "UTC0"}))
        for name in ("", "/UTC", "../tz/UTC", "Test/../UTC", "Test\\Zone", "C:UTC", "C:/UTC", "UTC/", "./UTC"):
            with self.subTest(name), self.assertRaisesRegex(ValueError, "Invalid time zone name"):
                source.zone(name)

    def test_corrupt_zone_names_the_zone_and_source(self):
        good = zone_bytes(ONE_YEAR)
        for label, data in (
            ("header only", good[:20]), ("truncated", good[:-40]),
            ("footer", zone_bytes("not a rule")),
        ):
            with self.subTest(label):
                folder = self.zones("tz", {"Test/Zone": data})
                with self.assertRaises(ValueError) as raised:
                    rules.diff_rules("Test/Zone", old=folder, new=folder, **DAY)
                self.assertIn("'Test/Zone'", str(raised.exception))
                self.assertIn(str(folder), str(raised.exception))
                self.assertNotIn("\n", str(raised.exception))

    def test_tzdata_wheel_is_read_without_importing_it(self):
        path = self.wheel({"tzdata/__init__.py": TZDATA_INIT,
                           "tzdata/zoneinfo/__init__.py": "raise RuntimeError('executed')",
                           "tzdata/zoneinfo/Test/Zone": zone_bytes(PACIFIC)})
        modules, search_path = set(sys.modules), list(sys.path)
        new = self.zones("new", {"Test/Zone": "MST7"})
        report = rules.diff_rules("all", old=str(path), new=new, **WINTER)["reports"][0]
        self.assertEqual(report["old"], {"source": str(path), "iana_version": "2099a"})
        self.assertEqual(report["differences"][0]["samples"], 3193)
        self.assertFalse({name for name in set(sys.modules) - modules if name.startswith("tzdata")})
        self.assertEqual(sys.path, search_path)

    def test_tzdata_zi_comes_before_init(self):
        path = self.wheel({"tzdata/__init__.py": TZDATA_INIT,
                           "tzdata/zoneinfo/tzdata.zi": "# version 2099c\n# more\n",
                           "tzdata/zoneinfo/UTC": zone_bytes("UTC0")})
        self.assertEqual(rules.open_source(path).iana_version, "2099c")

    def test_pytz_wheel(self):
        for quote in "'\"":
            path = self.wheel({"pytz/__init__.py": f"import nothing\nOLSON_VERSION = {quote}2099d{quote}\n",
                               # What real pytz releases ship.
                               "pytz/zoneinfo/tzdata.zi": "# version unknown\n",
                               "pytz/zoneinfo/UTC": zone_bytes("UTC0")})
            source = rules.open_source(path)
            self.assertEqual((source.iana_version, source.names()), ("2099d", {"UTC"}))

    def test_unusable_wheels(self):
        text = self.root / "text.whl"
        text.write_bytes(b"not a zip")
        other = self.wheel({"other/__init__.py": ""}, "other.whl")
        empty = self.wheel({"tzdata/zoneinfo/zone.tab": "# text"}, "empty.whl")
        damaged = self.wheel({"tzdata/zoneinfo/UTC": zone_bytes("UTC0")}, "damaged.whl")
        data = bytearray(damaged.read_bytes())
        # A local zip header is 30 bytes and the name; five more is inside the compressed content.
        data[30 + len("tzdata/zoneinfo/UTC") + 5] ^= 0xFF
        damaged.write_bytes(data)
        for path in (text, other, empty, damaged):
            with self.subTest(path.name), self.assertRaisesRegex(ValueError, path.name):
                rules.open_source(path)

    def test_unusable_paths(self):
        with self.assertRaisesRegex(FileNotFoundError, "nowhere"):
            rules.open_source(self.root / "nowhere")
        (self.root / "empty").mkdir()
        with self.assertRaisesRegex(ValueError, "holds no compiled time zones"):
            rules.open_source(self.root / "empty")
        parent = self.zones("tzdata", {"zoneinfo/UTC": "UTC0"})
        with self.assertRaisesRegex(ValueError, "pass the zoneinfo directory inside it"):
            rules.open_source(parent)
        (self.root / "tz.tar.gz").write_bytes(b"")
        with self.assertRaisesRegex(ValueError, "neither a directory nor a .whl"):
            rules.open_source(self.root / "tz.tar.gz")

    def test_system_uses_the_first_existing_directory(self):
        folder = str(self.zones("tz", {"UTC": "UTC0", "+VERSION": b"2099e\n"}))
        with mock.patch.object(zoneinfo, "TZPATH", (str(self.root / "nowhere"), folder)):
            self.assertEqual(rules.open_source("system").describe(),
                             {"source": folder, "iana_version": "2099e"})
        with mock.patch.object(zoneinfo, "TZPATH", ()), self.assertRaisesRegex(ValueError, "PYTHONTZPATH"):
            rules.open_source("system")

    def test_packages_that_are_not_installed(self):
        with mock.patch.dict(sys.modules, {"tzdata": None, "pytz": None}):
            with self.assertRaisesRegex(ValueError, "needs tzdata"):
                rules.open_source("tzdata")
            with self.assertRaisesRegex(ValueError, r"pip install 'tzskew\[pytz\]'"):
                rules.open_source("pytz")

    def test_installed_packages(self):
        for package, constant in (("tzdata", "IANA_VERSION"), ("pytz", "OLSON_VERSION")):
            with self.subTest(package):
                if not util.find_spec(package):
                    self.skipTest(f"{package} is not installed")
                source = rules.open_source(package)
                self.assertEqual(source.describe(), {
                    "source": f"{package} package",
                    "iana_version": getattr(importlib.import_module(package), constant),
                })
                self.assertIn("America/Vancouver", source.names())

    @skipUnless(Path("/usr/share/zoneinfo/tzdata.zi").exists() and util.find_spec("tzdata"),
                "needs system and packaged timezone data")
    def test_system_against_tzdata(self):
        report = rules.diff_rules("America/Vancouver", old="/usr/share/zoneinfo", new="tzdata", **DAY)
        self.assertEqual(report["checked"], 24)
        self.assertTrue(report["old"]["iana_version"] and report["new"]["iana_version"])
