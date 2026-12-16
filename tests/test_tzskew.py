import json
import os
from pathlib import Path
import subprocess
import sys
import tomllib
from tempfile import TemporaryDirectory
from unittest import TestCase

import psycopg
import psycopg.conninfo

from tzskew import compare, postgres_error_message, read_transactions


ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = ROOT / "examples" / "vancouver.csv"


class CsvTests(TestCase):
    def test_normalizes_offsets_preserving_ids_and_order(self):
        rows = self.read_csv("\ufeffid,timestamp\n\"a,b\",2026-11-02T01:00:00-07:00\nz,2026-11-02T07:00:00Z\n")
        self.assertEqual(
            [(key, instant.isoformat()) for key, instant in rows],
            [("a,b", "2026-11-02T08:00:00+00:00"), ("z", "2026-11-02T07:00:00+00:00")],
        )

    def test_rejects_invalid_input(self):
        for text in [
            "transaction,time\n",
            "id,timestamp\n",
            "id,timestamp\na,2026-11-02T07:30:00\n",
            "id,timestamp\na,2026-11-02T07:30:00Z\na,2026-11-02T07:30:00Z\n",
            "id,timestamp\na,2026-11-02T07:30:00Z,extra\n",
            "id,timestamp\n,2026-11-02T07:30:00Z\n",
        ]:
            with self.subTest(text=text), self.assertRaises(ValueError):
                self.read_csv(text)

    def test_timestamp_errors_say_what_is_wrong(self):
        for timestamp, message in [
            ("2016-12-31T23:59:60Z", "leap second"),
            ("2016-12-31 23:59:60+00:00", "leap second"),
            ("2026-11-02T07:30:00", "UTC offset"),
            ("yesterday", "requires an ISO 8601 timestamp"),
            ("0001-01-01T00:00:00+01:00", "outside the supported range"),
            ("2026-01-01T00:30:00+00:60", "invalid UTC offset"),
            ("20260101T003000-010060", "invalid UTC offset"),
            ("2026-01-01T23:59:59.9999999Z", "microsecond precision"),
            ("2026-01-01T12:30.5Z", "fractions to follow whole seconds"),
            ("2026-01-01T12:30:00+00:00:00.0000001", "microsecond precision"),
        ]:
            with self.subTest(timestamp=timestamp):
                with self.assertRaisesRegex(ValueError, f"CSV line 2 .*{message}"):
                    self.read_csv(f"id,timestamp\na,{timestamp}\n")

    def test_exact_fractions_in_basic_and_week_timestamps(self):
        for timestamp in ("20260101T010000.1250000+0100", "2026-W01-4T00:00:00.625+00:00:00.5"):
            with self.subTest(timestamp=timestamp):
                (_, instant), = self.read_csv(f"id,timestamp\na,{timestamp}\n")
                self.assertEqual(instant.isoformat(), "2026-01-01T00:00:00.125000+00:00")

    def read_csv(self, text):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "input.csv"
            path.write_text(text, encoding="utf-8")
            return read_transactions(path)


class ErrorMessageTests(TestCase):
    def test_removes_every_spelling_of_the_password(self):
        for dsn, secrets in [
            ("host=db user=app password=kw-secret", ["kw-secret"]),
            ("postgresql://app:p%40ss-secret@db/app", ["p%40ss-secret", "p@ss-secret"]),
            ("host=db password='two  words'", ["two  words"]),
        ]:
            with self.subTest(dsn=dsn):
                error = psycopg.OperationalError(
                    f"connection failed for {dsn} with {' and '.join(secrets)}\nFATAL: no"
                )
                message = postgres_error_message(error, dsn)
                self.assertIn("(OperationalError): connection failed", message)
                self.assertIn("FATAL: no", message)
                self.assertNotIn("\n", message)
                for secret in secrets:
                    self.assertNotIn(secret, message)
                    self.assertNotIn(" ".join(secret.split()), message)


class CliTests(TestCase):
    def test_missing_connection_exits_two(self):
        result = run_cli("UTC", "")
        self.assertEqual(result.returncode, 2)
        self.assertIn("TZSKEW_DSN", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_inaccessible_database_explains_without_password(self):
        result = run_cli(
            "UTC", "postgresql://nobody:test-secret@127.0.0.1:1/none"
        )
        self.assertEqual(result.returncode, 2)
        self.assertRegex(
            result.stderr, r"PostgreSQL connection or query failed \(\w+\): \S"
        )
        self.assertNotIn("test-secret", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_malformed_connection_string_shows_no_detail(self):
        result = run_cli("UTC", "host=localhost password=s3cret-value port")
        self.assertEqual(result.returncode, 2)
        self.assertIn("Check TZSKEW_DSN", result.stderr)
        self.assertNotIn("s3cret-value", result.stderr)

    def test_version_matches_the_package(self):
        with (ROOT / "pyproject.toml").open("rb") as stream:
            version = tomllib.load(stream)["project"]["version"]
        result = run_args("--version")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), f"tzskew {version}")

    def test_help_lists_every_command(self):
        result = run_args("--help")
        self.assertEqual(result.returncode, 0)
        for command in ("check", "probe", "baseline", "diff-rules", "upgrade-check"):
            self.assertIn(command, result.stdout)

    def test_check_command_and_legacy_form_behave_the_same(self):
        for args in (["check", "--zone", "UTC", str(EXAMPLE)], ["--zone", "UTC", str(EXAMPLE)]):
            with self.subTest(args=args):
                result = run_args(*args, dsn="")
                self.assertEqual(result.returncode, 2)
                self.assertIn("TZSKEW_DSN", result.stderr)

    def test_usage_errors_exit_two(self):
        for args in ([], ["baseline", "--zone", "UTC", str(EXAMPLE)], ["check"]):
            with self.subTest(args=args):
                result = run_args(*args)
                self.assertEqual(result.returncode, 2)
                self.assertIn("usage: tzskew", result.stderr)
                self.assertEqual(result.stdout, "")


def run_args(*args, dsn=None):
    env = {**os.environ}
    env.pop("TZSKEW_DSN", None)
    if dsn is not None:
        env["TZSKEW_DSN"] = dsn
    return subprocess.run(
        [sys.executable, "-m", "tzskew", *args],
        env=env, cwd=ROOT, capture_output=True, text=True, check=False, timeout=30,
    )


def run_cli(zone, dsn):
    return run_args("--zone", zone, str(EXAMPLE), dsn=dsn)


class PostgresTests(TestCase):
    def setUp(self):
        self.dsn = os.environ.get("TZSKEW_DSN")
        if not self.dsn:
            self.skipTest("Set TZSKEW_DSN to run PostgreSQL integration tests")

    def test_vancouver_reports_exact_movement_and_counts(self):
        result = run_cli("America/Vancouver", self.dsn)
        self.assertEqual(result.returncode, 1, result.stderr or result.stdout)
        report = json.loads(result.stdout)
        environment = report.pop("environment")
        self.assertEqual(environment["python"]["engine"], "python")
        self.assertEqual(environment["postgres"]["engine"], "postgres")
        self.assertTrue(environment["postgres"]["server_version"])
        self.assertEqual(report, {
            "zone": "America/Vancouver",
            "postgres_recognizes_zone": True,
            "checked": 3,
            "moved_transactions": [{
                "id": "txn-2", "timestamp_utc": "2026-11-02T07:30:00+00:00",
                "python_date": "2026-11-01", "postgres_date": "2026-11-02",
            }],
            "changed_daily_counts": [
                {"date": "2026-11-01", "python_count": 2, "postgres_count": 1, "delta": -1},
                {"date": "2026-11-02", "python_count": 1, "postgres_count": 2, "delta": 1},
            ],
        })

    def test_utc_agrees(self):
        result = run_cli("UTC", self.dsn)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["checked"], 3)
        self.assertEqual(report["moved_transactions"], [])
        self.assertEqual(report["changed_daily_counts"], [])

    def test_sql_ascii_client_returns_json_text(self):
        dsn = psycopg.conninfo.make_conninfo(self.dsn, client_encoding="SQL_ASCII")
        result = run_cli("UTC", dsn)
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["moved_transactions"], [])
        self.assertIsInstance(report["environment"]["postgres"]["server_version"], str)

    def test_movement_at_end_of_second_batch(self):
        rows = read_transactions(EXAMPLE)
        first = [(str(index), rows[0][1]) for index in range(1001)]
        report = compare(first + [rows[1]], "America/Vancouver", self.dsn)
        self.assertEqual(report["checked"], 1002)
        self.assertEqual([row["id"] for row in report["moved_transactions"]], ["txn-2"])

    def test_wrong_password_is_named_but_not_shown(self):
        dsn = psycopg.conninfo.make_conninfo(self.dsn, password="wrong-secret-value")
        result = run_cli("UTC", dsn)
        self.assertEqual(result.returncode, 2)
        self.assertIn("password authentication failed", result.stderr)
        self.assertNotIn("wrong-secret-value", result.stderr)
