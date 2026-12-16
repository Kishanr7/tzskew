import argparse
import struct
import sys
import unittest
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from tzskew_table import add_input_arguments, is_parquet, parse_timestamp, read_rows, whole_amount

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    pa = None
try:
    import pandas as pd
except ImportError:
    pd = None

needs_pyarrow = unittest.skipUnless(pa, "pyarrow is not installed")
needs_pandas = unittest.skipUnless(pa and pd, "needs pandas and pyarrow")

VANCOUVER = "America/Vancouver"
GOOD = "2026-11-02T07:30:00Z"
INSTANT = datetime(2026, 11, 2, 7, 30, tzinfo=UTC)
OPTIONS = {"zone_col": "zone", "amount_col": "amount",
           "zone_exists": {VANCOUVER, "Asia/Tokyo"}.__contains__}
# (id, timestamp, zone, amount) and the reason each row is rejected, if any.
MIXED = [
    (("pay_1", GOOD, VANCOUVER, "100"), None),
    ((" ", GOOD, VANCOUVER, "1"), "missing_id"),
    (("pay_2", GOOD, VANCOUVER, "1"), "duplicate_id"),
    (("pay_3", "", VANCOUVER, "1"), "null_timestamp"),
    (("pay_4", "2026-11-02T07:30:00", VANCOUVER, "1"), "naive_timestamp"),
    (("pay_5", "yesterday", VANCOUVER, "1"), "invalid_timestamp"),
    (("pay_6", GOOD, "", "1"), "null_zone"),
    (("pay_7", GOOD, "Mars/Base", "1"), "unknown_zone"),
    (("pay_8", GOOD, VANCOUVER, "1.5"), "invalid_amount"),
    (("pay_2", "", "", ""), "duplicate_id"),
    (("pay_9", "2026-11-02T00:30:00-07:00", "Asia/Tokyo", "-7"), None),
]
MIXED_ROWS = [("pay_1", INSTANT, VANCOUVER, 100), ("pay_9", INSTANT, "Asia/Tokyo", -7)]


def rejected(key, first):
    return {
        "count": 9,
        "by_reason": {"missing_id": 1, "duplicate_id": 2, "null_timestamp": 1, "naive_timestamp": 1,
                      "invalid_timestamp": 1, "null_zone": 1, "unknown_zone": 1, "invalid_amount": 1},
        "rows": [{key: number, "id": row[0], "reason": reason}
                 for number, (row, reason) in enumerate(MIXED, first) if reason],
    }


def table(**columns):
    return pa.table({"id": ["a"], "timestamp": [GOOD], **columns})


def stamps(values, unit="us", tz="UTC"):
    return pa.table({"id": [f"r{i}" for i in range(len(values))],
                     "timestamp": pa.array(values, pa.int64()).cast(pa.timestamp(unit, tz))})


class TableTestCase(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)

    def write(self, text, name="events.csv"):
        path = self.directory / name
        path.write_text(text, encoding="utf-8")
        return path

    def assert_fails(self, message, data, **options):
        with self.assertRaisesRegex(ValueError, message) as caught:
            read_rows(data, **options)
        self.assertNotIn("\n", str(caught.exception))
        return str(caught.exception)


class CsvTests(TableTestCase):
    def test_rejects_one_row_for_each_reason(self):
        # An extra column and a different column order are fine.
        path = self.write("note,amount,zone,timestamp,id\n" + "".join(
            f"x,{amount},{zone},{timestamp},{key}\n" for (key, timestamp, zone, amount), _ in MIXED
        ))
        for mode in ("report", "ignore"):
            with self.subTest(mode=mode):
                self.assertEqual(read_rows(str(path), bad_rows=mode, **OPTIONS),
                                 (MIXED_ROWS, rejected("row", 2)))

    def test_custom_names_and_clean_input(self):
        path = self.write(f"﻿payment,at\n7,{GOOD}\n", "EVENTS.CSV")
        self.assertEqual(read_rows(path, id_col="payment", ts_col="at"),
                         ([("7", INSTANT, None, None)], {"count": 0, "by_reason": {}, "rows": []}))

    def test_fail_mode_names_the_first_bad_row(self):
        cases = [
            (f" ,{GOOD},UTC,1", "CSV line 3 requires an ID"),
            (f"ok,{GOOD},UTC,1", "CSV line 2 has a duplicate ID 'ok', repeated on CSV line 3"),
            ("a,,UTC,1", "CSV line 3 has no timestamp"),
            ("a,2026-11-02T07:30:00,UTC,1", "CSV line 3 requires a timestamp with a UTC offset"),
            ("a,2026-12-31T23:59:60Z,UTC,1", "CSV line 3 has a leap second"),
            (f"a,{GOOD},,1", "CSV line 3 has no timezone"),
            (f"a,{GOOD},Mars/Base,1", "CSV line 3 has an unknown timezone 'Mars/Base'"),
            (f"a,{GOOD},UTC,{'9' * 5000}", "CSV line 3 requires an integer amount"),
        ]
        for line, message in cases:
            with self.subTest(message=message):
                path = self.write(f"id,timestamp,zone,amount\nok,{GOOD},UTC,1\n{line}\n")
                self.assert_fails(message, path, zone_col="zone", amount_col="amount",
                                  zone_exists={"UTC"}.__contains__)

    def test_structural_errors_abort_in_every_mode(self):
        cases = [
            ("", "empty"), ("id,timestamp\n", "at least one row"),
            (f"id,time\na,{GOOD}\n", "no column named 'timestamp'"),
            (f"id,id,timestamp\na,b,{GOOD}\n", "more than one column named 'id'"),
            (f"id,timestamp\na,{GOOD}\nb\n", "CSV line 3 requires 2 fields"),
        ]
        for text, message in cases:
            for mode in ("fail", "report", "ignore"):
                with self.subTest(message=message, mode=mode):
                    self.assert_fails(message, self.write(text), bad_rows=mode)

    def test_caps_listed_rows_but_counts_all(self):
        path = self.write("id,timestamp\n" + f",{GOOD}\n" * 1005 + f"ok,{GOOD}\n")
        rows, report = read_rows(path, bad_rows="report")
        self.assertEqual((len(rows), report["count"], report["by_reason"], len(report["rows"])),
                         (1, 1005, {"missing_id": 1005}, 1000))

    def test_no_valid_rows_says_why(self):
        path = self.write(f"id,timestamp\na,{GOOD}\na,{GOOD}\nb,\n")
        self.assert_fails("no valid rows.*2 duplicate_id, 1 null_timestamp", path, bad_rows="ignore")

        path = self.write("id,timestamp\na,2026-11-02T07:30:00\n")
        self.assert_fails(r"no valid rows \(1 naive_timestamp\) \(use --naive-as-utc if", path, bad_rows="report")

    def test_decimals_with_places_are_not_minor_units(self):
        self.assertIsNone(whole_amount(Decimal("5.00")))
        self.assertEqual(whole_amount(Decimal("5")), 5)

    def test_naive_strings_as_utc_keep_other_checks(self):
        path = self.write("id,timestamp\nnaive,2026-11-02T07:30:00\noffset,2026-11-02T00:30:00-07:00\n"
                          "leap,2026-12-31T23:59:60\nfine,2026-11-02T07:30:00.1234567\n")
        rows, report = read_rows(path, naive_as_utc=True, bad_rows="report")
        self.assertEqual([row[:2] for row in rows], [("naive", INSTANT), ("offset", INSTANT)])
        self.assertEqual(report["by_reason"], {"invalid_timestamp": 2})

    def test_date_alone_is_midnight(self):
        path = self.write("id,timestamp\na,2026-11-02\nb,2026-W45-1\nc,20261102T00\nd,2026W45T00\n")
        self.assert_fails("UTC offset", path)
        self.assertEqual([row.instant for row in read_rows(path, naive_as_utc=True)[0]],
                         [datetime(2026, 11, 2, tzinfo=UTC)] * 4)

    def test_checks_each_zone_once(self):
        path = self.write("id,timestamp,zone\n" + "".join(f"{i},{GOOD},Z{i % 2}\n" for i in range(6)))
        exists = Mock(return_value=True)
        read_rows(path, zone_col="zone", zone_exists=exists)
        self.assertEqual(exists.call_count, 2)

    def test_rejects_unsupported_input(self):
        self.assert_fails(r"\.csv file.*\.parquet file", self.write("x", "events.json"))
        self.assert_fails("bad_rows must be", self.write("x"), bad_rows="skip")
        with self.assertRaisesRegex(TypeError, "pandas DataFrame, not builtins.list"):
            read_rows([("a", GOOD)])
        with self.assertRaises(FileNotFoundError):
            read_rows(self.directory / "missing.csv")

    def test_is_parquet(self):
        (self.directory / "x.csv").mkdir()
        for name, expected in (("x.csv", True), ("a.PARQUET", True), ("a.csv", False), ("a", False)):
            with self.subTest(name=name):
                self.assertIs(is_parquet(str(self.directory / name)), expected)

    def test_missing_pyarrow_has_install_hint(self):
        with patch.dict(sys.modules, {"pyarrow": None}):
            self.assert_fails(r"pip install 'tzskew\[parquet\]'", self.directory / "a.parquet")

    def test_parse_timestamp_keeps_csv_wording(self):
        self.assertEqual(parse_timestamp(GOOD, 4), INSTANT)
        with self.assertRaisesRegex(ValueError, "^CSV line 4 requires a timestamp with a UTC offset"):
            parse_timestamp("2026-11-02T07:30:00", 4)

    def test_arguments(self):
        parser = argparse.ArgumentParser()
        add_input_arguments(parser)
        self.assertEqual(vars(parser.parse_args([])), {
            "id_col": "id", "ts_col": "timestamp", "amount_col": None,
            "naive_as_utc": False, "bad_rows": "fail",
        })


@needs_pyarrow
class ArrowTests(TableTestCase):
    def test_rejects_one_row_for_each_reason(self):
        names = ["id", "timestamp", "zone", "amount"]
        columns = [list(column) for column in zip(*(row for row, _ in MIXED))]
        data = pa.table(dict(zip(names, columns), note=["x"] * len(MIXED)))
        single = self.directory / "events.parquet"
        pq.write_table(data, single)
        hive = self.directory / "hive.csv"  # A directory is Parquet whatever its name.
        for number, part in enumerate((data.slice(0, 5), data.slice(5))):
            folder = hive / f"dt=2026-11-0{number + 1}"
            folder.mkdir(parents=True)
            pq.write_table(part, folder / "part.parquet")
        for name, source in (("table", data), ("file", single), ("directory", hive)):
            with self.subTest(source=name):
                self.assertEqual(read_rows(source, bad_rows="report", **OPTIONS),
                                 (MIXED_ROWS, rejected("row_index", 0)))

    def test_hive_id_partitions_keep_original_spelling(self):
        for key in ("0001", "1", "2"):
            folder = self.directory / f"id={key}" / "zone=America%2FVancouver"
            folder.mkdir(parents=True)
            pq.write_table(pa.table({"timestamp": [GOOD]}), folder / "part.parquet")
        rows, rejected = read_rows(self.directory, zone_col="zone", bad_rows="report")
        self.assertEqual(rejected["count"], 0)
        self.assertEqual({r.id: r.zone for r in rows}, dict.fromkeys(("0001", "1", "2"), VANCOUVER))

    def test_zone_as_partition_key(self):
        for key, folder in (("a", "zone=America%2FVancouver"), ("b", "zone=Asia%2FTokyo"),
                            ("c", "zone=__HIVE_DEFAULT_PARTITION__")):
            path = self.directory / "events" / folder
            path.mkdir(parents=True)
            pq.write_table(table(id=[key]), path / "part.parquet")
        rows, report = read_rows(self.directory / "events", bad_rows="report",
                                 zone_col="zone", zone_exists=OPTIONS["zone_exists"])
        self.assertEqual({row.id: row.zone for row in rows}, {"a": VANCOUVER, "b": "Asia/Tokyo"})
        self.assertEqual(report["by_reason"], {"null_zone": 1})

    def test_fail_mode_uses_row_index(self):
        for value, message in (("2026-12-31T23:59:60Z", "Row 0 has a leap second"),
                               ("2026-11-02", "Row 0 requires a timestamp with a UTC offset"),
                               (None, "Row 0 has no timestamp")):
            with self.subTest(value=value):
                self.assertNotIn("CSV", self.assert_fails(message, table(timestamp=[value])))

    def test_units_floor_and_range(self):
        second = timedelta(seconds=1)
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        cases = [("s", -1, epoch - second), ("ms", -1, epoch - second / 1000),
                 ("us", -1, epoch - second / 10**6), ("ns", -1, epoch - second / 10**6),
                 ("ns", 1999, epoch + second / 10**6)]
        for unit, value, expected in cases:
            with self.subTest(unit=unit, value=value):
                self.assertEqual(read_rows(stamps([value], unit, VANCOUVER))[0][0].instant, expected)
        rows, report = read_rows(stamps([0, 2**62, -(2**62), None], "s"), bad_rows="report")
        self.assertEqual((len(rows), report["by_reason"]), (1, {"invalid_timestamp": 2, "null_timestamp": 1}))

    def test_naive_arrow_timestamps(self):
        data = stamps([0], tz=None)
        self.assert_fails(r"Row 0 requires a timestamp with a timezone \(use --naive-as-utc if", data)
        self.assertEqual(read_rows(data, naive_as_utc=True)[0][0].instant, datetime(1970, 1, 1, tzinfo=UTC))

    def test_id_types(self):
        for ids, expected in ((pa.array([7]), 7), (pa.array(["x"]).dictionary_encode(), "x"),
                              (pa.array(["x"], pa.large_string()), "x")):
            with self.subTest(type=str(ids.type)):
                self.assertEqual(read_rows(table(id=ids))[0][0].id, expected)
        data = pa.table({"id": [1, None, 2, 2], "timestamp": [GOOD] * 4})
        self.assertEqual(read_rows(data, bad_rows="report")[1]["rows"], [
            {"row_index": 1, "id": None, "reason": "missing_id"},
            {"row_index": 2, "id": 2, "reason": "duplicate_id"},
            {"row_index": 3, "id": 2, "reason": "duplicate_id"},
        ])

    def test_rejects_wrong_column_types(self):
        day = [date(2026, 11, 2)]
        for columns, message in (({"id": [1.5]}, "'id'.*fractions"), ({"timestamp": day}, "'timestamp'.*date32"),
                                 ({"timestamp": [5]}, "'timestamp'.*int64"), ({"zone": [5]}, "'zone'.*int64")):
            with self.subTest(message=message):
                self.assert_fails(message, table(**{"zone": ["UTC"], **columns}), zone_col="zone")

    def test_amounts(self):
        cases = [(5, 5), ("+5", 5), (Decimal("5"), 5), (5.0, 5), (-5.0, -5), (None, None), (True, None),
                 ("9" * 39, None), ("9" * 38, 10**38 - 1), (5.5, None), (float("nan"), None), (float("inf"), None),
                 (2.0**53, None), ("5.0", None), ("٥", None), ("5\n", None), (date(2026, 1, 1), None)]
        for value, expected in cases:
            with self.subTest(value=value):
                data = table(amount=[value])
                if expected is None:
                    self.assert_fails("Row 0 requires an integer amount", data, amount_col="amount")
                else:
                    amount = read_rows(data, amount_col="amount")[0][0].amount
                    self.assertEqual((type(amount), amount), (int, expected))

    def test_decimal_amounts_need_scale_zero(self):
        def amounts(text, kind):
            return table(amount=pa.array([Decimal(text)], kind))

        message = (r"^Column 'amount' is decimal\(10,2\); tzskew needs integer minor units such as cents\. "
                   r"Multiply by 10\*\*2 and cast to an integer type\.$")
        dollars = amounts("5.00", pa.decimal128(10, 2))
        directory = self.directory / "mixed"
        directory.mkdir()
        pq.write_table(dollars, self.directory / "dollars.parquet")
        pq.write_table(table(amount=[500]), directory / "a.parquet")
        pq.write_table(dollars, directory / "b.parquet")
        for data in (dollars, self.directory / "dollars.parquet", directory):
            for bad_rows in ("fail", "ignore"):
                with self.subTest(data=type(data), bad_rows=bad_rows):
                    self.assert_fails(message, data, amount_col="amount", bad_rows=bad_rows)
        whole = amounts("5", pa.decimal128(12, 0))
        self.assertEqual(read_rows(whole, amount_col="amount")[0][0].amount, 5)

    def test_unreadable_parquet(self):
        path = self.directory / "events.parquet"
        with self.assertRaises(FileNotFoundError):
            read_rows(path)
        pq.write_table(pa.table({"id": ["abc"] * 5000, "timestamp": [GOOD] * 5000}), path)
        self.assert_fails("no column named 'when'", path, ts_col="when")
        content = path.read_bytes()
        damaged = {"page": content[:10] + b"\xff" * 12 + content[22:],
                   "footer": content[:-60] + b"\xff" * 52 + content[-8:], "not Parquet": b"nope"}
        for part, data in damaged.items():
            with self.subTest(part=part):
                path.write_bytes(data)
                self.assert_fails("Cannot read Parquet input", path)

    def test_int96_dates_outside_the_nanosecond_range(self):
        def int96(day):
            return struct.pack("<qi", 0, day.toordinal() + 1721425)  # Nanoseconds of day, Julian day.

        path = self.directory / "spark.parquet"
        near = datetime(2026, 11, 2)
        pq.write_table(pa.table({"id": ["a"], "timestamp": pa.array([near], pa.timestamp("us"))}), path,
                       use_deprecated_int96_timestamps=True, compression="none", use_dictionary=False,
                       write_statistics=False)
        content = path.read_bytes()
        self.assertEqual(content.count(int96(near)), 1)
        # pyarrow cannot write these as INT96, but Spark can.
        for far in (datetime(1600, 1, 1), datetime(9999, 12, 31)):
            with self.subTest(far=far):
                path.write_bytes(content.replace(int96(near), int96(far)))
                self.assertEqual(read_rows(path, naive_as_utc=True)[0][0].instant, far.replace(tzinfo=UTC))

    def test_files_that_disagree_on_a_type(self):
        aware, naive = stamps([0]), stamps([1], tz=None)
        for name, (first, second), message in [
            ("stamps", (aware, naive), "'timestamp'.*with a timezone and timestamps without"),
            ("reversed", (naive, aware), "'timestamp'.*with a timezone and timestamps without"),
            ("ids", (table(id=pa.array([1])), table(id=["01"])), "'id'.*integers and strings"),
        ]:
            with self.subTest(name=name):
                directory = self.directory / name
                directory.mkdir()
                pq.write_table(first, directory / "a.parquet")
                pq.write_table(second, directory / "b.parquet")
                self.assert_fails(message, directory)
        for name in ("stamps", "reversed"):
            pq.write_table(table(id=["other"], timestamp=stamps([1], tz=None)["timestamp"]),
                           self.directory / name / ("b.parquet" if name == "stamps" else "a.parquet"))
            with self.subTest(name=name, naive_as_utc=True):
                rows = read_rows(self.directory / name, naive_as_utc=True)[0]
                self.assertEqual({row.id: row.instant.microsecond for row in rows}, {"r0": 0, "other": 1})
        for name, columns in [("widths", ({"id": pa.array([1])}, {"id": pa.array([2], pa.int32())})),
                              ("gap", ({"id": pa.array([1])}, {"id": [2.0]})),
                              ("amounts", ({"id": [1], "amount": [1]}, {"id": [2], "amount": [2.0]}))]:
            with self.subTest(name=name):
                directory = self.directory / name
                directory.mkdir()
                for file, values in zip(("a.parquet", "b.parquet"), columns, strict=True):
                    pq.write_table(table(**values), directory / file)
                amount_col = "amount" if name == "amounts" else None
                self.assertEqual([row.id for row in read_rows(directory, amount_col=amount_col)[0]], [1, 2])

    def test_mixed_amount_types_cannot_turn_into_cents(self):
        cents = table(amount=[12])
        for value in (True, INSTANT):
            other = table(id=["b"], amount=[value])
            for first in (True, False):
                with self.subTest(value=value, first=first):
                    pq.write_table(other if first else cents, self.directory / "a.parquet")
                    pq.write_table(cents if first else other, self.directory / "b.parquet")
                    self.assert_fails("disagree on column 'amount'", self.directory,
                                      amount_col="amount", bad_rows="ignore")

    def test_integer_first_file_cannot_hide_unsafe_floats(self):
        pq.write_table(table(id=[1], amount=[1]), self.directory / "a.parquet")
        for column in ("id", "amount"):
            with self.subTest(column=column):
                values = {"id": [2], "amount": [2], column: [float(2**53)]}
                pq.write_table(table(**values), self.directory / "b.parquet")
                self.assert_fails(r"2\*\*53", self.directory, amount_col="amount")

    def test_directory_without_parquet_files(self):
        self.assert_fails("No Parquet files in", self.directory)

    def test_repeated_column(self):
        data = pa.Table.from_arrays([pa.array(["a"])] * 2 + [pa.array([GOOD])], ["id", "id", "timestamp"])
        path = self.directory / "events.parquet"
        pq.write_table(data, path)
        for source in (data, path):
            self.assert_fails("more than one column named 'id'", source)


@needs_pandas
class PandasTests(TableTestCase):
    def test_dataframe(self):
        data = pd.DataFrame({
            "id": ["a", "b", "c"], "timestamp": pd.to_datetime([GOOD, None, GOOD]), "amount": [5, 6, None],
            "unused": [object()] * 3,  # Arrow cannot convert this column.
        }, index=[7, 8, 9])
        self.assertEqual(read_rows(data, amount_col="amount", bad_rows="report"), (
            [("a", INSTANT, None, 5)],
            {"count": 2, "by_reason": {"null_timestamp": 1, "invalid_amount": 1},
             "rows": [{"row_index": 1, "id": "b", "reason": "null_timestamp"},
                      {"row_index": 2, "id": "c", "reason": "invalid_amount"}]},
        ))
        self.assert_fails("no column named 'when'", data, ts_col="when")
        self.assert_fails("Cannot read DataFrame", pd.DataFrame({"id": ["a", 1], "timestamp": [GOOD] * 2}))

    def test_integer_ids_with_a_gap(self):
        data = pd.DataFrame({"id": [7, None, 9], "timestamp": [GOOD] * 3})
        rows, rejected = read_rows(data, bad_rows="report")
        self.assertEqual([row.id for row in rows], [7, 9])
        self.assertEqual(rejected["by_reason"], {"missing_id": 1})

    def test_object_datetimes(self):
        aware = INSTANT.astimezone(timezone(timedelta(hours=-7)))
        data = pd.DataFrame({"id": ["a", "b"], "timestamp": pd.Series(
            [aware, INSTANT.replace(tzinfo=None)], dtype=object)})
        self.assert_fails("with and without a timezone", data)
        self.assertEqual([row.instant for row in read_rows(data, naive_as_utc=True)[0]], [INSTANT] * 2)


if __name__ == "__main__":
    unittest.main()
