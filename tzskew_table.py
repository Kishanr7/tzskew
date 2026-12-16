"""Read transactions from CSV, Parquet, pyarrow or pandas into plain rows."""

import csv
import re
import sys
from collections import Counter
from contextlib import contextmanager
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import cache
from pathlib import Path
from typing import NamedTuple


BAD_ROWS = ("fail", "report", "ignore")
MAX_REJECTED_ROWS = 1000
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# No IANA zone is further than this from UTC, even on local mean time. An instant closer
# to the ends of datetime's range might have no local date.
MAX_OFFSET = timedelta(hours=16)
FIRST_INSTANT = datetime.min.replace(tzinfo=UTC) + MAX_OFFSET
LAST_INSTANT = datetime.max.replace(tzinfo=UTC) - MAX_OFFSET
MAX_AMOUNT = 10**38
UNITS_PER_SECOND = {"s": 1, "ms": 10**3, "us": 10**6, "ns": 10**9}

# Arrow gives a column with only nulls the type null.
TEXT_TYPES = ("string", "large_string", "string_view", "null")

# Calendar and ISO week dates accepted by datetime.fromisoformat().
ISO_DATE_PREFIX = re.compile(r"^[0-9]{4}(?:-?W[0-9]{2}(?:-?[0-9])?|-?[0-9]{2}-?[0-9]{2}).", re.S)


class Row(NamedTuple):
    id: str | int
    instant: datetime
    zone: str | None
    amount: int | None


class NaiveTimestamp(ValueError):
    pass


class BadRow(Exception):
    """Carries (reason, explanation); the explanation follows the row's label."""


def parse_timestamp(text, line):
    """Parse an ISO 8601 timestamp with a UTC offset and return it in UTC."""
    try:
        instant = datetime.fromisoformat(text)
    except ValueError:
        if re.search(r"[T ]\d{2}:\d{2}:60(?![0-9])", text):
            raise ValueError(
                f"CSV line {line} has a leap second (:60), which Python datetimes "
                "cannot represent. Use :59 or the following second."
            ) from None
        raise ValueError(f"CSV line {line} requires an ISO 8601 timestamp") from None
    if instant.utcoffset() is None:
        raise NaiveTimestamp(
            f"CSV line {line} requires a timestamp with a UTC offset, such as Z or -07:00"
        )
    # fromisoformat can truncate fractions, treat fractional hours as seconds,
    # and carry invalid offset minutes into the preceding hour.
    clock = ISO_DATE_PREFIX.sub("", text, count=1).removesuffix("Z")
    wall_time, *offset_parts = re.split(r"([+-])", clock, maxsplit=1)

    def clock_fields(part):
        digits, _, fraction = part.replace(":", "").replace(",", ".").partition(".")
        if fraction and len(digits) != 6:
            raise ValueError(f"CSV line {line} requires fractions to follow whole seconds")
        if fraction[6:].strip("0"):
            raise ValueError(f"CSV line {line} exceeds microsecond precision")
        return digits.ljust(6, "0"), fraction

    clock_fields(wall_time)
    offset = instant.utcoffset()
    if offset_parts:
        sign, offset_text = offset_parts
        digits, fraction = clock_fields(offset_text)
        if int(digits[2:4]) >= 60 or int(digits[4:6]) >= 60:
            raise ValueError(f"CSV line {line} has an invalid UTC offset")
        # Some supported Python versions discard fractional offsets below 1s.
        if digits == "000000" and fraction:
            offset = timedelta(microseconds=int(fraction[:6].ljust(6, "0")))
            if sign == "-":
                offset = -offset
    try:
        return instant.replace(tzinfo=UTC) - offset
    except OverflowError:
        raise ValueError(f"CSV line {line} has a timestamp outside the supported range") from None


def pyarrow_module():
    try:
        import pyarrow
        import pyarrow.parquet
    except ImportError:
        raise ValueError("Table input needs pyarrow: pip install 'tzskew[parquet]'") from None
    return pyarrow


def is_parquet(path):
    path = Path(path)
    return path.is_dir() or path.suffix.lower() == ".parquet"


def is_instance(data, module, name):
    """Check a type from an optional package; its instances exist only once it is imported."""
    kind = getattr(sys.modules.get(module), name, None)
    return kind is not None and isinstance(data, kind)


def check_columns(names, columns, source):
    for column in columns:
        count = list(names).count(column)
        if count != 1:
            problem = "no column" if count == 0 else "more than one column"
            raise ValueError(f"{source} has {problem} named {column!r}")


@contextmanager
def arrow_errors(pa, source):
    try:
        yield
    except (pa.ArrowException, OverflowError, OSError) as exc:
        # Arrow reports corrupt pages as OSError without an errno. Real file errors have one.
        if isinstance(exc, OSError) and exc.errno is not None:
            raise
        raise ValueError(f"Cannot read {source}: {' '.join(str(exc).split())}") from None


def read_csv(path, columns):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, None)
        if header is None:
            raise ValueError("CSV is empty")
        check_columns(header, columns, "CSV header")
        values = {column: [] for column in columns}
        fields = [(header.index(column), values[column]) for column in columns]
        lines = []
        for row in reader:
            if len(row) != len(header):
                raise ValueError(f"CSV line {reader.line_num} requires {len(header)} fields")
            lines.append(reader.line_num)
            for index, target in fields:
                target.append(row[index])
    return lines, values


def check_file_types(pa, dataset, columns, amount_col, naive_as_utc):
    """Validate selected fields before Arrow coerces them to the first file's schema.

    pyarrow casts every file to the first one's schema, which would silently
    read naive timestamps as UTC, or the ID "01" as 1.
    """
    def kind(value_type):
        if pa.types.is_dictionary(value_type):
            value_type = value_type.value_type
        if pa.types.is_timestamp(value_type):
            if naive_as_utc:
                return "timestamps"
            return "timestamps without a timezone" if value_type.tz is None else "timestamps with a timezone"
        return "strings" if str(value_type) in TEXT_TYPES else (
            # pandas writes integer columns with gaps as doubles.
            "integers" if pa.types.is_integer(value_type) or pa.types.is_float64(value_type) else str(value_type))

    kinds = {column: set() for column in columns}
    for fragment in dataset.fragments:
        schema = fragment.physical_schema
        for column in columns:
            indices = schema.get_all_field_indices(column)
            if len(indices) > 1:
                raise ValueError(f"Parquet input has more than one column named {column!r}")
            if not indices:  # A Hive partition key need not exist in the file.
                continue
            physical = schema.field(indices[0]).type
            if column == amount_col:
                check_amount_type(pa, column, physical)
            if pa.types.is_null(physical):
                continue
            kinds[column].add(kind(physical))
            # A double cast to an integer loses the evidence that it may already
            # have been rounded. Check that boundary before the cast, in mixed
            # integer/double datasets only. Arrow rejects fractional casts.
            if pa.types.is_float64(physical) and pa.types.is_integer(dataset.schema.field(column).type):
                import pyarrow.compute as pc
                values = fragment.to_table(columns=[column]).column(column)
                maximum = pc.max(pc.abs(values)).as_py()
                if maximum is not None and maximum >= 2**53:
                    raise ValueError(f"Column {column!r} contains a float at or beyond 2**53")
    for column, found in kinds.items():
        if len(found) > 1:
            raise ValueError(f"Parquet files disagree on column {column!r}: {' and '.join(sorted(found))}")


def check_amount_type(pa, name, kind):
    """Refuse decimals with a fractional scale, where 5.00 dollars would pass as 5 cents."""
    if pa.types.is_dictionary(kind):
        kind = kind.value_type
    if pa.types.is_decimal(kind) and kind.scale > 0:
        raise ValueError(
            f"Column {name!r} is decimal({kind.precision},{kind.scale}); tzskew needs integer minor units "
            f"such as cents. Multiply by 10**{kind.scale} and cast to an integer type."
        )


def read_parquet(path, columns, *, id_col, amount_col, naive_as_utc):
    pa = pyarrow_module()
    # Fail here on a missing path, which pyarrow would go on to try as a URI.
    path.stat()
    with arrow_errors(pa, "Parquet input"):
        dataset = pa.parquet.ParquetDataset(path)
        if not dataset.fragments:
            raise ValueError(f"No Parquet files in {path}")
        check_columns(dataset.schema.names, columns, "Parquet input")
        check_file_types(pa, dataset, columns, amount_col, naive_as_utc)
        partitioning = "hive"
        if not any(id_col in part.physical_schema.names for part in dataset.fragments):
            # Hive inference turns id=0001 and id=1 into the same integer.
            # Decode the original directory labels as text, including escaped zones.
            import pyarrow.dataset as ds
            fields = [(name, pa.string()) for name in dataset.partitioning.schema.names]
            partitioning = ds.partitioning(pa.schema(fields), flavor="hive")
        # INT96 defaults to nanoseconds, where dates outside 1677-2262 wrap to wrong ones.
        return pa.parquet.read_table(path, columns=columns, partitioning=partitioning,
                                     coerce_int96_timestamp_unit="us")


def arrow_from_pandas(frame, columns, ts_col, naive_as_utc):
    pa = pyarrow_module()
    check_columns(frame.columns, columns, "DataFrame")
    frame = frame[columns]
    if frame[ts_col].dtype == object and not naive_as_utc:
        # Arrow would silently take the naive ones as UTC. NaT is the value unequal to itself.
        naive = {value.tzinfo is None for value in frame[ts_col]
                 if isinstance(value, datetime) and value == value}
        if len(naive) == 2:
            raise ValueError(f"Column {ts_col!r} mixes timestamps with and without a timezone")
    with arrow_errors(pa, "DataFrame"):
        return pa.Table.from_pandas(frame, preserve_index=False)


def whole_ids(values, name):
    """Undo pandas turning an integer ID column with a gap into floats."""
    if any(value is not None and value == value and not (abs(value) < 2**53 and value.is_integer())
           for value in values):
        raise ValueError(f"ID column {name!r} must hold strings or integers, not floats with fractions or above 2**53")
    return [int(value) if value is not None and value == value else None for value in values]


def arrow_values(table, columns, *, id_col, ts_col, zone_col, amount_col):
    """Return ({column: list}, timestamp type or None when timestamps are text)."""
    pa = pyarrow_module()
    values, ts_type = {}, None
    with arrow_errors(pa, "table"):
        for name in columns:
            column = table.column(name)
            # Partition keys and pandas categories arrive dictionary-encoded.
            if pa.types.is_dictionary(column.type):
                column = column.cast(column.type.value_type)
            kind = column.type
            text = str(kind) in TEXT_TYPES
            if name == amount_col:
                check_amount_type(pa, name, kind)
            if name == id_col and pa.types.is_float64(kind):
                values[name] = whole_ids(column.to_pylist(), name)
                continue
            if name == id_col and not (text or pa.types.is_integer(kind)):
                raise ValueError(f"ID column {name!r} must hold strings or integers, not {kind}")
            if name == zone_col and not text:
                raise ValueError(f"Zone column {name!r} must hold strings, not {kind}")
            if name == ts_col and not text:
                if not pa.types.is_timestamp(kind):
                    raise ValueError(f"Timestamp column {name!r} must hold timestamps or strings, not {kind}")
                ts_type = kind
                # Nanoseconds do not fit a datetime, so to_pylist() on them can fail.
                column = column.cast(pa.int64())
            elif pa.types.is_temporal(kind):
                # An amount column of dates: every value is invalid, so none needs converting.
                column = pa.nulls(len(column))
            values[name] = column.to_pylist()
    return values, ts_type


def is_blank(value):
    return value is None or isinstance(value, str) and not value.strip()


def to_instant(value, line, ts_type, naive_as_utc):
    if is_blank(value):
        raise BadRow("null_timestamp", "has no timestamp")
    if ts_type is None:
        try:
            try:
                return parse_timestamp(value, line)
            except NaiveTimestamp:
                if not naive_as_utc:
                    raise
                try:
                    date.fromisoformat(value)
                except ValueError:
                    return parse_timestamp(value + "Z", line)
                return parse_timestamp(value + "T00:00Z", line)
        except ValueError as exc:
            reason = "naive_timestamp" if isinstance(exc, NaiveTimestamp) else "invalid_timestamp"
            raise BadRow(reason, str(exc).removeprefix(f"CSV line {line} ")) from None
    if ts_type.tz is None and not naive_as_utc:
        raise BadRow("naive_timestamp", "requires a timestamp with a timezone (use --naive-as-utc if they are UTC, as Spark INT96 files are)")
    try:
        # Floor: truncating toward zero would move instants before 1970 into the next second.
        return EPOCH + timedelta(microseconds=value * 10**6 // UNITS_PER_SECOND[ts_type.unit])
    except OverflowError:
        raise BadRow("invalid_timestamp", "has a timestamp outside the supported range") from None


def to_amount(value):
    amount = whole_amount(value)
    # A longer number is bad data, and Python cannot print sums of very long ones.
    if amount is None or abs(amount) >= MAX_AMOUNT:
        raise BadRow("invalid_amount", "requires an integer amount")
    return amount


def whole_amount(value):
    if isinstance(value, str) and re.fullmatch(r"[+-]?[0-9]+", value):
        try:
            return int(value)
        except ValueError:  # Python limits how many digits it converts.
            pass
    elif type(value) is int:
        return value
    # pandas turns an integer column with a gap into floats.
    elif (isinstance(value, Decimal) and value.is_finite() and value.as_tuple().exponent >= 0
          or isinstance(value, float) and abs(value) < 2**53) and int(value) == value:
        return int(value)
    return None


def read_rows(data, *, id_col="id", ts_col="timestamp", zone_col=None, amount_col=None,
              naive_as_utc=False, bad_rows="fail", zone_exists=None):
    """Return (rows, rejected) from a CSV or Parquet path, a pyarrow Table or a pandas DataFrame."""
    if bad_rows not in BAD_ROWS:
        raise ValueError(f"bad_rows must be one of {', '.join(BAD_ROWS)}, not {bad_rows!r}")
    if amount_col is not None and amount_col == ts_col:
        raise ValueError("Timestamp and amount must use different columns")
    if amount_col is not None and amount_col == id_col:
        raise ValueError("ID and amount must use different columns")
    columns = list(dict.fromkeys(
        column for column in (id_col, ts_col, zone_col, amount_col) if column is not None
    ))
    label, position, table, ts_type = "Row", "row_index", None, None
    if isinstance(data, (str, Path)):
        path = Path(data)
        if is_parquet(path):
            table = read_parquet(path, columns, id_col=id_col, amount_col=amount_col,
                                 naive_as_utc=naive_as_utc)
        elif path.suffix.lower() == ".csv":
            label, position = "CSV line", "row"
            numbers, values = read_csv(path, columns)
        else:
            raise ValueError(
                f"Input must be a .csv file, a .parquet file or a directory of Parquet files: {str(data)!r}"
            )
    elif is_instance(data, "pyarrow", "Table"):
        table = data
        check_columns(table.column_names, columns, "Table")
    elif is_instance(data, "pandas", "DataFrame"):
        table = arrow_from_pandas(data, columns, ts_col, naive_as_utc)
    else:
        raise TypeError(
            "Input must be a CSV or Parquet path, a pyarrow Table or a pandas DataFrame, "
            f"not {type(data).__module__}.{type(data).__name__}"
        )
    if table is not None:
        numbers = range(table.num_rows)
        values, ts_type = arrow_values(table, columns, id_col=id_col, ts_col=ts_col, zone_col=zone_col,
                                       amount_col=amount_col)
    if not numbers:
        raise ValueError("Input must contain at least one row")

    copies = Counter(values[id_col])
    known_zone = cache(zone_exists or (lambda name: True))

    def convert(number, key, timestamp, zone, amount):
        if is_blank(key):
            raise BadRow("missing_id", "requires an ID")
        if copies[key] > 1:
            raise BadRow("duplicate_id", f"has a duplicate ID {key!r}")
        instant = to_instant(timestamp, number, ts_type, naive_as_utc)
        if not FIRST_INSTANT <= instant <= LAST_INSTANT:
            raise BadRow("invalid_timestamp", "has a timestamp outside the supported range")
        if zone_col is not None:
            if is_blank(zone):
                raise BadRow("null_zone", "has no timezone")
            if not known_zone(zone):
                raise BadRow("unknown_zone", f"has an unknown timezone {zone!r}")
        return Row(key, instant, zone, None if amount_col is None else to_amount(amount))

    absent = [None] * len(numbers)
    fields = [absent if column is None else values[column]
              for column in (id_col, ts_col, zone_col, amount_col)]
    rows, rejected, reasons = [], [], Counter()
    for number, key, *rest in zip(numbers, *fields, strict=True):
        try:
            rows.append(convert(number, key, *rest))
        except BadRow as exc:
            reason, explanation = exc.args
            if bad_rows == "fail":
                if reason == "duplicate_id":
                    # This is the first copy, so point at the next one too.
                    first = values[id_col].index(key)
                    repeat = numbers[values[id_col].index(key, first + 1)]
                    explanation += f", repeated on {label} {repeat}"
                raise ValueError(f"{label} {number} {explanation}") from None
            reasons[reason] += 1
            if len(rejected) < MAX_REJECTED_ROWS:
                rejected.append({position: number, "id": key, "reason": reason})
    if not rows:
        counts = ", ".join(f"{count} {reason}" for reason, count in reasons.items())
        hint = " (use --naive-as-utc if they are UTC, as Spark INT96 files are)" if "naive_timestamp" in reasons else ""
        raise ValueError(f"Input has no valid rows ({counts}){hint}")
    return rows, {"count": reasons.total(), "by_reason": dict(reasons), "rows": rejected}


def add_input_arguments(parser):
    parser.add_argument("--id-col", default="id", metavar="NAME", help="ID column (default: id)")
    parser.add_argument(
        "--ts-col", default="timestamp", metavar="NAME", help="Timestamp column (default: timestamp)"
    )
    parser.add_argument("--amount-col", metavar="NAME", help="Amount column, in integer minor units")
    parser.add_argument(
        "--naive-as-utc", action="store_true",
        help="Read timestamps without a timezone as UTC, as in Spark INT96 Parquet",
    )
    parser.add_argument(
        "--bad-rows", choices=BAD_ROWS, default="fail",
        help="Stop at the first bad row, or skip and list bad rows; only report makes them exit 1 (default: fail)",
    )
