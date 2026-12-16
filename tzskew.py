"""Compare the local reporting dates assigned by Python and PostgreSQL."""

import argparse
import csv
import hashlib
import json
import os
import re
import sys
import zoneinfo
from collections import Counter
from collections.abc import Iterable
from contextlib import closing, contextmanager, nullcontext
from datetime import UTC, date, datetime, timedelta
from importlib import metadata
from itertools import islice
from pathlib import Path
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import psycopg
import psycopg.conninfo
from tzskew_dates import compare_dates, compare_spark_dates
from tzskew_rules import (
    MAX_PROBE_INSTANTS, combine_reports, diff_report, diff_rules, format_offset, iter_probe_instants,
    inventory_names, last_sample_year, open_source, probe_count, recurrence_grid, summarize_spans, system_tz_version,
)
from tzskew_table import Row, add_input_arguments, is_parquet, parse_timestamp, read_rows
from tzskew_upgrade import check_output_directory, upgrade_check, write_csv_report


BATCH_SIZE = 1000

# Keep the order of the CSV intact and bind all user inputs as values.
# to_char gives YYYY-MM-DD whatever the server's DateStyle.
REPORTING_DATES = """
    SELECT to_char(instant AT TIME ZONE %s, 'YYYY-MM-DD')
    FROM unnest(%s::timestamptz[]) WITH ORDINALITY AS events(instant, position)
    ORDER BY position
"""

# UTC offsets in seconds, so a rule change shows up even when no date moves.
UTC_OFFSETS = """
    SELECT extract(
        epoch FROM (instant AT TIME ZONE %s) - (instant AT TIME ZONE INTERVAL '00:00')
    )::integer
    FROM unnest(%s::timestamptz[]) WITH ORDINALITY AS events(instant, position)
    ORDER BY position
"""


def csv_records(path, headers):
    ids = set()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = next(reader, None)
        if header not in headers:
            choices = " or ".join(",".join(fields) for fields in headers)
            raise ValueError(f"CSV header must be {choices}")
        for row in reader:
            line = reader.line_num
            if len(row) != len(header) or not row[0].strip():
                raise ValueError(f"CSV line {line} requires {len(header)} fields and an ID")
            if row[0] in ids:
                raise ValueError(f"Duplicate ID on CSV line {line}")
            ids.add(row[0])
            yield line, row
    if not ids:
        raise ValueError("CSV must contain at least one row")


def read_events(path, *, include_amounts=False):
    headers = [["id", "timestamp"]]
    if include_amounts:
        headers.append(["id", "timestamp", "amount_minor"])
    events = {}
    with closing(csv_records(path, headers)) as records:
        for line, (transaction_id, timestamp, *amount) in records:
            instant = parse_timestamp(timestamp, line)
            if amount and not re.fullmatch(r"[+-]?[0-9]+", amount[0]):
                raise ValueError(f"CSV line {line} requires an integer amount_minor")
            events[transaction_id] = (instant, int(amount[0]) if amount else None)
    return events


def read_transactions(path):
    with closing(csv_records(path, [["id", "timestamp"]])) as records:
        return [(key, parse_timestamp(timestamp, line)) for line, (key, timestamp) in records]


def python_environment(key):
    """Describe where ZoneInfo finds ``key``, following its own lookup order."""
    info = {"engine": "python", "library": "zoneinfo", "python_version": sys.version.split()[0]}
    for directory in zoneinfo.TZPATH:
        if os.path.isfile(os.path.join(directory, key)):
            return {**info, "tz_source": directory, "iana_version": system_tz_version(directory)}
    try:
        import tzdata
        version = tzdata.IANA_VERSION
    except (ImportError, AttributeError):
        version = None
    return {**info, "tz_source": "tzdata package", "iana_version": version}


PYTHON_LIBRARIES = ("zoneinfo", "pytz")


def pytz_module():
    try:
        import pytz
    except ImportError:
        raise ValueError("The pytz engine needs pytz: pip install 'tzskew[pytz]'") from None
    return pytz


def python_zone(key, library="zoneinfo"):
    """Return the tzinfo for ``key`` from ``library`` and describe its data."""
    if library != "pytz":
        try:
            zone = ZoneInfo(key)
        except ZoneInfoNotFoundError:
            # Carry the bare key so the error message can name it.
            raise ZoneInfoNotFoundError(key) from None
        return zone, python_environment(key)
    pytz = pytz_module()
    try:
        zone = pytz.timezone(key)
    except pytz.UnknownTimeZoneError:
        raise ZoneInfoNotFoundError(key) from None
    directory = os.environ.get("PYTZ_TZDATADIR")
    return zone, {
        "engine": "python", "library": "pytz", "python_version": sys.version.split()[0],
        "tz_source": "pytz package" if directory is None else os.path.abspath(directory),
        "iana_version": pytz.OLSON_VERSION if directory is None else system_tz_version(directory),
    }


def local_date(instant, zone):
    # astimezone() calls zone.fromutc(), which pytz implements correctly.
    return instant.astimezone(zone).date().isoformat()


class PostgresZoneNotRecognized(ValueError):
    def __init__(self, zone, info):
        super().__init__(f"PostgreSQL does not recognize time zone {zone!r}")
        self.info = info


def postgres_connection(dsn):
    return psycopg.connect(dsn, autocommit=True, connect_timeout=5, prepare_threshold=None)


@contextmanager
def postgres_transaction(connection):
    """Apply settings to this transaction, including after a PgBouncer backend change."""
    with connection.transaction():
        connection.execute("SET TRANSACTION READ ONLY")
        connection.execute("SET LOCAL statement_timeout = '15s'")
        connection.execute("SET LOCAL client_encoding = 'UTF8'")
        (version,) = connection.execute("SHOW server_version").fetchone()
        yield {"engine": "postgres", "server_version": version}


@contextmanager
def postgres_samples(query, instants, zone, dsn):
    """Yield ordered (instant, value) pairs while the transaction is open."""
    def samples(connection):
        remaining = iter(instants)
        while batch := list(islice(remaining, BATCH_SIZE)):
            rows = connection.execute(query, (zone, batch))
            for instant, (value,) in zip(batch, rows, strict=True):
                yield instant, value

    # CLI loops lend us their connection. Single-zone API and baseline callers
    # pass a DSN and own a connection for just this transaction.
    session = postgres_connection(dsn) if isinstance(dsn, str) else nullcontext(dsn)
    with session as connection, postgres_transaction(connection) as info:
        # Keep 22023 handling confined to the dedicated zone validation query.
        try:
            connection.execute("SELECT now() AT TIME ZONE %s", (zone,))
        except psycopg.errors.InvalidParameterValue:
            raise PostgresZoneNotRecognized(zone, info) from None
        if "/" not in zone:
            row = connection.execute(
                "SELECT abbrev FROM pg_catalog.pg_timezone_abbrevs WHERE abbrev = %s",
                (zone.upper(),),
            ).fetchone()
            if row:
                info["timezone_abbreviation"] = row[0]
        yield samples(connection), info


def postgres_values(query, instants, zone, dsn):
    with postgres_samples(query, instants, zone, dsn) as (samples, info):
        return [value for _, value in samples], info


def postgres_reporting_dates(transactions, zone, dsn):
    return postgres_values(
        REPORTING_DATES, (instant for _, instant in transactions), zone, dsn
    )


def compare(transactions, key, dsn, library="zoneinfo"):
    zone, python_info = python_zone(key, library)
    try:
        return _compare_recognized(transactions, key, dsn, zone, python_info)
    except PostgresZoneNotRecognized as exc:
        return {
            **unrecognized_report(key, python_info, exc.info),
            "moved_transactions": [], "changed_daily_counts": [],
        }


def unrecognized_report(key, python_info, postgres_info):
    return {"zone": key, "environment": {"python": python_info, "postgres": postgres_info},
            "postgres_recognizes_zone": False, "checked": 0}


def _compare_recognized(transactions, key, dsn, zone, python_info):
    python_counts = Counter()
    postgres_counts = Counter()
    moved = []
    instants = (instant for _, instant in transactions)
    with postgres_samples(REPORTING_DATES, instants, key, dsn) as (samples, postgres_info):
        for (transaction_id, _), (instant, postgres_day) in zip(transactions, samples, strict=True):
            python_day = local_date(instant, zone)
            python_counts[python_day] += 1
            postgres_counts[postgres_day] += 1
            if python_day != postgres_day:
                moved.append({
                    "id": transaction_id,
                    "timestamp_utc": instant.isoformat(),
                    "python_date": python_day,
                    "postgres_date": postgres_day,
                })

    changed_days = []
    for day in sorted(python_counts.keys() | postgres_counts.keys()):
        delta = postgres_counts[day] - python_counts[day]
        if delta:
            changed_days.append({
                "date": day,
                "python_count": python_counts[day],
                "postgres_count": postgres_counts[day],
                "delta": delta,
            })
    return {
        "zone": key,
        "environment": {"python": python_info, "postgres": postgres_info},
        "postgres_recognizes_zone": True,
        "checked": len(transactions),
        "moved_transactions": moved,
        "changed_daily_counts": changed_days,
    }


def check_events(events: Iterable[tuple[str, datetime]], *, zone: str,
                 dsn: str | None = None, library: str = "zoneinfo") -> dict:
    """Compare unique (ID, aware datetime) pairs with PostgreSQL, returning the check report.

    Validates the full input before opening the read-only transaction. With no
    explicit dsn, reads TZSKEW_DSN. Input and connection errors raise exceptions.
    """
    if library not in PYTHON_LIBRARIES:
        raise ValueError(f"Unknown Python timezone library: {library!r}")
    ids = set()
    transactions = []
    for key, instant in events:
        if not isinstance(key, str) or not key.strip() or key in ids:
            raise ValueError("Event IDs must be unique nonblank strings")
        if not isinstance(instant, datetime) or instant.utcoffset() is None:
            raise ValueError("Event timestamps must be timezone-aware datetimes")
        ids.add(key)
        transactions.append((key, instant.astimezone(UTC)))
    if not transactions:
        raise ValueError("Provide at least one event")
    connection_string = database_dsn() if dsn is None else dsn
    try:
        return compare(transactions, zone, connection_string, library)
    except psycopg.Error as exc:
        raise RuntimeError(postgres_error_message(exc, connection_string)) from None


def zone_lookup(library):
    """Return a test for whether the selected Python library knows a zone name."""
    if library == "pytz":
        pytz_module()  # Report a missing package once, not as an unknown zone per row.

    def exists(name):
        # Windows opens these as if they were spelled correctly. PostgreSQL would not.
        if name.endswith((" ", ".")) or "\\" in name or ":" in name:
            return False
        try:
            python_zone(name, library)
        except (ZoneInfoNotFoundError, ValueError, OSError):
            return False
        return True
    return exists


def check_rows(rows, rejected, zones, bad_rows, dsn, library):
    """Compare rows in the requested zones, or each row in its own zone if zones is None."""
    per_row = zones is None
    if per_row:
        groups = {}
        for row in rows:
            groups.setdefault(row.zone, []).append((row.id, row.instant))
        groups = dict(sorted(groups.items()))
    else:
        groups = dict.fromkeys(zones, [(row.id, row.instant) for row in rows])
    with postgres_connection(dsn) as connection:
        reports = [compare(group, key, connection, library) for key, group in groups.items()]
    if per_row:
        for report in reports:
            report["rows"] = len(groups[report["zone"]])
    report, status = combine_reports(reports, inventory=per_row)
    if per_row or bad_rows != "fail":
        report["rejected"] = rejected
        if "summary" in report:
            report["summary"]["rejected"] = rejected["count"]
        if bad_rows == "report" and rejected["count"]:
            status = 1
    return report, status


def check_table(data, *, zone: str | None = None, zone_col: str | None = None, id_col: str = "id",
                ts_col: str = "timestamp", amount_col: str | None = None, naive_as_utc: bool = False,
                bad_rows: str = "report", dsn: str | None = None, library: str = "zoneinfo") -> dict:
    """Compare a CSV or Parquet path, pyarrow.Table or pandas DataFrame with PostgreSQL.

    Pass one zone for every row, or zone_col to read a zone per row. Returns the
    report 'tzskew check' prints. With no explicit dsn, reads TZSKEW_DSN.
    """
    if (zone is None) == (zone_col is None):
        raise ValueError("Pass exactly one of zone and zone_col")
    if library not in PYTHON_LIBRARIES:
        raise ValueError(f"Unknown Python timezone library: {library!r}")
    if zone is not None:
        python_zone(zone, library)
    rows, rejected = read_rows(
        data, id_col=id_col, ts_col=ts_col, zone_col=zone_col, amount_col=amount_col,
        naive_as_utc=naive_as_utc, bad_rows=bad_rows, zone_exists=zone_lookup(library),
    )
    connection_string = database_dsn() if dsn is None else dsn
    zones = None if zone is None else [zone]
    try:
        return check_rows(rows, rejected, zones, bad_rows, connection_string, library)[0]
    except psycopg.Error as exc:
        raise RuntimeError(postgres_error_message(exc, connection_string)) from None


def probe_instants(start, end, step):
    count = probe_count(start, end, step, MAX_PROBE_INSTANTS)
    return list(iter_probe_instants(start, step, count))


def disagreement_spans(instants, python_offsets, postgres_offsets, step):
    return summarize_spans(zip(instants, python_offsets, postgres_offsets, strict=True), step)


def requested_zones(options):
    """Return the --zone values in order without repeats, after checking each."""
    zones = list(dict.fromkeys(options.zone))
    # Report an unknown zone before a missing connection string or a query.
    for key in zones:
        python_zone(key, options.python_engine)
    return zones


def check_command(options):
    # Check every input before asking for a connection.
    if "all" in (options.zone or ()):
        raise ValueError("--zone all is only supported by probe")
    zones = requested_zones(options) if options.zone else None
    defaults = (options.id_col, options.ts_col, options.bad_rows) == (None, None, None)
    bad_rows = options.bad_rows or "fail"
    if (defaults and zones and options.amount_col is None and not options.naive_as_utc
            and not is_parquet(options.csv)):
        # The strict id,timestamp fixture reader, whatever the file is called.
        rows = [Row(key, instant, None, None) for key, instant in read_transactions(options.csv)]
        rejected = None
    else:
        rows, rejected = read_rows(
            options.csv, id_col="id" if options.id_col is None else options.id_col,
            ts_col="timestamp" if options.ts_col is None else options.ts_col, zone_col=options.zone_col,
            amount_col=options.amount_col, naive_as_utc=options.naive_as_utc,
            bad_rows=bad_rows, zone_exists=zone_lookup(options.python_engine),
        )
    return check_rows(rows, rejected, zones, bad_rows, database_dsn(), options.python_engine)


def sampling_grid(options, inventory):
    """Return (start, end, step, report entry, label) for the probe and diff-rules options."""
    start = options.start or datetime.now(UTC).date()
    end = options.end or start + timedelta(days=731)
    if options.step_seconds is None:
        minutes = options.step_minutes
        if minutes is None:
            minutes = 60 if inventory else 15
        if not 1 <= minutes <= 1440:
            raise ValueError("--step-minutes must be between 1 and 1440")
        return start, end, timedelta(minutes=minutes), {"step_minutes": minutes}, f"{minutes} min"
    seconds = options.step_seconds
    if not 1 <= seconds <= 86400:
        raise ValueError("--step-seconds must be between 1 and 86400")
    return start, end, timedelta(seconds=seconds), {"step_seconds": seconds}, f"{seconds} sec"


def diff_rules_command(options):
    inventory = "all" in options.zone
    if inventory and options.zone != ["all"]:
        raise ValueError("--zone all must be used on its own")
    start, end, step, spacing, step_label = sampling_grid(options, inventory)
    count = probe_count(start, end, step, options.max_samples)
    old, new = open_source(options.old), open_source(options.new)
    if inventory:
        zones = len(inventory_names(old, new))
        differing = sum(old.data[name] != new.data[name] for name in old.names() & new.names())
        later = sum(recurrence_grid(last_sample_year(start, step, count), step, options.max_samples)[1].values())
        print(
            f"tzskew: comparing {zones} zones at {step_label}; {differing} with different data, each sampled "
            f"{count} times in the range and {later} times in the three later years "
            f"(~{differing * (count + later)} samples)",
            file=sys.stderr,
        )
    return diff_report(options.zone, old=old, new=new, start=start, end=end, step=step,
                       max_samples=options.max_samples, spacing=spacing)


def upgrade_check_command(options):
    if (options.format == "csv") != (options.out is not None):
        raise ValueError("--format csv and --out DIR must be used together")
    if options.zone and len(options.zone) > 1:
        raise ValueError("upgrade-check takes one --zone; use --zone-col for a zone per row")
    if options.out is not None:
        check_output_directory(options.out)
    report = upgrade_check(
        options.csv, old=options.old, new=options.new, zone=options.zone and options.zone[0],
        zone_col=options.zone_col, id_col=options.id_col, ts_col=options.ts_col,
        amount_col=options.amount_col, naive_as_utc=options.naive_as_utc, bad_rows=options.bad_rows,
    )
    rejected = options.bad_rows == "report" and report["rejected"]["count"]
    status = int(bool(report["moved_rows"] or rejected))
    if options.out is not None:
        report = write_csv_report(report, options.out, options.amount_col is not None)
    return report, status


def probe_command(options):
    # Check every input before asking for a connection.
    inventory = "all" in options.zone
    if inventory:
        if options.zone != ["all"]:
            raise ValueError("--zone all must be used on its own")
        python_names = (set(pytz_module().all_timezones) if options.python_engine == "pytz"
                        else zoneinfo.available_timezones())
    else:
        zones = requested_zones(options)
    start, end, step, spacing, step_label = sampling_grid(options, inventory)
    count = probe_count(start, end, step, options.max_samples)
    dsn = database_dsn()
    reports = []
    with postgres_connection(dsn) as connection:
        if inventory:
            with postgres_transaction(connection):
                rows = connection.execute("SELECT name FROM pg_catalog.pg_timezone_names")
                postgres_names = {name for (name,) in rows}
            zones = sorted((python_names | postgres_names) - {"localtime", "posixrules"})
            print(
                f"tzskew: probing {len(zones)} zones x {count} samples "
                f"(~{len(zones) * count} total) at {step_label}",
                file=sys.stderr,
            )
        for key in zones:
            if inventory and key not in python_names:
                reports.append({"zone": key, "python_recognizes_zone": False})
                continue
            instants = iter_probe_instants(start, step, count)
            report = probe_zone(key, options.python_engine, instants, step, connection)
            report.update(start=start.isoformat(), end=end.isoformat(), **spacing,
                          checked=count if report["postgres_recognizes_zone"] else 0,
                          disagreements=report.pop("disagreements"))
            reports.append(report)
    return combine_reports(reports, inventory=inventory)


def probe_zone(key, library, instants, step, dsn):
    zone, python_info = python_zone(key, library)
    try:
        with postgres_samples(UTC_OFFSETS, instants, key, dsn) as (samples, postgres_info):
            spans = summarize_spans((
                (instant, int(instant.astimezone(zone).utcoffset().total_seconds()), postgres)
                for instant, postgres in samples
            ), step)
    except PostgresZoneNotRecognized as exc:
        return {**unrecognized_report(key, python_info, exc.info), "disagreements": []}
    return {
        "zone": key,
        "environment": {"python": python_info, "postgres": postgres_info},
        "postgres_recognizes_zone": True,
        "disagreements": spans,
    }


def fixture_digest(events):
    canonical = [
        (key, instant.isoformat(), amount)
        for key, (instant, amount) in sorted(events.items())
    ]
    data = json.dumps(canonical, ensure_ascii=True, separators=(",", ":"))
    return hashlib.sha256(data.encode("ascii")).hexdigest()


def iso_date(value):
    if not isinstance(value, str) or date.fromisoformat(value).isoformat() != value:
        raise ValueError("Reporting dates must use YYYY-MM-DD")
    return value


def check_date_ids(dates, events):
    if dates.keys() != events.keys():
        missing = len(events.keys() - dates.keys())
        extra = len(dates.keys() - events.keys())
        raise ValueError(f"Reporting-date IDs differ from the fixture ({missing} missing, {extra} extra)")


def reporting_dates(args, events, zone):
    """Return (source, environment, dates) for the selected source."""
    if args.dates:
        with closing(csv_records(args.dates, [["id", "reporting_date"]])) as records:
            dates = {key: iso_date(value) for _, (key, value) in records}
        check_date_ids(dates, events)
        return "csv", None, dates

    if args.engine == "postgres":
        transactions = [(key, instant) for key, (instant, _) in events.items()]
        values, info = postgres_reporting_dates(transactions, zone, database_dsn())
        return "postgres", info, dict(zip(events, values, strict=True))

    # --engine python means the standard library's zoneinfo.
    library = "pytz" if args.engine == "pytz" else "zoneinfo"
    timezone, environment = python_zone(zone, library)
    return args.engine, environment, {
        key: local_date(instant, timezone) for key, (instant, _) in events.items()
    }


def load_baseline(path):
    def unique_keys(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("Duplicate key in tzskew baseline")
        return result

    snapshot = json.loads(path.read_text(encoding="utf-8-sig"), object_pairs_hook=unique_keys)
    if not (
        isinstance(snapshot, dict)
        and type(snapshot.get("schema_version")) is int
        and snapshot["schema_version"] == 1
        and isinstance(snapshot.get("zone"), str)
        and snapshot.get("source") in ("csv", "python", "pytz", "postgres")
        and isinstance(snapshot.get("fixture_sha256"), str)
        and re.fullmatch(r"[0-9a-f]{64}", snapshot["fixture_sha256"])
        and isinstance(snapshot.get("dates"), dict)
        # Optional, so baselines from clockdrift 0.2.0 still load.
        and isinstance(snapshot.get("environment"), (dict, type(None)))
    ):
        raise ValueError("Invalid or unsupported tzskew baseline")
    for value in snapshot["dates"].values():
        iso_date(value)
    return snapshot


def compare_baseline(events, before, after, source, environment=None):
    old_counts = Counter(before["dates"].values())
    new_counts = Counter(after.values())
    old_amounts, new_amounts = Counter(), Counter()
    moved = []
    has_amounts = next(iter(events.values()))[1] is not None
    for key, (instant, amount) in sorted(events.items()):
        old_day, new_day = before["dates"][key], after[key]
        if has_amounts:
            old_amounts[old_day] += amount
            new_amounts[new_day] += amount
        if old_day != new_day:
            moved.append({
                "id": key,
                "timestamp_utc": instant.isoformat(),
                "before_date": old_day,
                "after_date": new_day,
                **({"amount_minor": amount} if has_amounts else {}),
            })

    changed_days = []
    for day in sorted(old_counts.keys() | new_counts.keys()):
        count_delta = new_counts[day] - old_counts[day]
        amount_delta = new_amounts[day] - old_amounts[day]
        if count_delta or amount_delta:
            summary = {
                "date": day, "before_count": old_counts[day],
                "after_count": new_counts[day], "count_delta": count_delta,
            }
            if has_amounts:
                summary.update(
                    before_amount_minor=old_amounts[day],
                    after_amount_minor=new_amounts[day],
                    amount_delta_minor=amount_delta,
                )
            changed_days.append(summary)

    return {
        "zone": before["zone"],
        "before_source": before["source"],
        "after_source": source,
        "before_environment": before.get("environment"),
        "after_environment": environment,
        "fixture_sha256": before["fixture_sha256"],
        "checked": len(events),
        "moved_transactions": moved,
        "changed_days": changed_days,
    }


def baseline_command(options):
    events = read_events(options.csv, include_amounts=True)
    digest = fixture_digest(events)
    if options.step == "capture":
        # Python engines validate the key with their own timezone data.
        if options.dates or options.engine == "postgres":
            python_zone(options.zone)
        source, environment, dates = reporting_dates(options, events, options.zone)
        return {
            "schema_version": 1, "zone": options.zone, "source": source,
            "environment": environment, "fixture_sha256": digest,
            "dates": dict(sorted(dates.items())),
        }, 0

    before = load_baseline(options.baseline)
    if before["fixture_sha256"] != digest:
        raise ValueError("Fixture differs from baseline. Reuse the same IDs, instants and amounts.")
    check_date_ids(before["dates"], events)
    source, environment, dates = reporting_dates(options, events, before["zone"])
    report = compare_baseline(events, before, dates, source, environment)
    return report, int(bool(report["moved_transactions"]))


def dsn_secrets(dsn):
    """Return the strings to hide from error messages, or None if unparseable."""
    try:
        params = psycopg.conninfo.conninfo_to_dict(dsn)
    except psycopg.Error:
        return None
    secrets = {dsn, str(params.get("password") or "")}
    try:
        secrets.add(urlsplit(dsn).password or "")
    except ValueError:
        pass
    return {secret for secret in secrets if secret}


def postgres_error_message(exc, dsn):
    kind = type(exc).__name__ + (f", SQLSTATE {exc.sqlstate}" if exc.sqlstate else "")
    detail = str(exc)
    secrets = dsn_secrets(dsn)
    # libpq can quote a malformed connection string, so only show the detail
    # when the password can be found and removed.
    if secrets is None or not detail:
        return f"PostgreSQL connection or query failed ({kind}). Check TZSKEW_DSN."
    for secret in sorted(secrets, key=len, reverse=True):
        detail = detail.replace(secret, "***")
    detail = " ".join(detail.split())
    return f"PostgreSQL connection or query failed ({kind}): {detail}"


def database_dsn():
    dsn = os.environ.get("TZSKEW_DSN")
    if not dsn:
        raise ValueError("Set TZSKEW_DSN to the PostgreSQL connection string")
    return dsn


COMMANDS = ("check", "probe", "baseline", "diff-rules", "upgrade-check")
TOP_LEVEL_OPTIONS = ("-h", "--help", "--version")


def tzskew_version():
    try:
        return metadata.version("tzskew")
    except metadata.PackageNotFoundError:
        # Running from a source checkout that was never installed.
        return "unknown (not installed)"


def add_data_arguments(parser, zone_help):
    parser.add_argument("csv", metavar="data", type=Path, help="CSV or Parquet file or directory")
    zones = parser.add_mutually_exclusive_group(required=True)
    zones.add_argument("--zone", action="append", help=zone_help)
    zones.add_argument("--zone-col", help="Column with each row's IANA reporting timezone")
    add_input_arguments(parser)


def add_grid_arguments(parser):
    parser.add_argument(
        "--start", type=date.fromisoformat, help="First UTC day (default: today)"
    )
    parser.add_argument(
        "--end", type=date.fromisoformat,
        help="UTC day after the last sample (default: start + 731 days)",
    )
    spacing = parser.add_mutually_exclusive_group()
    spacing.add_argument(
        "--step-minutes", type=int,
        metavar="1-1440", help="Grid spacing (default: 15, or 60 for --zone all)",
    )
    spacing.add_argument(
        "--step-seconds", type=int, metavar="1-86400",
        help="Grid spacing in seconds for a finer probe",
    )
    parser.add_argument(
        "--max-samples", type=int, default=MAX_PROBE_INSTANTS,
        help=f"Maximum samples per zone (default: {MAX_PROBE_INSTANTS})",
    )


def add_source_arguments(parser):
    sources = ("system (first directory in zoneinfo.TZPATH), tzdata or pytz (the installed package's data), "
               "a directory of compiled zone files, or a tzdata or pytz wheel")
    parser.add_argument("--old", required=True, metavar="SOURCE", help=f"Timezone data in use now: {sources}")
    parser.add_argument("--new", required=True, metavar="SOURCE", help="Candidate timezone data, given the same way")


def build_parser():
    parser = argparse.ArgumentParser(
        prog="tzskew",
        description=__doc__,
        epilog=(
            "Without a command, arguments go to 'check', so "
            "'tzskew --zone ZONE events.csv' still works. A CSV file named "
            f"{', '.join(COMMANDS[:-1])} or {COMMANDS[-1]} needs the explicit form, "
            "'tzskew check --zone ZONE probe'."
        ),
    )
    parser.add_argument("--version", action="version", version=f"tzskew {tzskew_version()}")
    commands = parser.add_subparsers(
        dest="command", required=True, metavar="{" + ",".join(COMMANDS) + "}"
    )

    check = commands.add_parser(
        "check", help="Compare Python and PostgreSQL dates for a file of transactions",
        description="Compare the reporting dates Python and PostgreSQL give a CSV or Parquet file of transactions.",
    )
    add_data_arguments(check, "IANA reporting timezone; repeat to check several zones")
    # An explicit table option opts out of the strict legacy CSV reader, even
    # when the caller spells out the default value.
    check.set_defaults(handler=check_command, id_col=None, ts_col=None, bad_rows=None)
    python_engine_help = "Python timezone library to compare (default: zoneinfo)"
    check.add_argument(
        "--python-engine", choices=PYTHON_LIBRARIES, default="zoneinfo", help=python_engine_help
    )

    probe = commands.add_parser(
        "probe", help="Compare Python and PostgreSQL offsets with no fixture",
        description=(
            "Compare Python and PostgreSQL UTC offsets on a time grid, "
            "with no fixture or production data."
        ),
    )
    probe.add_argument(
        "--zone", required=True, action="append",
        help="IANA reporting timezone; repeat for several zones, or use 'all' for the full inventory",
    )
    add_grid_arguments(probe)
    probe.add_argument(
        "--python-engine", choices=PYTHON_LIBRARIES, default="zoneinfo", help=python_engine_help
    )
    probe.set_defaults(handler=probe_command)

    baseline = commands.add_parser(
        "baseline", help="Capture or replay reporting dates across an upgrade",
        description="Capture or replay reporting dates across an upgrade.",
    )
    baseline.set_defaults(handler=baseline_command)
    steps = baseline.add_subparsers(dest="step", required=True, metavar="{capture,compare}")
    capture = steps.add_parser(
        "capture", help="Write baseline JSON to stdout",
        description="Write the fixture's reporting dates as baseline JSON to stdout.",
    )
    capture.add_argument("--zone", required=True, help="IANA reporting timezone")
    replay = steps.add_parser(
        "compare", help="Compare a candidate with baseline JSON",
        description="Compare the fixture's reporting dates now with a baseline.",
    )
    replay.add_argument("baseline", type=Path, help="JSON from baseline capture")
    for step in (capture, replay):
        step.add_argument("csv", type=Path, help="The same fixture for both runs")
        source = step.add_mutually_exclusive_group()
        source.add_argument(
            "--engine", choices=("python", "pytz", "postgres"), default="python",
            help="Where dates come from; python means zoneinfo (default: python)",
        )
        source.add_argument("--dates", type=Path, help="Pipeline CSV with id,reporting_date")

    rules = commands.add_parser(
        "diff-rules", help="Compare the offsets of two timezone database versions",
        description=(
            "Compare the UTC offsets two timezone database versions give, with no PostgreSQL. Both are read "
            "through zoneinfo, so a pytz source compares pytz's data and not its conversion code."
        ),
    )
    add_source_arguments(rules)
    rules.add_argument(
        "--zone", required=True, action="append",
        help="IANA timezone; repeat for several zones, or use 'all' for every zone in either source",
    )
    add_grid_arguments(rules)
    rules.set_defaults(handler=diff_rules_command)

    upgrade = commands.add_parser(
        "upgrade-check", help="Find rows whose date moves between two timezone database versions",
        description=(
            "Compare the reporting dates two timezone database versions give a CSV or Parquet file of "
            "transactions, with no PostgreSQL. Exits 1 if any row moves to another date."
        ),
    )
    add_data_arguments(upgrade, "IANA reporting timezone for every row")
    add_source_arguments(upgrade)
    upgrade.add_argument(
        "--format", choices=("json", "csv"), default="json",
        help="Print everything as JSON, or write the rows to CSV files in --out (default: json)",
    )
    upgrade.add_argument(
        "--out", type=Path, metavar="DIR",
        help="Directory for the CSV files, created if missing; existing results are never overwritten",
    )
    upgrade.set_defaults(handler=upgrade_check_command)
    return parser


def main(argv=None):
    args = list(sys.argv[1:] if argv is None else argv)
    # argparse accepted these abbreviations of --zone until --zone-col made them ambiguous.
    for index, arg in enumerate(args):
        if arg == "--":
            break
        args[index] = re.sub(r"^--z(on?)?(?==|$)", "--zone", arg)
    # Keep the 0.x form 'tzskew --zone ZONE events.csv' working.
    if args and args[0] not in (*COMMANDS, *TOP_LEVEL_OPTIONS):
        args.insert(0, "check")
    parser = build_parser()
    options = parser.parse_args(args)
    try:
        report, status = options.handler(options)
    except ZoneInfoNotFoundError as exc:
        parser.exit(
            2, f"tzskew: Unknown Python timezone {exc.args[0]!r}. "
            "Use an IANA key such as America/Vancouver.\n",
        )
    except psycopg.Error as exc:
        parser.exit(2, f"tzskew: {postgres_error_message(exc, os.environ.get('TZSKEW_DSN', ''))}\n")
    except (OSError, ValueError, OverflowError, csv.Error) as exc:
        message = re.sub(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]", lambda m: repr(m[0])[1:-1], str(exc))
        parser.exit(2, f"tzskew: {message}\n")

    json.dump(report, sys.stdout, indent=2)
    print()
    return status


if __name__ == "__main__":
    sys.exit(main())
