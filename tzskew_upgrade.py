"""Find the rows whose reporting date moves between two copies of the IANA timezone database."""

import csv
from collections import Counter
from datetime import timedelta
from pathlib import Path

from tzskew_rules import open_source, recurrence
from tzskew_table import read_rows


RECURRENCE_STEP = timedelta(minutes=15)
OUTPUT_FILES = ("moved_rows.csv", "daily_impact.csv", "rejected_rows.csv")
MOVED_FIELDS = ("id", "zone", "timestamp_utc", "old_date", "new_date")
IMPACT_FIELDS = ("zone", "date", "old_count", "new_count", "count_delta")
IMPACT_AMOUNT_FIELDS = ("old_amount_minor", "new_amount_minor", "amount_delta_minor")


def upgrade_check(data, *, old, new, zone: str | None = None, zone_col: str | None = None,
                  id_col: str = "id", ts_col: str = "timestamp", amount_col: str | None = None,
                  naive_as_utc: bool = False, bad_rows: str = "report") -> dict:
    """Compare the local dates two timezone sources give a CSV or Parquet path, pyarrow.Table or DataFrame.

    Pass one zone for every row, or zone_col to read a zone per row. Returns the
    report 'tzskew upgrade-check' prints as JSON. Never connects to PostgreSQL.
    """
    if (zone is None) == (zone_col is None):
        raise ValueError("Pass exactly one of zone and zone_col")
    if zone == "all":
        raise ValueError("--zone all is not supported by upgrade-check; use --zone-col for a zone per row")
    old, new = open_source(old), open_source(new)
    if zone is not None:
        for side, source in (("old", old), ("new", new)):
            if source.zone(zone) is None:
                raise ValueError(f"The {side} source {source.label} has no time zone {zone!r}")
    # Look names up without loading them, so a corrupt zone stays an error and not an unknown zone.
    known = old.data.keys() & new.data.keys()
    rows, rejected = read_rows(
        data, id_col=id_col, ts_col=ts_col, zone_col=zone_col, amount_col=amount_col,
        naive_as_utc=naive_as_utc, bad_rows=bad_rows, zone_exists=known.__contains__,
    )

    has_amounts = amount_col is not None
    old_counts, new_counts, old_amounts, new_amounts = Counter(), Counter(), Counter(), Counter()
    moved = []
    for row in rows:
        name = zone if zone_col is None else row.zone
        old_day, new_day = (row.instant.astimezone(source.zone(name)).date().isoformat()
                            for source in (old, new))
        old_counts[name, old_day] += 1
        new_counts[name, new_day] += 1
        if has_amounts:
            old_amounts[name, old_day] += row.amount
            new_amounts[name, new_day] += row.amount
        if old_day != new_day:
            moved.append({
                "id": row.id, "zone": name, "timestamp_utc": row.instant.isoformat(),
                "old_date": old_day, "new_date": new_day,
                **({"amount_minor": row.amount} if has_amounts else {}),
            })

    impact = []
    for key in sorted(old_counts.keys() | new_counts.keys()):
        count_delta = new_counts[key] - old_counts[key]
        amount_delta = new_amounts[key] - old_amounts[key]
        if count_delta or amount_delta:
            values = [*key, old_counts[key], new_counts[key], count_delta]
            if has_amounts:
                values += [old_amounts[key], new_amounts[key], amount_delta]
            impact.append(dict(zip(impact_fields(has_amounts), values, strict=True)))

    last_year = max(row.instant for row in rows).year
    return {
        "old": old.describe(), "new": new.describe(), "checked": len(rows),
        "moved_rows": moved, "daily_impact": impact,
        "recurrence": {
            name: recurrence(old.zone(name), new.zone(name), last_year, RECURRENCE_STEP)
            for name in sorted({row["zone"] for row in moved})
        },
        "rejected": rejected,
    }


def impact_fields(has_amounts):
    return IMPACT_FIELDS + (IMPACT_AMOUNT_FIELDS if has_amounts else ())


def check_output_directory(directory):
    """Refuse any earlier result, so a stale file cannot sit beside new ones."""
    for name in OUTPUT_FILES:
        path = Path(directory) / name
        if path.exists():
            raise FileExistsError(f"Refusing to overwrite {path}")


def write_csv_report(report, directory, has_amounts):
    """Write the row-level results as CSV files and return what is left for stdout."""
    moved_fields = MOVED_FIELDS + (("amount_minor",) if has_amounts else ())
    tables = [(moved_fields, report["moved_rows"]), (impact_fields(has_amounts), report["daily_impact"])]
    rejected = report["rejected"]
    if rejected["rows"]:
        tables.append((tuple(rejected["rows"][0]), rejected["rows"]))
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    # OUTPUT_FILES ends with the rejected rows, which have no file when nothing was rejected.
    for name, (fields, rows) in zip(OUTPUT_FILES, tables):
        with (directory / name).open("x", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fields)
            writer.writeheader()
            writer.writerows(rows)
    summary = {key: value for key, value in report.items() if key != "moved_rows"}
    summary["rejected"] = {key: value for key, value in rejected.items() if key != "rows"}
    return summary
