# tzskew

Check whether Python and PostgreSQL put the same transactions into the same reporting day. tzskew reports which transactions moved and how daily counts change, so you can catch timezone rule differences before a runtime upgrade.

It can also compare two versions of the timezone database without PostgreSQL, and list the rows of a CSV or Parquet file that a tzdata upgrade would move.

For pipelines that already produce business dates, compare two Python datasets or two Spark DataFrames by transaction ID. Save the affected rows and use them to decide whether to publish the batch. See [Compare business dates in a pipeline](#compare-business-dates-in-a-pipeline).

![tzskew demo: Python and PostgreSQL disagree on txn-2, upgrade-check shows the move, diff-rules shows the rule change](https://raw.githubusercontent.com/Kishanr7/tzskew/main/docs/demo.gif)

| Question | Use |
| --- | --- |
| On which dates will Python and PostgreSQL disagree? | [`tzskew probe`](#try-it) |
| Which of my transactions do they put on different days? | [`tzskew check`](#check-your-own-transactions) |
| What changed between two timezone database versions? | [`tzskew diff-rules`](#compare-two-timezone-database-versions) |
| Which of my rows would a tzdata upgrade move? | [`tzskew upgrade-check`](#find-the-rows-a-tzdata-upgrade-moves) |
| Did an upgrade change the dates PostgreSQL or my own code produces? | [`tzskew baseline`](#compare-reporting-dates-before-and-after-an-upgrade) |
| Do two systems' business dates match? | [`compare_dates`, `compare_spark_dates`](#compare-business-dates-in-a-pipeline) |

tzskew was called ClockDrift up to version 0.2.0. The name changed because `clockdrift` on PyPI belongs to an unrelated project, and because the tool checks timezone rules, not system clocks.

## Try it

tzskew requires Python 3.11+. `check` and `probe` also need a reachable PostgreSQL instance; `diff-rules` and `upgrade-check` do not. With PostgreSQL, each zone uses its own read-only transaction and needs no tables or schema setup. tzskew sets no startup options and prepares no statements, so it also works through PgBouncer in transaction mode. Pass the connection string through `TZSKEW_DSN`, ideally using your CI secret store. Connection and query errors show the database's message with the password removed. If the string cannot be parsed, only the error type is shown, because libpq may quote it. The blocks below use Bash.

```sh
python -m pip install tzskew
export TZSKEW_DSN='postgresql://user:password@localhost/database'
tzskew probe --zone America/Vancouver
```

Install tzskew into the application's own Python environment, so it checks the timezone data the application uses. Installing it never upgrades that data. On Windows, where Python has no system timezone files, it requires the `tzdata` package at any version and leaves an installed one alone.

`probe` needs no data. It samples every 15 minutes from today for two years and compares the UTC offset Python and PostgreSQL apply to each instant. Use `--start`, `--end` (UTC dates, end exclusive) and `--step-minutes` to change the grid. Disagreements come back as spans:

```json
{
  "first_utc": "2026-11-01T09:00:00+00:00",
  "last_utc": "2026-11-09T23:45:00+00:00",
  "python_offset": "-08:00",
  "postgres_offset": "-07:00",
  "samples": 828,
  "samples_on_other_date": 32
}
```

`samples_on_other_date` counts the samples that land on a different local date. A span can have offsets that disagree while every sample keeps its date. That is still a rule difference, and the exit code is still **1**.

A probe can miss a disagreement between samples. For a suspected transition, narrow the date range and set `--step-seconds` (1–86,400). The default limit is 500,000 samples per zone. Use `--max-samples` to set a different budget. The probe reads each grid in batches of 1,000 and retains the disagreement spans. A finer grid increases database work for each zone.

```sh
tzskew probe --zone Europe/Paris --start 2026-10-24 --end 2026-10-26 --step-seconds 1
```

Reports show the spacing in `step_seconds` when using this option. The default and `--step-minutes` continue to report `step_minutes`.

## How it compares

An evaluation on 2026-12-15 ran a check built on tzskew 0.8.2 and a hand-written check on six pipeline scenarios with planted problems. They used about 62,000 rows of Parquet data with PostgreSQL 16, Python and Spark 4.3 (Java 21). The pinned environments used tzdata 2025.2 and pytz 2025.2 (both IANA 2025b). PostgreSQL, the operating system's zoneinfo and Java used 2026f. The evaluation's materials are not in this repository.

| Scenario | Planted problem |
| --- | --- |
| Data lake vs PostgreSQL report | 320 moved rows |
| Python vs Spark daily reconciliation | 461 moved rows (327 daily cells) |
| Old vs new environment migration | 190 moved rows |
| Incremental extract | 163 skipped and 5 duplicated rows |
| pytz vs zoneinfo | 154 moved rows |
| Business date stored once | 50 stale stored dates, no difference between engines |

Both checks caught every problem with no false positives. The hand-written check was written without seeing tzskew. Both were told the cause, the pinned tzdata 2025.2, in advance, so this did not measure how long it takes to find the cause.

tzskew 0.8.2 added no detection power on these cases. The hand-written check handled Parquet, Spark, per-row zones and dirty data better. tzskew needed one CSV per zone, had no Spark engine and no Python-vs-Python mode, and stopped on duplicates, nulls and bad zones.

The hand-written solution took about 10 minutes and about 711 lines, including a 173-line reusable module. The tzskew one took about 12 minutes and about 309 lines of glue. The core comparison is about 150 lines once you know the cause.

tzskew did help in two places. `probe` showed which zones were affected, when, and whether it would recur in about 2 seconds. Each run's environment report named the IANA release Python used: 2025b in the pinned environment and 2026f with the operating system's files. tzskew reports PostgreSQL's server version, not its timezone release.

The table input, `diff-rules` and `upgrade-check` added in 0.9.0 respond to these gaps, except the missing Spark engine. They have not been through the same evaluation.

You don't need tzskew if you already know the cause and can load both timezone versions yourself. A short script does the same job. For an incremental extract, use an ID anti-join to find missing rows and compare counts per ID to find duplicates.

## Several reporting zones

Repeat `--zone` on `check` or `probe` to cover every zone you report in, in one run:

```sh
tzskew probe --zone America/Vancouver --zone Europe/London --zone Asia/Kolkata
```

One zone returns one report. Each `check` or `probe` report for a Python-recognized zone includes `postgres_recognizes_zone`. If PostgreSQL rejects the name, the flag is false, `checked` is zero, and the result lists are empty. The other zones still run. An explicitly requested name unknown to Python exits **2** before connecting. A PostgreSQL baseline needs reporting dates, so an unsupported name exits **2** for capture or compare.

Multi-zone output contains `zones`, `reports` and `summary`. Explicit names keep their input order. The summary counts total zones, zones that agree and zones that disagree. The disagreement count includes all names in `postgres_unrecognized`, `python_unrecognized` and `disagreeing`. The last list contains recognized zones with differing offsets (probe) or moved transactions (check).

To inventory all names, run:

```sh
tzskew probe --zone all --start 2026-12-08
```

Use `all` by itself on `probe`. It sorts the union of names from the selected Python engine and PostgreSQL's `pg_timezone_names`, excluding `localtime` and `posixrules`. The inventory tries every remaining Python name in PostgreSQL. Names the server accepts only as abbreviations are probed and carry `environment.postgres.timezone_abbreviation`. Rejected names get `postgres_recognizes_zone: false`. PostgreSQL catalog names unknown to Python get `{"zone": "...", "python_recognizes_zone": false}`.

Inventory mode defaults to a 60-minute step. Explicit zones default to 15 minutes. Use `--step-minutes` or `--step-seconds` to override either default. Before sampling, inventory mode prints one estimate to stderr based on the full list of names. The actual sample count can be lower when a name is unsupported. Stdout contains the JSON report.

## Check your own transactions

```sh
tzskew check --zone America/Vancouver examples/vancouver.csv
```

Use a CSV with the header `id,timestamp`, unique transaction IDs and ISO 8601 timestamps that include a UTC offset. For Parquet, other column names or a zone per row, see [below](#parquet-column-names-and-a-zone-per-row). The report includes those IDs and timestamps. Use representative synthetic data when publishing CI logs. Leap seconds (`23:59:60`) are rejected, because Python datetimes cannot represent them.

Supply fractions on seconds, with values exactly representable in microseconds. Extra trailing zeros are accepted. `check` compares dates in batches. The input rows and the reports for all requested zones still need to fit in memory. Baseline capture and comparison also hold the fixture and snapshot in memory.

The shorter `tzskew --zone ZONE events.csv` also runs `check`. If the file comes first and has the same name as a command, such as `probe`, use the explicit form: `tzskew check probe --zone ZONE`.

A fixture only finds disagreements at the instants it contains. Transactions from last month will not show a rule change that starts next month, so run `probe` across the dates you will report on.

### Parquet, column names and a zone per row

```sh
python -m pip install 'tzskew[parquet]'
tzskew check payments.parquet --zone-col zone --id-col payment_id --ts-col paid_at --bad-rows report
```

These options work on `check` and `upgrade-check`:

| Option | Effect |
| --- | --- |
| `--zone-col` | Reads each row's IANA zone from a column. Replaces `--zone`. |
| `--id-col`, `--ts-col` | Name the ID and timestamp columns. Defaults are `id` and `timestamp`. |
| `--amount-col` | Names a column of integer minor units. Use a different column from the ID and the timestamp. A decimal column with a fractional scale, such as `decimal(10,2)`, is refused. `check` only validates it. `upgrade-check` reports the amounts. |
| `--naive-as-utc` | Reads timestamps without a timezone as UTC. Spark's INT96 Parquet timestamps need this. |
| `--bad-rows` | `fail` (default) stops at the first bad row. `report` and `ignore` skip bad rows and list them. Only `report` makes the exit status **1** for them. |

The input can be a `.csv` file, a `.parquet` file or a directory of Parquet files, including Hive partitions. Parquet needs the `parquet` extra. Selected column names must be unique in each file and their types must be compatible across files. Ambiguous columns and incompatible types stop the run with exit 2 even with `--bad-rows ignore`. Parquet IDs can be strings or integers. IDs supplied only by Hive partition keys are read as text, so `id=0001` and `id=1` stay distinct. Nanosecond timestamps are rounded down to microseconds.

tzskew does not read Delta Lake or Iceberg metadata. It reads their directories as plain Parquet files, which can include rows the current table has replaced or fail on a metadata file, so export the current snapshot first.

With none of these options, `check` reads any path that is not a directory or a `.parquet` file as a strict `id,timestamp` CSV, whatever its name. Passing any table option, including `--bad-rows fail`, selects columns by header and allows extra columns. This mode and `upgrade-check` require a `.csv` suffix for CSV input.

With `--zone-col`, the output always has the multi-zone shape, even for one zone, and each report adds `rows`, the number of rows compared in that zone. `upgrade-check` always has a `rejected` section, and `check` has one with `--zone-col`, `--bad-rows report` or `--bad-rows ignore`. It holds `count`, `by_reason` and `rows`, with an entry such as `{"row": 3, "id": "txn-2", "reason": "duplicate_id"}` for each row.

The reasons are `missing_id`, `duplicate_id`, `null_timestamp`, `naive_timestamp`, `invalid_timestamp`, `null_zone`, `unknown_zone` and `invalid_amount`. Each row gets one reason. `unknown_zone` in `check` means Python does not know the zone. Every copy of a duplicated ID is rejected. `rows` lists at most 1,000 rows, while the counts cover all of them. `row` is the CSV line. Parquet rows have `row_index` instead, counted from 0. If no valid row is left, the command exits **2**.

## Compare business dates in a pipeline

Use this when both systems have already produced business dates. If you only have timestamps, use `check` or `upgrade-check`. Read the same batch on both sides, using the dates each system actually produced. For example, read approved dates from PostgreSQL over JDBC and candidate dates from staged Parquet using your existing Spark session.

```python
from tzskew import compare_spark_dates

reference = spark.read.jdbc(jdbc_url, "reporting.approved_batch", properties=jdbc_properties)
candidate = spark.read.parquet(staged_batch_path)
issues = compare_spark_dates(
    reference, candidate,
    id_col="transaction_id", candidate_id="event_id",
    reference_date="approved_date", candidate_date="business_date",
)

# Supply a fresh path per run. Gate on the exact output saved.
issues.write.parquet(audit_run_path)
if not spark.read.parquet(audit_run_path).isEmpty():
    raise RuntimeError(f"Business-date validation failed. Review {audit_run_path}")
# Publish the validated batch here.
```

`compare_spark_dates` returns a lazy Spark DataFrame with one row per affected ID. Defaults are `id` and `business_date` on both sides. ID columns must have the same string or integral Spark type. Both date columns must have `DateType`. Derive each side's dates using its actual session settings and business cutoff. The comparison uses Spark SQL expressions and works with any two DataFrames. Install plain `tzskew` on clusters with PySpark already installed, or `tzskew[spark]` for a standalone PySpark environment.

| Output | Meaning |
| --- | --- |
| `id`, `reference_date`, `candidate_date` | A date is populated when that side has exactly one row with a known date. |
| `reference_count`, `candidate_count` | Number of input rows with this ID on each side. |
| `reason` | First applicable issue in order: `invalid_id` (null or blank), `duplicate_id`, `missing_reference`, `missing_candidate`, `null_date`, `date_changed`. |

Agreement gives zero issues. Two empty inputs also agree, so check expected batch volume separately if required. Join `date_changed` IDs to the amounts in the staged batch to quantify their impact. Reconcile missing and duplicate keys separately.

### Python API

```python
from datetime import UTC, date, datetime
from tzskew import check_events, compare_dates

# Compare dates already calculated by any two systems.
approved = [("txn-2", date(2026, 11, 1))]
actual = [("txn-2", date(2026, 11, 2))]
issues = compare_dates(approved, actual)
assert issues[0]["reason"] == "date_changed"

# Compare Python's timezone conversion with PostgreSQL on the same timestamps.
events = [("txn-2", datetime(2026, 11, 2, 7, 30, tzinfo=UTC))]
report = check_events(events, zone="America/Vancouver")  # reads TZSKEW_DSN
if not report["postgres_recognizes_zone"] or report["moved_transactions"]:
    raise RuntimeError("Reporting zone or transaction dates differ between Python and PostgreSQL")
```

`compare_dates(reference, candidate)` accepts iterables of `(id, date)` pairs and returns an in-memory list with the same issue fields as the Spark API. Use one integer or string ID type across both inputs and `datetime.date` values or `None`. Issue order is unspecified. Neither business-date API needs a database connection of its own.

`check_events` validates a nonempty iterable of unique, nonblank string IDs and aware datetimes, normalizes the timestamps to UTC, and returns the CLI `check` report as a dictionary. Pass `dsn=` to supply a connection string or `library="pytz"` to select pytz. Database failures raise `RuntimeError`.

`check_table`, `diff_rules` and `upgrade_check` return the same reports as the commands:

```python
from tzskew import check_table, diff_rules, upgrade_check

report = check_table("payments.parquet", zone_col="zone", id_col="payment_id", ts_col="paid_at")
if report["summary"]["disagree"] or report["rejected"]["count"]:
    raise RuntimeError("Dates differ between Python and PostgreSQL, or rows were rejected")

rules = diff_rules("America/Vancouver", old="tzdata", new="pytz")
report = upgrade_check("payments.parquet", old="tzdata", new="pytz",
                       zone_col="zone", id_col="payment_id", ts_col="paid_at")
```

`check_table` and `upgrade_check` accept a CSV or Parquet path, a `pyarrow.Table` or a pandas DataFrame, with either `zone=` or `zone_col=`. Everything except a CSV needs the `parquet` extra. Their `bad_rows` defaults to `"report"`, unlike the commands, so check `rejected` in the result. `check_table` with `zone=` returns a single report without `summary`. It takes `dsn=` and `library=` like `check_events`.

`diff_rules` accepts one zone, a list or `"all"`, and always defaults to a 15-minute step. Pass `datetime.date` values for `start` and `end`. The range runs from midnight UTC on the start date up to midnight UTC on the end date, exclusive. Passing a `datetime.datetime` raises `ValueError`.

## Reproduce a reporting-day mismatch

The examples below use the fixtures in [`examples/`](https://github.com/Kishanr7/tzskew/tree/main/examples). Run them from a clone of the repository, or download the CSV files.

Run against PostgreSQL with IANA data **2026b or newer** for Vancouver. In the same Python environment, install the older timezone package and force Python to use it by setting an empty `PYTHONTZPATH`.

```sh
python -m pip install tzdata==2025.2
PYTHONTZPATH="" tzskew check --zone America/Vancouver examples/vancouver.csv
```

The 07:30 UTC transaction lands on November 1 in Python and November 2 in PostgreSQL.

| Reporting day | Python count | PostgreSQL count | Delta |
| --- | ---: | ---: | ---: |
| 2026-11-01 | 2 | 1 | -1 |
| 2026-11-02 | 1 | 2 | +1 |

Without the override, Python uses its normal `zoneinfo` lookup, which prefers system timezone files when present. PostgreSQL uses its own active timezone data. For a preflight check, run tzskew in the application's Python environment against the intended database.

## Which timezone data was compared

`check`, `probe` and `baseline` record the environment, so a failure says which side to update. `diff-rules` and `upgrade-check` instead name each source and its IANA release under `old` and `new`.

- **Python:** `tz_source` is the system directory `zoneinfo` loaded the zone from, or `tzdata package`. `iana_version` is the IANA release, read from the package or from the directory's `tzdata.zi` or `+VERSION` file. It is `null` when the directory records no release.
- **PostgreSQL:** `server_version` is the server build. PostgreSQL has no SQL function that returns its IANA release. Distribution builds, including the official Docker images, usually read the operating system's tzdata, so update that package rather than PostgreSQL itself.

For a short zone name, `environment.postgres.timezone_abbreviation` records the matching entry in the server's active abbreviation table, when present. PostgreSQL can interpret `CET` as a fixed offset while Python applies summer time. Use the exact name your application uses to reproduce its behavior, or a geographic zone such as `Europe/Paris` to compare regional rules. The diagnostic leaves exit codes unchanged.

To decide which reporting dates are correct for your business, compare each engine against approved dates using `baseline capture --dates` and `baseline compare --engine`.

## pytz and other timezone libraries

pytz bundles its own copy of the IANA rules, separate from `zoneinfo`, and is a common source of skew in older Django and pandas code. If your reporting code uses it, install `tzskew[pytz]` and pass `--python-engine pytz` to `check` or `probe`, or `--engine pytz` to `baseline`. The environment shows `"library": "pytz"` and the bundled IANA release by default. With `PYTZ_TZDATADIR` set, it reports the selected directory and the release recorded there, if available.

`diff-rules` and `upgrade-check` also accept `pytz` as a source. They read pytz's data through `zoneinfo` and do not run pytz's own conversion code. To test that code, use `--python-engine pytz`.

Other libraries, such as dateutil, are not built in. Export their dates and compare them with `--dates` (below).

## Use in CI

Standard output is JSON. The exit codes are:

| Command | 0 | 1 |
| --- | --- | --- |
| `check` | No transaction moved | A transaction moved, PostgreSQL lacks a zone, or `--bad-rows report` rejected a row |
| `probe` | All samples agree | An offset differs, or a zone is missing on one side |
| `diff-rules` | All samples agree | An offset differs in the sampled range, or a zone is missing from one source |
| `upgrade-check` | No row moved | A row moved, or `--bad-rows report` rejected a row |
| `baseline compare` | No date changed | A transaction changed reporting date |

Exit **2** means invalid input or another error prevented the run. With the default `--bad-rows fail`, that includes any bad row. A swap can move two transactions while leaving daily counts unchanged. The transaction list and exit code will still show the disagreement.

`check` compares Python's timezone conversion and PostgreSQL's `AT TIME ZONE` date bucketing. It reports disagreement and leaves the choice of reporting date to your application.

To test a tzdata bump on every pull request, copy [docs/ci-example.yml](https://github.com/Kishanr7/tzskew/blob/main/docs/ci-example.yml).

## Compare two timezone database versions

`diff-rules` compares the UTC offsets two copies of the timezone database give, on the same time grid as `probe`. Download the releases you want to compare, without installing them:

```sh
python -m pip download tzdata==2025.2 --no-deps -d tz
python -m pip download tzdata==2026.6 --no-deps -d tz
tzskew diff-rules --zone America/Vancouver --start 2026-10-01 --end 2027-04-01 \
  --old tz/tzdata-2025.2-py2.py3-none-any.whl --new tz/tzdata-2026.6-py2.py3-none-any.whl
```

You run the download. tzskew never downloads or installs anything. The report, trimmed:

```json
{
  "zone": "America/Vancouver",
  "old": {
    "source": "tz/tzdata-2025.2-py2.py3-none-any.whl",
    "iana_version": "2025b"
  },
  "new": {
    "source": "tz/tzdata-2026.6-py2.py3-none-any.whl",
    "iana_version": "2026f"
  },
  "differences": [
    {
      "first_utc": "2026-11-01T09:00:00+00:00",
      "last_utc": "2027-03-14T09:45:00+00:00",
      "old_offset": "-08:00",
      "new_offset": "-07:00",
      "samples": 12772,
      "samples_on_other_date": 532
    }
  ],
  "recurrence": {
    "years_with_differences": [
      2028,
      2029,
      2030
    ],
    "every_year": true
  }
}
```

`--old` and `--new` each take `tzdata` or `pytz` (the data in the installed package), `system` (the first existing directory in Python's `zoneinfo.TZPATH`), a directory of compiled zone files such as `/usr/share/zoneinfo`, or a tzdata or pytz wheel.

Repeat `--zone` for several zones, or use `--zone all` for an inventory of both sources, at a 60-minute step by default. The inventory omits the placeholder `Factory`. You can request it explicitly if the source includes it. If neither source has an eligible zone, `diff-rules --zone all` exits 2 and `diff_rules("all", ...)` raises `ValueError`.

Debian keeps old names such as `US/Eastern` in a separate `tzdata-legacy` package, so against a Debian `/usr/share/zoneinfo` without it `all` reports them as missing. The grid options are the same as for `probe`.

`recurrence` says which of the three calendar years after the year of the last sample also differ. It does not affect the exit code. If a year would need more than `--max-samples` samples, it is scanned at a coarser step, reported as `recurrence.step_seconds`.

## Find the rows a tzdata upgrade moves

`upgrade-check` applies both timezone versions to your rows. It takes the same sources as `diff-rules` and the same [input options](#parquet-column-names-and-a-zone-per-row) as `check`, with one `--zone` or a `--zone-col`.

```sh
tzskew upgrade-check examples/vancouver-zones.csv --zone-col zone --amount-col amount_minor \
  --old tz/tzdata-2025.2-py2.py3-none-any.whl --new tz/tzdata-2026.6-py2.py3-none-any.whl
```

One of the seven rows moves:

```json
"moved_rows": [
  {
    "id": "txn-2",
    "zone": "America/Vancouver",
    "timestamp_utc": "2026-11-02T07:30:00+00:00",
    "old_date": "2026-11-01",
    "new_date": "2026-11-02",
    "amount_minor": 25000
  }
],
```

The report also has:

- `daily_impact`: old and new counts and amounts for each zone and day that changes. Amounts are never summed across zones, which may use different currencies.
- `recurrence`: for each zone with moved rows, whether the rules also differ in the three calendar years after the year of the latest row. A placeholder such as 9999-12-31 leaves no later year to check, and `every_year` is then `null`.
- `rejected`: the rows that were skipped, as in `check`. A `--zone-col` zone must exist in both sources, or its rows are rejected as `unknown_zone`. A `--zone` missing from either source exits **2**.

For files you can load elsewhere, add `--format csv --out tz-report`. This writes `moved_rows.csv`, `daily_impact.csv` and, if rows were rejected, `rejected_rows.csv`, which lists at most 1,000 rows like the JSON. Standard output keeps the JSON without the moved and rejected rows. tzskew refuses to overwrite files from an earlier run.

CSV reports preserve transaction IDs exactly. Spreadsheet software may interpret IDs beginning with `=`, `+`, `-` or `@` as formulas. For untrusted data, use the spreadsheet's import wizard and set the ID column to **Text** before loading the file.

## Compare reporting dates before and after an upgrade

Use `baseline` when the dates come from PostgreSQL or your own reporting code, or when you can only run one environment at a time.

Capture the dates in the current environment, then replay the same fixture in the candidate environment. Keep the baseline JSON and the fixture together as CI artifacts. A comparison exits **1** if any transaction changes reporting date, even if daily totals still balance. Exit **2** means the comparison could not run.

```sh
tzskew baseline capture --zone America/Vancouver events.csv > baseline.json
tzskew baseline compare baseline.json events.csv
```

The default source is the current Python environment's `zoneinfo`. Use `--engine pytz` for pytz, or `--engine postgres` with `TZSKEW_DSN` to capture or replay a PostgreSQL environment. To test your own reporting logic, export one row per fixture ID with columns `id,reporting_date` and dates in `YYYY-MM-DD` format, then pass `--dates path/to/report.csv` to either command.

The baseline stores the capturing environment, and the comparison reports `before_environment` and `after_environment`. Baselines from ClockDrift 0.2.0 still load; their `before_environment` is `null`.

The fixture accepts `id,timestamp` or `id,timestamp,amount_minor`. The optional amount is a signed integer in a single currency's minor units, such as cents. The report includes moved transactions, daily count deltas and, if provided, daily amount deltas. tzskew rejects changes to fixture IDs, normalized UTC instants or amounts. Reordering rows and expressing the same instant with a different offset are allowed.

To reproduce the Vancouver upgrade using the two sources, reuse the older Python and updated PostgreSQL setup above.

```sh
PYTHONTZPATH="" tzskew baseline capture --zone America/Vancouver examples/vancouver-amounts.csv > baseline.json
tzskew baseline compare baseline.json examples/vancouver-amounts.csv --engine postgres
```

The sample moves one transaction and 25,000 cents from November 1 to November 2. Its overall transaction count and amount stay the same.

## Not supported

- Comparing Java's timezone database, which Spark uses. Compare the dates Spark produced with `compare_spark_dates`.
- SQL queries or tables as input. Export to CSV or Parquet.
- Spark DataFrames in `check_table` and `upgrade_check`. Write them to Parquet first.
- A zone per row in `baseline`, which takes one zone and a CSV.

## Test

```sh
python -m pip install -e '.[parquet]' pandas tzdata==2025.2 pytz==2025.2
PYTHONTZPATH="" python -m unittest discover -s tests -v
```

The Parquet tests are skipped without pyarrow, which the `parquet` extra installs, and the DataFrame tests without pandas. Set `TZSKEW_DSN` to run the integration tests. Their Vancouver expectations require PostgreSQL with the updated timezone rules described above.

CI pins the Linux/amd64 PostgreSQL image by digest in [.github/workflows/test.yml](.github/workflows/test.yml). A rebuilt image can include newer Debian timezone data and change the expected disagreements or spans. Review and update the digest and timezone-dependent test expectations together in the same PR.
