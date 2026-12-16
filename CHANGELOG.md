# Changelog

## 0.9.0 (2026-12-16)

### Added

- `check` reads Parquet files and directories, including Hive partitions. Install with `tzskew[parquet]`. Parquet input rejects ambiguous fields and incompatible types before conversion. Hive partition IDs retain leading zeros.
- `check --zone-col` reads each row's zone from a column. The output has the multi-zone shape, with `rows` in each report.
- `--id-col`, `--ts-col` and `--amount-col` name the input columns. Explicit table options select CSV columns by name, even when set to their defaults. `--naive-as-utc` reads timestamps without a timezone as UTC, such as Spark's INT96 Parquet.
- `--amount-col` takes integer minor units, in a column other than the ID and timestamp columns. A decimal column with a fractional scale, such as `decimal(10,2)`, is refused.
- `--bad-rows report` and `--bad-rows ignore` skip bad rows and list them with a reason under `rejected`. Rejected rows set the exit code to 1 with `report` only.
- `diff-rules` compares the offsets of two timezone database versions without PostgreSQL, and says whether the differences recur. Sources are `system`, `tzdata`, `pytz`, a directory or a wheel. An explicit `Factory` lookup works when the source provides it. `diff-rules --zone all` exits 2 if neither source has an eligible zone.
- `upgrade-check` lists the rows that change reporting date between two timezone database versions, with daily counts and amounts. `--format csv --out DIR` writes CSV files.
- Python functions `check_table`, `diff_rules` and `upgrade_check`. `check_table` and `upgrade_check` also accept a `pyarrow.Table` or a pandas DataFrame. `diff_rules` requires date-only bounds.
- `docs/ci-example.yml`, a GitHub Actions workflow that tests a tzdata bump.
- A demo GIF in the README, rendered from `docs/demo.tape`.

### Changed

- A directory or a `.parquet` path given to `check` is now read as Parquet. The defaults of `check` are otherwise unchanged: a plain `id,timestamp` CSV is read and reported as before.

## 0.8.2 (2026-12-11)

- Match Python's blank-ID validation in PySpark for IDs made up of whitespace control characters.

## 0.8.1 (2026-12-08)

- Validate the zone in PostgreSQL before sampling. Unsupported zones are reported regardless of error-message language. Errors during sampling still fail the run.
- Default `probe --zone all` to hourly sampling and print its estimated sample count to stderr. Explicit step arguments override the default.
- Pin the PostgreSQL CI image by digest to keep timezone-dependent test results reproducible.

## 0.8.0 (2026-12-08)

- `check`, `check_events` and `probe` report whether PostgreSQL recognizes each zone. An unsupported zone sets the CLI exit code to 1 and subsequent zones still run. PostgreSQL baselines require actual dates and explain unsupported zones with exit 2.
- `probe --zone all` tries every name from the selected Python engine in PostgreSQL, including names the server accepts as abbreviations, and reports additional PostgreSQL catalog names. Multi-zone reports summarize missing names and disagreements. Each zone uses its own read-only transaction on a shared connection.

## 0.7.0

- Compare business dates produced by heterogeneous systems with `compare_dates` in Python or `compare_spark_dates` on two PySpark DataFrames. Both identify moved dates, missing rows, duplicates, invalid IDs and null dates without CSV.
- Use `check_events` to run the existing Python/PostgreSQL timezone check on in-memory events. The CLI and baseline formats are compatible with 0.6.0.

## 0.6.0 (2026-12-08)

- Probe in batches with one read-only transaction per zone. Use `--step-seconds` for fine-grained checks and `--max-samples` to override the default 500,000 samples per zone.
- Report when the PostgreSQL server recognizes a zone name as an abbreviation. CSV checks use less memory when reading fixtures and comparing reporting dates.
- Reject invalid numeric offsets, unsupported fractional hours or minutes, and nonzero precision beyond microseconds. Preserve exact subsecond offsets.
- Support SQL_ASCII clients and redact passwords before normalizing whitespace in database errors.
- Reject duplicate keys in baseline JSON. Use the selected Python timezone engine during capture and report a pytz data-directory override.

## 0.5.0 (2026-12-07)

### Added

- Repeat `--zone` on `check` and `probe` to cover several reporting zones in one run. With several zones the output is `{"zones": [...], "reports": [...]}`, and the exit code is 1 if any zone disagrees. With one zone the report is unchanged.

### Changed

- Unknown-zone errors name the zone.
- Timestamp errors say whether the value is a leap second, has no UTC offset, is not ISO 8601, or is out of range.
- All inputs (zones, CSV, probe range) are checked before connecting to PostgreSQL.
- The README installs from PyPI and links to the example fixtures.

## 0.4.0 (2026-12-07)

### Added

- `--python-engine pytz` on `check` and `probe`, and `--engine pytz` on `baseline`, compare pytz's bundled timezone rules instead of `zoneinfo`. Install with `tzskew[pytz]`. Reports show `"library": "pytz"` and pytz's IANA release.
- `tzskew --version`.
- Explicit `check` subcommand. `tzskew --help` lists `check`, `probe` and `baseline`.

### Changed

- PostgreSQL errors show the error type and message, with the password removed, instead of only a SQLSTATE. If the connection string cannot be parsed, only the error type is shown.
- The tzdata package is required only on Windows, at any version. Installing tzskew no longer upgrades the timezone data it measures.
- The Python environment in reports gains a `library` field (`zoneinfo` or `pytz`).

### Fixed

- Works through PgBouncer and other transaction-mode poolers. tzskew sets no startup options and prepares no statements, and runs in one read-only transaction.
- Reporting dates no longer depend on the server's `DateStyle`.
- The source distribution includes `examples/`, which the tests need.

The 0.x form `tzskew --zone ZONE events.csv` still works and runs `check`.

## 0.3.0 (2026-12-07)

Renamed from ClockDrift to tzskew. The `clockdrift` name on PyPI belongs to an unrelated project.

### Added

- `tzskew probe` compares Python and PostgreSQL UTC offsets on a time grid, with no fixture or production data.
- Every report has an `environment` section: Python's timezone source and IANA release, and the PostgreSQL server version. Baselines record it, and comparisons report `before_environment` and `after_environment`.

### Changed

- The package, module and command are `tzskew`. The connection string moves from `CLOCKDRIFT_DSN` to `TZSKEW_DSN`.

Baselines from 0.2.0 still load.

## 0.2.0 (2026-12-06)

### Added

- `baseline capture` and `baseline compare` record reporting dates and replay the same transactions after a runtime or database upgrade.
- Dates can come from Python, PostgreSQL, or an exported pipeline CSV.
- Optional `amount_minor` column. Reports include daily amount changes.
- Changes to the fixture's IDs, instants or amounts are rejected.

## 0.1.0 (2026-12-06)

First release, as ClockDrift. Compares the reporting dates Python and PostgreSQL give timestamped transactions, and reports the transactions and daily counts that move. Emits JSON for CI and exits 1 when any date differs.
