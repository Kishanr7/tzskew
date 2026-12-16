"""Compare the UTC offsets that two copies of the IANA timezone database give."""

import os
import re
import zipfile
import zoneinfo
from datetime import UTC, date, datetime, time, timedelta
from importlib import resources
from io import BytesIO
from zoneinfo import ZoneInfo


MAX_PROBE_INSTANTS = 500_000
PACKAGES = ("tzdata", "pytz")

# Top-level entries that are not zones of their own. right/ counts leap seconds.
NOT_ZONES = {"localtime", "posixrules", "posix", "right"}


def system_tz_version(directory):
    """Return the IANA release of a system timezone directory, if it records one."""
    for name, pattern in (("tzdata.zi", r"# version (\S+)"), ("+VERSION", r"(\S+)")):
        try:
            with open(os.path.join(directory, name), encoding="utf-8") as stream:
                match = re.match(pattern, stream.readline())
        except (OSError, UnicodeDecodeError):
            continue
        if match:
            return match.group(1)
    return None


def package_tz_version(init):
    """Find the IANA release in the text of tzdata's or pytz's __init__.py."""
    match = re.search(r"""^(?:IANA|OLSON)_VERSION\s*=\s*["']([^"'\n]+)["']""", init, re.M)
    return match and match.group(1)


def check_zone_name(name):
    if "\\" in name or ":" in name or any(part in ("", ".", "..") for part in name.split("/")):
        raise ValueError(f"Invalid time zone name {name!r}")


class Source:
    """One copy of the timezone database, read into memory by open_source()."""

    def __init__(self, label, iana_version, data):
        if not data:
            raise ValueError(f"{label} holds no compiled time zones")
        self.label = label
        self.iana_version = iana_version
        self.data = data  # {zone name: TZif bytes}
        self._zones = {}

    def names(self):
        """Inventory excludes Factory, which remains available by explicit name."""
        return self.data.keys() - {"Factory"}

    def zone(self, name):
        """Return the ZoneInfo for ``name``, or None if this source lacks it."""
        check_zone_name(name)
        if name not in self.data:
            return None
        if name not in self._zones:
            try:
                # Unlike ZoneInfo(name), from_file() has no cache to mix the sources up.
                self._zones[name] = ZoneInfo.from_file(BytesIO(self.data[name]), key=name)
            except Exception as exc:  # The type depends on which bytes are damaged.
                raise ValueError(f"Corrupt time zone {name!r} in {self.label}: {exc}") from None
        return self._zones[name]

    def describe(self):
        return {"source": self.label, "iana_version": self.iana_version}


def read_tzif(stream):
    magic = stream.read(4)
    return magic + stream.read() if magic == b"TZif" else None


def directory_zones(root):
    def fail(exc):
        raise exc

    data = {}
    # Without onerror an unreadable folder would look like zones missing from this side.
    for folder, folders, files in os.walk(root, onerror=fail):
        if folder == root:
            folders[:] = [name for name in folders if name not in NOT_ZONES]
            files = [name for name in files if name not in NOT_ZONES]
        for file in files:
            path = os.path.join(folder, file)
            if os.path.isfile(path):  # Skips dangling links.
                with open(path, "rb") as stream:
                    content = read_tzif(stream)
                if content:
                    data[os.path.relpath(path, root).replace(os.sep, "/")] = content
    # From a parent folder every zone would look missing, not misplaced.
    if any("zoneinfo/" in name for name in data):
        raise ValueError(f"{root} is above the time zones: pass the zoneinfo directory inside it")
    return data


def open_package(package):
    hint = "tzskew[pytz]" if package == "pytz" else package
    missing = f"The {package} source needs {package}: pip install '{hint}'"
    try:
        root = str(resources.files(package))
    except ImportError:
        raise ValueError(missing) from None
    directory = os.path.join(root, "zoneinfo")
    if not os.path.isdir(directory):
        raise ValueError(missing)
    version = system_tz_version(directory)
    if version in (None, "unknown"):  # pytz ships a tzdata.zi that says "# version unknown".
        with open(os.path.join(root, "__init__.py"), encoding="utf-8") as stream:
            version = package_tz_version(stream.read())
    return Source(f"{package} package", version, directory_zones(directory))


def wheel_contents(stream):
    """Return (IANA version, zones) from a tzdata or pytz wheel without importing it."""
    with zipfile.ZipFile(stream) as wheel:
        members = wheel.namelist()
        for package in PACKAGES:
            prefix = f"{package}/zoneinfo/"
            if any(member.startswith(prefix) for member in members):
                break
        else:
            raise ValueError("it has no tzdata/zoneinfo/ or pytz/zoneinfo/")
        data = {}
        for member in members:
            name = member.removeprefix(prefix)
            if name == member or member.endswith("/") or name.split("/")[0] in NOT_ZONES:
                continue
            with wheel.open(member) as file:
                content = read_tzif(file)
            if content:
                check_zone_name(name)
                data[name] = content

        def text(member):
            return wheel.read(member).decode("utf-8", "replace") if member in members else ""

        match = re.match(r"# version (?!unknown\b)(\S+)", text(prefix + "tzdata.zi"))
        version = match.group(1) if match else package_tz_version(text(f"{package}/__init__.py"))
    return version, data


def open_source(spec):
    """Open "system", "tzdata", "pytz", a directory of TZif files, or a tzdata or pytz wheel."""
    label = os.fspath(spec)
    if label == "system":
        directory = next(filter(os.path.isdir, zoneinfo.TZPATH), None)
        if directory is None:
            raise ValueError(
                "No system time zone directory found in zoneinfo.TZPATH "
                '(PYTHONTZPATH="" empties it)'
            )
        return Source(directory, system_tz_version(directory), directory_zones(directory))
    if label in PACKAGES:
        return open_package(label)
    if os.path.isdir(label):
        return Source(label, system_tz_version(label), directory_zones(label))
    if not os.path.exists(label):
        raise FileNotFoundError(
            f"Time zone source not found: {label}. "
            "Use system, tzdata, pytz, a directory, or a tzdata or pytz wheel."
        )
    if not label.lower().endswith(".whl"):
        raise ValueError(f"Time zone source {label} is neither a directory nor a .whl file")
    with open(label, "rb") as stream:
        try:
            version, data = wheel_contents(stream)
        except Exception as exc:  # zipfile and its decompressors raise many types.
            raise ValueError(f"Cannot read time zones from wheel {label}: {exc}") from None
    return Source(label, version, data)


def format_offset(seconds):
    sign = "-" if seconds < 0 else "+"
    hours, rest = divmod(abs(seconds), 3600)
    minutes, seconds = divmod(rest, 60)
    return f"{sign}{hours:02}:{minutes:02}" + (f":{seconds:02}" if seconds else "")


def probe_count(start, end, step, max_samples):
    if end <= start:
        raise ValueError("--end must be after --start")
    if step <= timedelta(0) or max_samples < 1:
        raise ValueError("Probe step and --max-samples must be positive")
    count = -(-(end - start) // step)
    if count > max_samples:
        raise ValueError(
            f"Probe would check {count} instants (limit {max_samples}). "
            "Shorten the range, increase the step, or raise --max-samples."
        )
    return count


def iter_probe_instants(start, step, count):
    first = datetime.combine(start, time(), UTC)
    return (first + index * step for index in range(count))


def summarize_spans(samples, step, labels=("python_offset", "postgres_offset")):
    """Merge consecutive samples that disagree in the same way into spans."""
    spans = []
    previous = None
    for instant, left, right in samples:
        if left == right:
            previous = None
            continue
        other_date = (
            (instant + timedelta(seconds=left)).date()
            != (instant + timedelta(seconds=right)).date()
        )
        key = (left, right)
        if previous is not None and previous[0] == key and previous[1] + step == instant:
            span = spans[-1]
            span["last_utc"] = instant.isoformat()
            span["samples"] += 1
            span["samples_on_other_date"] += other_date
        else:
            spans.append({
                "first_utc": instant.isoformat(),
                "last_utc": instant.isoformat(),
                labels[0]: format_offset(left),
                labels[1]: format_offset(right),
                "samples": 1,
                "samples_on_other_date": int(other_date),
            })
        previous = (key, instant)
    return spans


def combine_reports(reports, *, inventory=False):
    zones = [report["zone"] for report in reports]
    postgres_unrecognized = []
    python_unrecognized = []
    disagreeing = []
    for report in reports:
        key = report["zone"]
        if report.get("postgres_recognizes_zone") is False:
            postgres_unrecognized.append(key)
        elif report.get("python_recognizes_zone") is False:
            python_unrecognized.append(key)
        elif (report.get("disagreements") or report.get("moved_transactions") or report.get("differences")
              or report.get("old_has_zone") is False or report.get("new_has_zone") is False):
            disagreeing.append(key)
    disagree = len(postgres_unrecognized) + len(python_unrecognized) + len(disagreeing)
    status = int(disagree > 0)
    if len(reports) == 1 and not inventory:
        return reports[0], status
    summary = {"zones": len(zones), "agree": len(zones) - disagree, "disagree": disagree,
               "postgres_unrecognized": postgres_unrecognized, "python_unrecognized": python_unrecognized,
               "disagreeing": disagreeing}
    return {"zones": zones, "reports": reports, "summary": summary}, status


def offset_samples(old_zone, new_zone, start, step, count):
    """Yield (instant, old offset, new offset), or nothing when both sides are one zone."""
    if old_zone is new_zone:
        return
    for instant in iter_probe_instants(start, step, count):
        yield (instant, int(instant.astimezone(old_zone).utcoffset().total_seconds()),
               int(instant.astimezone(new_zone).utcoffset().total_seconds()))


def last_sample_year(start, step, count):
    return (datetime.combine(start, time(), UTC) + (count - 1) * step).year


def recurrence_grid(after_year, step, max_samples):
    """Return (step, {year: samples}, report entry if coarser) for the three later years."""
    # Data can hold placeholders such as 9999-12-31, past which datetime has no years to scan.
    years = [year for year in range(after_year + 1, after_year + 4) if year < 9999]
    lengths = [date(year + 1, 1, 1) - date(year, 1, 1) for year in years]
    coarser = {}
    if years and -(-max(lengths) // step) > max_samples:
        # One spacing for all three years, so fit the longest.
        seconds = -(-max(lengths) // timedelta(seconds=max_samples))
        step = timedelta(seconds=seconds)
        coarser = {"step_seconds": seconds}
    return step, {year: -(-length // step) for year, length in zip(years, lengths, strict=True)}, coarser


def recurrence(old_zone, new_zone, after_year, step, max_samples=MAX_PROBE_INSTANTS):
    """Say which of the three calendar years after ``after_year`` still differ."""
    step, counts, coarser = recurrence_grid(after_year, step, max_samples)
    differing = [
        year for year, count in counts.items()
        if any(old != new for _, old, new in offset_samples(
            old_zone, new_zone, date(year, 1, 1), step, count))
    ]
    return {"years_checked": list(counts), "years_with_differences": differing,
            "every_year": differing == list(counts) if counts else None, **coarser}


def inventory_names(old, new):
    """An empty inventory must not count as agreement between sources."""
    names = old.names() | new.names()
    if not names:
        raise ValueError("No eligible time zones for --zone all")
    return names


def diff_report(zones, *, old, new, start=None, end=None, step=timedelta(minutes=15),
                max_samples=MAX_PROBE_INSTANTS, spacing=None):
    """Return (report, exit status). ``spacing`` replaces the step_minutes or step_seconds entry."""
    for name, bound in (("start", start), ("end", end)):
        if bound is not None and (not isinstance(bound, date) or isinstance(bound, datetime)):
            raise ValueError(f"{name} must be a date without a time")
    start = start or datetime.now(UTC).date()
    end = end or start + timedelta(days=731)
    count = probe_count(start, end, step, max_samples)
    if step % timedelta(seconds=1):
        raise ValueError("Probe step must be a whole number of seconds")
    if spacing is None:
        minutes, rest = divmod(step, timedelta(minutes=1))
        spacing = {"step_seconds": int(step.total_seconds())} if rest else {"step_minutes": minutes}

    zones = [zones] if isinstance(zones, str) else list(dict.fromkeys(zones))
    if not zones:
        raise ValueError("Provide at least one time zone")
    inventory = "all" in zones
    if inventory and len(zones) > 1:
        raise ValueError("--zone all must be used on its own")
    old, new = (side if isinstance(side, Source) else open_source(side) for side in (old, new))
    if inventory:
        zones = sorted(inventory_names(old, new))
    # Load every zone first, so a bad name or file fails before any sampling.
    pairs = {name: (old.zone(name), new.zone(name)) for name in zones}
    for name, pair in pairs.items():
        if pair == (None, None):
            raise ValueError(f"Neither source has time zone {name!r} (old: {old.label}, new: {new.label})")

    last_year = last_sample_year(start, step, count)
    reports = []
    for name, (old_zone, new_zone) in pairs.items():
        if old_zone is None or new_zone is None:
            reports.append({"zone": name, "old_has_zone" if old_zone is None else "new_has_zone": False})
            continue
        if old.data[name] == new.data[name]:
            new_zone = old_zone  # offset_samples() then skips the sampling.
        samples = offset_samples(old_zone, new_zone, start, step, count)
        reports.append({
            "zone": name, "old": old.describe(), "new": new.describe(),
            "start": start.isoformat(), "end": end.isoformat(), **spacing, "checked": count,
            "differences": summarize_spans(samples, step, ("old_offset", "new_offset")),
            "recurrence": recurrence(old_zone, new_zone, last_year, step, max_samples),
        })
    return combine_reports(reports, inventory=inventory)


def diff_rules(zones, *, old, new, start=None, end=None, step=timedelta(minutes=15),
               max_samples=MAX_PROBE_INSTANTS):
    """Compare offsets for one zone, several, or "all". Use dates for the UTC bounds."""
    return diff_report(zones, old=old, new=new, start=start, end=end, step=step,
                       max_samples=max_samples)[0]
