"""Write small compiled timezone (TZif version 2) files for tests.

A zone is given as one of:
  "PST8PDT,M3.2.0,M11.1.0"     a POSIX TZ footer, which then applies to every instant
  {"footer": ..., "first": (seconds, is_dst, abbreviation), "transitions": [(instant, type), ...]}
                               fixed transitions at aware datetimes, each to a type written like
                               "first"; the footer applies after the last one
  b"..."                       the exact file content, for damaged or foreign files
"""

import struct


def zone_bytes(spec):
    if isinstance(spec, bytes):
        return spec
    if isinstance(spec, str):
        spec = {"footer": spec}
    transitions = spec.get("transitions", [])
    # Type 0 applies before the first transition, then each transition has its own type.
    types = [spec.get("first", (0, 0, "LMT")), *(kind for _, kind in transitions)]
    ttinfos = names = b""
    for offset, is_dst, name in types:
        ttinfos += struct.pack(">lBB", offset, is_dst, len(names))
        names += name.encode("ascii") + b"\0"
    times = [int(instant.timestamp()) for instant, _ in transitions]
    count = len(times)

    def header(timecnt, typecnt, charcnt):
        return struct.pack(">4sc15x6l", b"TZif", b"2", 0, 0, 0, timecnt, typecnt, charcnt)

    # Readers of version 2 skip the first block, which still needs one type and one character.
    first_block = header(0, 1, 1) + struct.pack(">lBB", 0, 0, 0) + b"\0"
    second_block = (header(count, len(types), len(names)) + struct.pack(f">{count}q", *times)
                    + bytes(range(1, count + 1)) + ttinfos + names)
    return first_block + second_block + b"\n" + spec["footer"].encode("ascii") + b"\n"


def write_zones(directory, zones):
    """Write {zone name: spec} as files under ``directory`` (a Path) and return it."""
    for name, spec in zones.items():
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(zone_bytes(spec))
    return directory
