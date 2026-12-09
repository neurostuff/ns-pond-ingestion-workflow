"""The mechanical gate in front of the auditor's fixes.

A "fixed" answer is accepted only if, against the serialised table the auditor read:
  1. every point the fix adds or changes has its x, y, z as three consecutive numbers of one table
     line, and its statistic and cluster size (when not null) on that same line; a point the
     candidate gave exactly as the fix does is not the fix's to prove (a cluster size printed in a
     banner row, or x, y, z packed in one cell, fails this check for the candidate too);
  2. no candidate point printed on the table is dropped;
  3. no value the candidate had (and the table prints on that point's line) is set to null.

Ported from the auditor bake-off (beast /data2/james/auditor-bakeoff-20261205/gate.py); rule 1
checks only the points the fix adds or changes since 2026-12-09. Bump `GATE_VERSION` with any
change to what it accepts.
"""

from __future__ import annotations

import collections
import json
import re
from typing import List, Optional

GATE_VERSION = "2026-12-09.changed-points"

# Every number on a line, in order: coordinates may share one cell ("-56, -64, 36", "[0,22,35]",
# "(48; 38; 19)"), values may carry footnote letters ("4.32a") or thousands separators ("5,353"),
# and p-values may be in E notation.
NUM = re.compile(r"(?<![\w.])[+\-−]?(?:\d{1,3}(?:,\d{3})+(?!\d)|\d+(?:\.\d+)?|\.\d+)"
                 r"(?:[eE][+\-−]?\d+)?")
MARKUP = re.compile(r"(?:^|(?<=\|))\s*#?(?:\^\d+:|<\d+:)")

#: Why `gate` refused a fix.
OFF_TABLE = "point not on the table"
DROPPED = "dropped a printed point"
NULLED = "nulled a printed value"


def line_numbers(line: str) -> List[float]:
    text = MARKUP.sub(" ", line).replace("−", "-")
    out = []
    for m in NUM.finditer(text):
        try:
            out.append(float(m.group(0).replace(",", "")))
        except ValueError:
            continue
    return out


def table_lines(table: str) -> List[List[float]]:
    return [line_numbers(line) for line in table.splitlines()]


def close(a, b) -> bool:
    if a is None or b is None:
        return False
    a, b = float(a), float(b)
    return abs(a - b) <= 1e-6 + 1e-6 * max(abs(a), abs(b))


def _number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def point_line(lines, p) -> Optional[int]:
    """Index of a line where p's x, y, z are consecutive, its statistic and size on it too."""
    if not isinstance(p, (list, tuple)) or len(p) < 3:
        return None
    try:
        x, y, z = (float(v) for v in p[:3])
    except (TypeError, ValueError):
        return None
    for i, vals in enumerate(lines):
        for j in range(len(vals) - 2):
            if close(vals[j], x) and close(vals[j + 1], y) and close(vals[j + 2], z):
                ok = all(v is None or (_number(v) and any(close(v, r) for r in vals))
                         for v in (p[4] if len(p) > 4 else None, p[5] if len(p) > 5 else None))
                if ok:
                    return i
    return None


def _key(p):
    return tuple(round(float(v), 1) for v in p[:3])


def _same(p):
    """A point as compared with the candidate's: every field, numbers as floats."""
    if not isinstance(p, (list, tuple)):
        return (repr(p),)
    return tuple(float(v) if _number(v) else v for v in p)


def gate(table: str, candidate: str, fixed: str) -> Optional[str]:
    """None when `fixed` (an answer object's JSON) may replace `candidate`, else why not."""
    lines = table_lines(table)
    pred = [p for a in json.loads(fixed)["analyses"] for p in a.get("points") or []]
    cand = [p for a in json.loads(candidate)["analyses"] for p in a.get("points") or []]
    # Rule 1 holds for the points the fix adds or changes; one the candidate gave as it is
    # stands on what the candidate was read from.
    given = collections.Counter(_same(p) for p in cand)
    for p in pred:
        if given[_same(p)]:
            given[_same(p)] -= 1
            continue
        if point_line(lines, p) is None:
            return OFF_TABLE
    pred = [p for p in pred if isinstance(p, (list, tuple)) and len(p) >= 3]
    cand = [p for p in cand if isinstance(p, (list, tuple)) and len(p) >= 3]
    left = collections.Counter(_key(p) for p in pred if None not in p[:3])
    for p in cand:
        if point_line(lines, p) is not None:
            if left[_key(p)] == 0:
                return DROPPED
            left[_key(p)] -= 1
    by_xyz = collections.defaultdict(list)
    for p in pred:
        by_xyz[_key(p)].append(p)
    for p in cand:
        if point_line(lines, p) is None:
            continue
        for field in (4, 5):
            if len(p) > field and p[field] is not None and by_xyz.get(_key(p)) and \
                    all(len(q) > field and q[field] is None for q in by_xyz[_key(p)]):
                return NULLED
    return None
