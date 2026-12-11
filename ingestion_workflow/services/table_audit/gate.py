"""The mechanical gate in front of the auditor's fixes.

A "fixed" answer is accepted only if, against the serialised table the auditor read:
  1. every point the fix adds or changes has its x, y, z as three consecutive numbers of one table
     line, and its statistic and cluster size (when not null) on that same line; a point the
     candidate gave exactly as the fix does is not the fix's to prove (a cluster size printed in a
     banner row, or x, y, z packed in one cell, fails this check for the candidate too);
  2. no candidate point printed on the table is dropped, unless the fix reads that line again: a
     new point of the fix on the same line stands for one dropped point there (nu read a Brodmann
     area, a size or a statistic as a coordinate, one column off). It must be one the table's
     x/y/z columns print on that line when they print one there (`table.parse`: nspond_tables'
     coordinate blocks), else within `SHIFT_RANGE`;
  3. no value the candidate had (and the table prints on that point's line) is set to null.

Ported from the auditor bake-off (beast /data2/james/auditor-bakeoff-20261205/gate.py); rule 1
checks only the points the fix adds or changes, and rule 2 lets a line be read again, since
2026-12-09. Bump `GATE_VERSION` with any change to what it accepts.
"""

from __future__ import annotations

import collections
import json
import re
from typing import List, Optional

GATE_VERSION = "2026-12-11.nspond-tables-lines"

#: |x|, |y|, |z| (mm) a re-read point must lie within on a table with no x/y/z columns found: a
#: template brain's extent with 20 mm to spare (James, 2026-12-09), so a size, a voxel count or
#: a year read as a coordinate does not stand for a dropped point.
SHIFT_RANGE = (100.0, 140.0, 110.0)

# Every number on a line, in order: coordinates may share one cell ("-56, -64, 36", "[0,22,35]",
# "(48; 38; 19)"), values may carry footnote letters ("4.32a") or thousands separators ("5,353"),
# and p-values may be in E notation.
NUM = re.compile(r"(?<![\w.])[+\-−]?(?:\d{1,3}(?:,\d{3})+(?!\d)|\d+(?:\.\d+)?|\.\d+)"
                 r"(?:[eE][+\-−]?\d+)?")

#: Why `gate` refused a fix.
OFF_TABLE = "point not on the table"
DROPPED = "dropped a printed point"
NULLED = "nulled a printed value"


def line_numbers(text: str) -> List[float]:
    """Every number in `text` (a cell, or a row's cells joined), in order."""
    out = []
    for m in NUM.finditer(text.replace("−", "-")):
        try:
            out.append(float(m.group(0).replace(",", "")))
        except ValueError:
            continue
    return out


def table_lines(table: str) -> List[List[float]]:
    """Each row's numbers, cell by cell, as `table.parse` (nspond_tables) reads the rows."""
    from .table import parse

    return [[n for p in row if not p.cell.is_filler for n in line_numbers(p.cell.text)]
            for row in parse(table).rows]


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


def _columns(table: str):
    """{line index: the points the table's coordinate blocks print on that line}, for the lines
    that print one (`table.parse`). A line they print none on (a data row marked as header, a row
    the blocks leave empty or a second block nspond_tables missed fills) is held to `SHIFT_RANGE`:
    of 59 fixes the 2026-12-11 reader refused, 7ce6mvkbeo5j, bei7gwd432ba and e4l2fkqeddpd were
    such."""
    from nspond_tables.read import block_points

    from .table import parse

    t = parse(table)
    body = {r[0].row: r for r in t.body}
    out = {}
    for i, row in enumerate(t.rows):
        if row[0].row in body:
            keys = {_key(p) for b in t.blocks for p in block_points(body[row[0].row], b)}
            if keys:
                out[i] = keys
    return out


def _rereadings(table, lines, pred, cand):
    """{line index: the fix's new points on it} that may stand for candidate points the fix drops
    on that line (rule 2): not a point the candidate has, one the x/y/z columns print on that line
    when they print one there, else within `SHIFT_RANGE`."""
    given = {_key(p) for p in cand if None not in p[:3]}
    columns = _columns(table)
    out = collections.defaultdict(list)
    for q in pred:
        if None in q[:3] or _key(q) in given:
            continue
        line = point_line(lines, q)
        if line is None:
            continue
        if line in columns:
            if _key(q) not in columns[line]:
                continue
        elif any(abs(float(v)) > bound for v, bound in zip(q[:3], SHIFT_RANGE)):
            continue
        out[line].append(_key(q))
    return out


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
    spare = None
    for p in cand:
        line = point_line(lines, p)
        if line is not None:
            if left[_key(p)] == 0:
                if spare is None:
                    spare = _rereadings(table, lines, pred, cand)
                if spare.get(line):  # the fix read this line again: one new point for this one
                    spare[line].pop()
                    continue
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
