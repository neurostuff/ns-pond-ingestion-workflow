"""The mechanical gate in front of the auditor's fixes of a prose passage's answer.

A "fixed" answer is accepted only if, against the passage the auditor read:
  1. it leaves the passage a point when the answer it replaces had one (`EMPTIES`);
  2. every point's x, y, z are printed in the passage, in that order and with those signs
     (`coordinate_text`, the matcher the parse places prose points with; a "±" before x prints
     both signs of x), and its statistic and cluster size (when not null) are numbers the
     passage prints;
  3. no point of the answer printed in the passage is dropped, unless it is printed as a size
     ("3 × 3 × 3", "64x64x32"), which is never a coordinate;
  4. no value the answer had, on a point the passage prints, is set to null.

The table gate's rules (`table_audit.gate`), with the passage in place of a table line. Bump
`GATE_VERSION` with any change to what it accepts.
"""

from __future__ import annotations

import collections
import json
import re
from typing import List, Optional, Sequence

from ingestion_workflow.services import coordinate_text
from ingestion_workflow.services.table_audit.gate import DROPPED, NULLED, close, line_numbers

GATE_VERSION = "2026-12-09"

#: Why `gate` refused a fix.
EMPTIES = "would empty the passage"
OFF_PASSAGE = "point not printed in the passage"
VALUE_OFF_PASSAGE = "statistic or size not printed in the passage"

#: Between the numbers of a size: "3 × 3 × 3", "3*3*3", "64x64".
SIZE_JOIN = re.compile(r"\d\s*[×xX*]\s*[+\-−]?\d")


def _xyz(p) -> Optional[tuple]:
    if not isinstance(p, (list, tuple)) or len(p) < 3:
        return None
    try:
        return tuple(float(v) for v in p[:3])
    except (TypeError, ValueError):
        return None


def spans(xyz: Sequence[float], text: str) -> List[tuple]:
    """Where `text` prints x, y, z with these signs; a negative x also where "±" prints it."""
    found = coordinate_text.find_all(tuple(xyz), text)
    if not found and xyz[0] < 0:
        found = [(a, b) for a, b in coordinate_text.find_all((-xyz[0], xyz[1], xyz[2]), text)
                 if "±" in text[max(0, a - 2):a + 1]]
    return found


def size_like(xyz: Sequence[float], text: str) -> bool:
    """Every place the passage prints this triple is a size, not a position."""
    found = spans(xyz, text)
    return bool(found) and all(SIZE_JOIN.search(text[a:b]) for a, b in found)


def _number(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def _key(xyz) -> tuple:
    return tuple(round(v, 1) for v in xyz)


def gate(passage: str, candidate: str, fixed: str) -> Optional[str]:
    """None when `fixed` (an answer object's JSON) may replace `candidate` for `passage`, else
    why not."""
    pred = [p for a in json.loads(fixed)["analyses"] for p in a.get("points") or []]
    cand = [p for a in json.loads(candidate)["analyses"] for p in a.get("points") or []]
    if cand and not pred:
        return EMPTIES
    numbers = line_numbers(passage)
    for p in pred:
        xyz = _xyz(p)
        if xyz is None or not spans(xyz, passage):
            return OFF_PASSAGE
        for v in (p[4] if len(p) > 4 else None, p[5] if len(p) > 5 else None):
            if v is not None and not (_number(v) and any(close(v, n) for n in numbers)):
                return VALUE_OFF_PASSAGE
    left = collections.Counter(_key(_xyz(p)) for p in pred)
    by_xyz = collections.defaultdict(list)
    for p in pred:
        by_xyz[_key(_xyz(p))].append(p)
    for p in cand:
        xyz = _xyz(p)
        if xyz is None or not spans(xyz, passage):
            continue  # printed only with other signs, or not at all: the fix may drop it
        if left[_key(xyz)] == 0:
            if size_like(xyz, passage):
                continue
            return DROPPED
        left[_key(xyz)] -= 1
        for field in (4, 5):
            if len(p) > field and p[field] is not None and all(
                    len(q) <= field or q[field] is None for q in by_xyz[_key(xyz)]):
                return NULLED
    return None
