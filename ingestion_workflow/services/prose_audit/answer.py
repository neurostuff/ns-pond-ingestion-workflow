"""A prose passage's analyses as the auditor reads them, and a fixed answer as analyses again.

The auditor reads and writes the table audit's compact answer (`table_audit.answer`):
`{"space", "analyses": [{"name", "measure", "points": [[x, y, z, stat_type, stat, size]]}]}`.
A prose passage stores the prose model's answer cleaned (`prose_coordinates.clean_answer`):
points as `{x, y, z, statistic, value, cluster_size}`. `candidate` turns the one into the other;
`analyses` turns a fixed answer back and cleans it the way the prose stage cleans its model's.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List

_SPACES = ("MNI", "TAL")


def _plain(value: Any) -> Any:
    """An integral float as the int the passage printed (`-42.0` is `-42`)."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def candidate(passage: Dict[str, Any]) -> str:
    """A stored prose passage's analyses as the compact answer."""
    space = passage.get("space")
    return json.dumps({
        "space": space if space in _SPACES else None,
        "analyses": [{"name": a.get("name") or "", "measure": a.get("measure"),
                      "points": [[_plain(p.get("x")), _plain(p.get("y")), _plain(p.get("z")),
                                  p.get("statistic"), _plain(p.get("value")),
                                  _plain(p.get("cluster_size"))]
                                 for p in a.get("points") or []]}
                     for a in passage.get("analyses") or []]})


def analyses(fixed: str, passage_text: str) -> Dict[str, Any]:
    """A fixed answer as the prose stage stores a passage's reading: `clean_answer`'s
    {space, analyses, omitted}."""
    from ingestion_workflow.clients.prose_coordinates import clean_answer

    answer = json.loads(fixed)
    raw: List[Dict[str, Any]] = []
    for a in answer.get("analyses") or []:
        points = []
        for p in a.get("points") or []:
            x, y, z, kind, value, size = (list(p) + [None] * 6)[:6]
            points.append({"x": x, "y": y, "z": z, "statistic": kind, "value": value,
                           "cluster_size": size})
        raw.append({"name": a.get("name"), "measure": a.get("measure"), "points": points})
    return clean_answer({"space": answer.get("space"), "analyses": raw}, passage_text)
