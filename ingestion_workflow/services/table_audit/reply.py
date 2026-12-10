"""Reading the auditor's reply: the last JSON object in it that has a "verdict".

From the auditor bake-off's score.py. With no such object, a reply cut off at the token limit
(any JSON in it is a draft from the reasoning), or a verdict other than "fixed", the
candidate stands.
"""

from __future__ import annotations

import json
from typing import Any, Optional, Tuple

_DEC = json.JSONDecoder()


def final_object(text: str) -> Optional[dict]:
    """The last JSON object in `text` that has a "verdict" key, else None."""
    for i in range(len(text) - 1, -1, -1):
        if text[i] != "{":
            continue
        try:
            obj, _ = _DEC.raw_decode(text, i)
        except ValueError:
            continue
        if isinstance(obj, dict) and "verdict" in obj:
            return obj
    return None


def as_target(value: Any) -> str:
    """An answer object's JSON; ValueError when `value` is not one."""
    if isinstance(value, str):
        value = json.loads(value)
    if not isinstance(value, dict) or not isinstance(value.get("analyses"), list):
        raise ValueError("not an answer object")
    return json.dumps(value)


def canon(target_json: str) -> Tuple:
    """(space, sorted analyses of sorted point tuples): names and order ignored."""
    t = json.loads(target_json)

    def r(v, d):
        if v is None:
            return None
        try:
            return round(float(v), d)
        except (TypeError, ValueError):
            return str(v)

    def pt(p):
        if not isinstance(p, (list, tuple)):
            return ("malformed point", repr(p))
        x, y, z, st, sv, cs = (list(p) + [None] * 6)[:6]
        return (r(x, 1), r(y, 1), r(z, 1), st, r(sv, 3), r(cs, 1))

    groups = sorted((tuple(sorted((pt(p) for p in a.get("points") or []), key=repr))
                     for a in t.get("analyses") or []), key=repr)
    return (t.get("space"), tuple(groups))
