"""What the auditor reads beside a prose passage.

- the text just before and after the passage (up to `MAX_AROUND` characters each side, cut at
  a sentence or line end), which often names the contrast, group or seed a passage's peaks
  belong to;
- the methods sentences on seeds, ROIs or the side of the task (`table_audit.context.methods`);
- optionally (`audit_prose_record`), the analyses the paper's 27B record lists under the names
  the passage's analyses have: the record was made from an earlier parse of this text, whose
  prose analyses it names as the prose model named them.
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

#: Part of the prose audit's fingerprint: what is read beside a passage.
CONTEXT_VERSION = "2026-12-09"

#: Most characters of text read on each side of the passage.
MAX_AROUND = 1200

#: Where a cut-off side may start or end: a line break, or a sentence's end.
_BREAK = re.compile(r"\n|(?<=[.!?])\s+")


def around(text: str, span: Sequence[int]) -> Tuple[str, str]:
    """(the text before the passage, the text after it), each at most `MAX_AROUND`
    characters, cut at a break so neither begins or ends mid-sentence, spaces collapsed."""
    a, b = span[0], span[1]
    before = text[max(0, a - MAX_AROUND):a]
    if a > MAX_AROUND:
        found = _BREAK.search(before)
        before = before[found.end():] if found else ""
    after = text[b:b + MAX_AROUND]
    if b + MAX_AROUND < len(text):
        ends = list(_BREAK.finditer(after))
        after = after[:ends[-1].start()] if ends else ""
    return " ".join(before.split()), " ".join(after.split())


def _value(field: Any) -> Any:
    return field.get("value") if isinstance(field, dict) else field


def record_analyses(record: Optional[Dict[str, Any]], names: Sequence[str]) -> List[str]:
    """What the 27B record says of the analyses named `names` (the passage's), one line each
    (`table_audit.context.record_lines`): its analyses whose name is one of them, as
    `study_schema.keys.normalize_name` compares names."""
    from study_schema.keys import normalize_name

    from ingestion_workflow.services.table_audit.context import record_lines

    if not record:
        return []
    wanted = {normalize_name(n) for n in names if (n or "").strip()}
    mine = [a for a in record.get("analyses") or []
            if normalize_name(str(_value(a.get("name")) or "")) in wanted]
    return record_lines(mine)


def user_context(before: str, after: str, method: Sequence[str],
                 record: Optional[Sequence[str]]) -> str:
    """The context block of a passage's user message; `record` None leaves the record's
    section out (`audit_prose_record` off)."""
    def section(title: str, lines: Sequence[str]) -> List[str]:
        return [f"{title}:", *([f"- {line}" for line in lines] or ["(none found)"]), ""]

    return "\n".join([
        "Text before the passage:", before or "(none)", "",
        "Text after the passage:", after or "(none)", "",
        *section("Methods sentences on seeds, ROIs or the side of the task", method),
        *(section("Analyses another model's reading of the paper lists under these names",
                  record) if record is not None else []),
    ])
