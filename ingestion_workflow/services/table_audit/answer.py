"""An analyses collection as the extractor's answer, and an answer as a collection again.

The auditor reads and writes the extractor's compact answer (`nuextract_payload`):
`{"space", "analyses": [{"name", "measure", "points": [[x, y, z, stat_type, stat, size]]}]}`.
The stored collection is that answer after `CreateAnalysesService._build_collection`, which
splits an analysis holding both signs into an original and an inverse half (`split_by_sign`,
the inverse half's statistics negated). `candidate` undoes the split, so the auditor sees the
statistics as printed; `collection` builds a fixed answer the way an extractor answer is built,
so the split, sub-peak flags and space rules are applied to it the same way.
"""

from __future__ import annotations

import collections
import json
from typing import Any, Dict, List, Optional

from ingestion_workflow.models import AnalysisCollection, ExtractedTable
from ingestion_workflow.services.nuextract_payload import parse_payload

_SPACES = ("MNI", "TAL")


def _plain(value: Any) -> Any:
    """An integral float as the int the extractor printed (`-42.0` is `-42`)."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    return value


def _point(coordinate: Dict[str, Any], negate: bool = False) -> List[Any]:
    value = coordinate.get("statistic_value")
    if negate and isinstance(value, (int, float)) and not isinstance(value, bool):
        value = -value
    return [_plain(coordinate.get("x")), _plain(coordinate.get("y")),
            _plain(coordinate.get("z")), coordinate.get("statistic_type"), _plain(value),
            _plain(coordinate.get("cluster_size"))]


def candidate(collection: Dict[str, Any]) -> str:
    """The stored collection (a `to_dict`) as the extractor's answer, sign splits undone."""
    analyses: List[Dict[str, Any]] = []
    originals: Dict[int, Dict[str, Any]] = {}
    for position, analysis in enumerate(collection.get("analyses") or []):
        coordinates = analysis.get("coordinates") or []
        split = (analysis.get("metadata") or {}).get("split") or {}
        if split.get("half") == "inverse" and split.get("original_index") in originals:
            originals[split["original_index"]]["points"].extend(
                _point(c, negate=True) for c in coordinates)
            continue
        measures = {c.get("cluster_measure") for c in coordinates if c.get("cluster_measure")}
        entry = {"name": analysis.get("name") or "",
                 "measure": measures.pop() if len(measures) == 1 else None,
                 "points": [_point(c) for c in coordinates]}
        analyses.append(entry)
        if split.get("half") == "original":
            originals[split.get("index", position)] = entry
    # The extractor's space is on its points: the collection's is the extraction's own reading
    # of the table when it has one (`_build_collection`), which wins over the answer's.
    spaces = collections.Counter(c.get("space") for a in collection.get("analyses") or []
                                 for c in a.get("coordinates") or [])
    space = spaces.most_common(1)[0][0] if spaces else collection.get("coordinate_space")
    return json.dumps({"space": space if space in _SPACES else None, "analyses": analyses})


def collection(fixed: str, table: ExtractedTable, stored: Dict[str, Any], identifier,
               table_key: str, builder) -> AnalysisCollection:
    """The collection a fixed answer makes for `table`, built as `analyses` builds one.

    `stored` is the collection it replaces, for the slug and sanitised table id it was
    filed under; `builder` a `CreateAnalysesService` (`without_client`)."""
    parsed, space = parse_payload(fixed)
    slug = str(stored.get("slug") or "")
    article_slug = slug.rsplit("::", 1)[0] if "::" in slug else slug
    first = next(iter(stored.get("analyses") or []), {})
    sanitized: Optional[str] = (first.get("metadata") or {}).get("sanitized_table_id")
    if not sanitized:
        sanitized = slug.rsplit("::", 1)[-1] if "::" in slug else table_key
    return builder._build_collection(parsed, table, identifier, sanitized, table_key,
                                     article_slug, model_space=space)
