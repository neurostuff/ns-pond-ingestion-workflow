"""Which tables the auditor reads: those with a smell, ranked by a naive-Bayes score.

A table has a smell when any of `flags.flags` is set. Its score is the sum, over every flag
and shape, of the smoothed log-likelihood ratio of an error for the feature's value, fit on the
audit eval sets (eval.jsonl and eval_v2.jsonl: v23 answers before and after the training-target
fix round). Naive Bayes beat logistic regression at a 30k cut in the bake-off
(compare_rankers.py). `scripts/fit_audit_selector.py` writes `selector.json`.
"""

from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Mapping, Optional, Tuple

from . import flags as smells

WEIGHTS = Path(__file__).with_name("selector.json")


@lru_cache(maxsize=1)
def _model() -> Tuple[List[str], List[Tuple[float, float]], str, frozenset]:
    raw = WEIGHTS.read_bytes()
    fit = json.loads(raw)
    return (fit["features"], [tuple(w) for w in fit["weights"]],
            hashlib.sha256(raw).hexdigest()[:16], frozenset(fit["flags"]))


def selector_version() -> str:
    """What decides selection, for the audit stage's fingerprint: the weights file's digest."""
    return _model()[2]


def features(item: Mapping) -> Dict[str, bool]:
    """Every flag and shape of one table (`item`: table_serialised, caption, footer, candidate)."""
    return {**smells.flags(item), **smells.shapes(item)}


def score(found: Mapping[str, bool]) -> float:
    names, weights, _, _ = _model()
    return sum(a if found.get(k) else b for k, (a, b) in zip(names, weights))


def smelly(found: Mapping[str, bool]) -> List[str]:
    """The flags (answer against table) that are set; shapes alone are not a smell."""
    output = _model()[3]
    return [k for k, v in found.items() if v and k in output]


def chosen(found: Mapping[str, bool], min_score: Optional[float]) -> bool:
    """Whether the auditor reads this table: some smell, and a score at `min_score` or above."""
    return bool(smelly(found)) and (min_score is None or score(found) >= min_score)
