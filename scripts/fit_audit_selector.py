"""Fit the audit selector's naive-Bayes weights and write them beside it.

usage: python -I scripts/fit_audit_selector.py EVAL.jsonl [EVAL.jsonl ...]

Each EVAL line is an audit eval item (table_serialised, caption, footer, candidate, kind
"error" or "clean"), as the auditor bake-off built them (beast
/data2/james/auditor-bakeoff-20261205/eval.jsonl and eval_v2.jsonl). Writes
ingestion_workflow/services/table_audit/selector.json: every feature (flags then shapes), its
weight when set and when not set, the flag names, and the digests of the files it was fit on.
Same fit as the bake-off's audit_select.py.
"""

from __future__ import annotations

import hashlib
import json
import math
import sys
from pathlib import Path

from ingestion_workflow.services.table_audit import flags as smells
from ingestion_workflow.services.table_audit.selector import WEIGHTS


def fit(X, y):
    """Smoothed log-likelihood ratio per feature: (weight when set, weight when not set)."""
    pos = [x for x, t in zip(X, y) if t]
    neg = [x for x, t in zip(X, y) if not t]
    w = []
    for j in range(len(X[0])):
        pe = (sum(x[j] for x in pos) + 1) / (len(pos) + 2)
        po = (sum(x[j] for x in neg) + 1) / (len(neg) + 2)
        w.append([math.log(pe / po), math.log((1 - pe) / (1 - po))])
    return w


def main() -> None:
    paths = [Path(p) for p in sys.argv[1:]]
    items = [json.loads(line) for path in paths for line in open(path)]
    rows = [(smells.flags(it), smells.shapes(it), it["kind"] == "error") for it in items]
    flag_names, shape_names = list(rows[0][0]), list(rows[0][1])
    names = flag_names + shape_names
    X = [[float({**f, **s}[k]) for k in names] for f, s, _ in rows]
    y = [float(e) for _, _, e in rows]
    out = {
        "features": names,
        "weights": [[round(a, 6), round(b, 6)] for a, b in fit(X, y)],
        "flags": flag_names,
        "fit_on": {p.name: hashlib.sha256(p.read_bytes()).hexdigest()[:16] for p in paths},
        "items": len(items),
        "errors": int(sum(y)),
    }
    WEIGHTS.write_text(json.dumps(out, indent=1) + "\n")
    print(f"wrote {WEIGHTS}: {len(names)} features from {len(items)} items ({int(sum(y))} errors)")


if __name__ == "__main__":
    main()
