"""Measure the prose audit's smells (`services/prose_audit/smells.py`) before choosing its rules.

  pilot   On a prose audit pilot's records (one JSON row per article: article_id, records),
          each smell's selection rate and its recall of the accepted and the rejected fixes,
          then the rule set `smells.SELECTING` and a greedy pick of smells by recall.
  sample  On a seeded sample of articles with prose analyses in a catalog, the share of
          passages `smells.SELECTING` chooses, projected to every passage holding an analysis.

Reads catalogs read-only (`mode=ro`) and blobs directly; writes nothing but `--out`.

  python -I scripts/audit/measure_prose_smells.py pilot --catalog C --records record.jsonl
  python -I scripts/audit/measure_prose_smells.py sample --catalog C --n 2000 --seed 20261209

Each passage's item is built as `ProseAuditStage._prepare` builds it: the passage, its heading,
the text around it (`context.around` over the passages' text) and `answer.candidate`.
"""

from __future__ import annotations

import argparse
import collections
import gzip
import hashlib
import json
import random
import sqlite3
import sys
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple


def _open(catalog: str) -> sqlite3.Connection:
    return sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)


def _blob(root: Path, h: str) -> Any:
    with gzip.open(root / "blobs" / h[:2] / f"{h}.json.gz") as f:
        return json.loads(f.read())


def _artifact(db, article_id: str, stage: str) -> Optional[Tuple[str, str, str]]:
    return db.execute("select status, fingerprint, blob from artifacts where article_id=? and "
                      "stage=? and source=''", (article_id, stage)).fetchone()


def _text(db, root: Path, text_root: Path, article_id: str, prose: Dict[str, Any]) -> str:
    """The text the prose's spans index, or "" when it is gone or changed (as the stage)."""
    found = _artifact(db, article_id, "passages")
    if not found or found[0] != "ok" or not found[2]:
        return ""
    payload = _blob(root, found[2])
    if payload.get("text_sha256") != prose.get("text_sha256"):
        return ""
    path = Path(payload.get("full_text_path") or "")
    if not path.is_absolute():
        path = text_root / path
    if not path.is_file():
        return ""
    text = path.read_bytes().decode("utf-8")
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    return text if digest == payload["text_sha256"] else ""


def items(db, root: Path, text_root: Path, article_id: str) -> Iterator[Tuple[int, Dict]]:
    """(index, item) for each passage of the article's prose that holds an analysis."""
    from ingestion_workflow.services.prose_audit import answer, context

    found = _artifact(db, article_id, "prose")
    if not found or found[0] != "ok" or not found[2]:
        return
    prose = _blob(root, found[2])
    text = _text(db, root, text_root, article_id, prose)
    for index, stored in enumerate(prose.get("passages") or []):
        if not stored.get("analyses"):
            continue
        span = stored.get("span")
        before, after = context.around(text, span) if text and span else ("", "")
        yield index, {"heading": stored.get("heading") or "", "passage": stored.get("text") or "",
                      "before": before, "after": after, "candidate": answer.candidate(stored)}


def pilot(args) -> Dict[str, Any]:
    from ingestion_workflow.services.prose_audit import smells

    db = _open(args.catalog)
    root = Path(args.catalog).parent
    rows = []
    for line in open(args.records):
        r = json.loads(line)
        by_index = dict(items(db, root, Path(args.text_root), r["article_id"]))
        for key, record in (r.get("records") or {}).items():
            item = by_index.get(int(key))
            if item is None:
                print(f"missing passage {r['article_id']} {key}", file=sys.stderr)
                continue
            rows.append({"article_id": r["article_id"], "index": int(key),
                         "outcome": record["outcome"], "smells": smells.smells(item)})
    n = len(rows)
    by = collections.Counter(r["outcome"] for r in rows)
    acc = [r for r in rows if r["outcome"] == "accepted"]
    rej = [r for r in rows if r["outcome"] == "rejected"]

    def stats(test) -> Dict[str, Any]:
        sel = [r for r in rows if test(r["smells"])]
        return {"selected": len(sel), "rate": round(len(sel) / n, 3),
                "accepted": sum(test(r["smells"]) for r in acc),
                "rejected": sum(test(r["smells"]) for r in rej)}

    per = {name: stats(lambda s, name=name: name in s) for name in smells.ALL}
    # Greedy: add the smell that catches the most accepted fixes not yet caught, per passage read.
    picked, greedy = [], []
    left = [r for r in acc]
    while left:
        def gain(name):
            caught = sum(name in r["smells"] for r in left)
            cost = stats(lambda s: any(x in s for x in picked + [name]))["selected"]
            return (caught, -cost)
        best = max((x for x in smells.ALL if x not in picked), key=gain)
        if gain(best)[0] == 0:
            break
        picked.append(best)
        left = [r for r in left if best not in r["smells"]]
        greedy.append({"add": best, **stats(lambda s: any(x in s for x in picked))})
    chosen = stats(lambda s: smells.chosen(s))
    missed = [(r["article_id"], r["index"]) for r in acc if not smells.chosen(r["smells"])]
    out = {"passages": n, "outcomes": dict(by), "per_smell": per, "greedy": greedy,
           "selecting": sorted(smells.SELECTING), "chosen": chosen, "missed_accepted": missed,
           "rows": rows}
    return out


def sample(args) -> Dict[str, Any]:
    from ingestion_workflow.services.prose_audit import smells

    db = _open(args.catalog)
    root = Path(args.catalog).parent
    ids = sorted(r[0] for r in db.execute(
        "select article_id from artifacts where stage='prose' and source='' and status='ok' "
        "and coalesce(json_extract(summary, '$.analyses'), 0) > 0"))
    picked = random.Random(args.seed).sample(ids, min(args.n, len(ids)))
    passages = chosen = no_text = 0
    per = collections.Counter()
    for article_id in picked:
        for _, item in items(db, root, Path(args.text_root), article_id):
            passages += 1
            no_text += not (item["before"] or item["after"])
            found = smells.smells(item)
            per.update(found)
            chosen += smells.chosen(found)
    rate = chosen / passages if passages else 0.0
    return {"articles_with_prose_analyses": len(ids), "sampled": len(picked), "seed": args.seed,
            "passages": passages, "passages_without_text": no_text, "chosen": chosen,
            "rate": round(rate, 4), "per_smell": {k: per[k] for k in smells.ALL},
            "projected": {"passages": args.total_passages,
                          "chosen": round(rate * args.total_passages)}}


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    sub = parser.add_subparsers(dest="mode", required=True)
    for name in ("pilot", "sample"):
        p = sub.add_parser(name)
        p.add_argument("--catalog", required=True, help="catalog.sqlite (opened read-only)")
        p.add_argument("--text-root", default="/data/alejandro/projects/ns-pond",
                       help="what relative full_text_paths are relative to")
        p.add_argument("--out", help="write the full result here as JSON")
    sub.choices["pilot"].add_argument("--records", required=True)
    sub.choices["sample"].add_argument("--n", type=int, default=2000)
    sub.choices["sample"].add_argument("--seed", type=int, default=20261209)
    sub.choices["sample"].add_argument("--total-passages", type=int, default=91655)
    args = parser.parse_args(argv)
    result = pilot(args) if args.mode == "pilot" else sample(args)
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=1))
    print(json.dumps({k: v for k, v in result.items() if k != "rows"}, indent=1))


if __name__ == "__main__":
    main()
