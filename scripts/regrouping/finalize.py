"""The candidate set: trusted rows that are not v23 training rows and not benchmark papers.

usage: python -I finalize.py CATALOG_SQLITE WORKDIR V23_DATASET_DIR BENCH_DIR

Reads WORKDIR/candidates/trusted.jsonl and writes WORKDIR/candidate-set/:
- `record_regroup.jsonl`: the training rows, in the v23 dataset's fields only (`origin` "record-regroup");
- `record_regroup_provenance.jsonl`: per row, the fixes, the checks and the table model's own answer;
- `held_out.jsonl`: the trusted rows whose table is already a v23 training row (its curated target and the
  record's correction disagree; left for review, not added) and those of benchmark papers (never trained on);
- `counts.json`.
"""
from __future__ import annotations

import glob
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path

FIELDS = ("article_id", "source", "table_id", "title", "abstract", "caption", "footer", "coordinate_space",
          "table_serialised", "n_analyses", "target_json", "origin", "kind")


def main(catalog, work, dataset, bench):
    work = Path(work)
    train = set()
    for f in ("curated.jsonl", "real_positive.jsonl", "real_negative.jsonl"):
        for line in open(Path(dataset) / f):
            r = json.loads(line)
            train.add((r["article_id"], r["table_id"]))
    pmids = set()
    for f in glob.glob(f"{bench}/req_*.jsonl"):
        for line in open(f):
            pmids.add(str(json.loads(line).get("pmid")))
    db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
    bench_articles = {a for v, a in db.execute("SELECT value, article_id FROM aliases WHERE kind='pmid'")
                      if v in pmids}
    out = work / "candidate-set"
    out.mkdir(exist_ok=True)
    tally = Counter()
    with open(out / "record_regroup.jsonl", "w") as rows, \
            open(out / "record_regroup_provenance.jsonl", "w") as prov, open(out / "held_out.jsonl", "w") as held:
        for line in open(work / "candidates" / "trusted.jsonl"):
            r = json.loads(line)
            key = (r["article_id"], r["table_id"])
            why = "benchmark paper" if r["article_id"] in bench_articles else (
                "already a v23 training row" if key in train else None)
            if why:
                tally[f"held out: {why}"] += 1
                held.write(json.dumps({"why": why, **r}, ensure_ascii=False) + "\n")
                continue
            kinds = "+".join(r["regroup"]["kinds"])
            tally[f"rows {kinds}"] += 1
            before = json.loads(r["regroup"]["before_json"])["analyses"]
            after = json.loads(r["target_json"])["analyses"]
            tally["analyses before"] += len(before)
            tally["analyses after"] += len(after)
            tally["points"] += sum(len(a["points"]) for a in after)
            rows.write(json.dumps({k: r[k] for k in FIELDS}, ensure_ascii=False) + "\n")
            prov.write(json.dumps({"article_id": r["article_id"], "table_id": r["table_id"], **r["regroup"]},
                                  ensure_ascii=False) + "\n")
    tally["benchmark articles"] = len(bench_articles)
    (out / "counts.json").write_text(json.dumps(dict(sorted(tally.items())), indent=1))
    print(json.dumps(dict(sorted(tally.items())), indent=1))


if __name__ == "__main__":
    main(*sys.argv[1:5])
