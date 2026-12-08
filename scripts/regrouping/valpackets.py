"""Validation packets: trusted candidate rows, shown as the training row itself (input and both answers).

usage: python -I valpackets.py CATALOG_SQLITE CANDIDATE_DIR OUTDIR EXCLUDE_IDS_FILE N_SPLIT N_MERGE SEED

Samples rows of CANDIDATE_DIR/trusted.jsonl from papers not in EXCLUDE_IDS_FILE (the design sample) and writes
OUTDIR/<case>.md (input as the model sees it; answer A and answer B in random order), <case>.txt (paper text)
and <case>.json (rows and captions for checking quotes, and which answer is the correction).
"""
from __future__ import annotations

import json
import random
import sqlite3
import sys
from pathlib import Path


def show(answer):
    out = []
    for a in json.loads(answer)["analyses"]:
        pts = "; ".join(f"({p[0]}, {p[1]}, {p[2]})" for p in a["points"])
        out.append(f"- \"{a['name']}\": {pts}")
    return "\n".join(out)


def main(catalog, cdir, outdir, exclude, n_split, n_merge, seed):
    db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
    sync = {a: json.loads(s or "{}").get("path") for a, s in db.execute(
        "SELECT article_id, summary FROM artifacts WHERE stage='sync' AND status='ok'")}
    skip = set(open(exclude).read().split())
    rows = [json.loads(l) for l in open(Path(cdir) / "trusted.jsonl")]
    rows = [r for r in rows if r["article_id"] not in skip]
    rng = random.Random(int(seed))
    rng.shuffle(rows)
    picked = [r for r in rows if r["regroup"]["kinds"] == ["split"]][:int(n_split)] + \
             [r for r in rows if "merge" in r["regroup"]["kinds"]][:int(n_merge)]
    out = Path(outdir)
    out.mkdir(parents=True, exist_ok=True)
    index = []
    for i, r in enumerate(picked):
        case = f"V-{'-'.join(r['regroup']['kinds'])}-{i:02d}-{r['article_id']}"
        parsed = json.loads((Path(sync[r["article_id"]]) / "parse" / "parsed_paper.json").read_text())
        text = (Path(sync[r["article_id"]]) / parsed["text_path"]).read_text(errors="replace")
        answers = [("correction", r["target_json"]), ("table_model", r["regroup"]["before_json"])]
        rng.shuffle(answers)
        md = [f"# Case {case}", "", f"Paper text: `{case}.txt`", "", f"Table `{r['table_id']}`", "",
              f"Caption: {r['caption']}", "", f"Footer: {r['footer']}", "",
              "Table as the table model reads it (`|` separates cells; see FIX_BRIEF.md for `#`, `<N:`, `^N:`, `~`):",
              "", "```", r["table_serialised"], "```", ""]
        for label, (_, ans) in zip("AB", answers):
            md += [f"## Answer {label}", "", show(ans), ""]
        (out / f"{case}.md").write_text("\n".join(md))
        (out / f"{case}.txt").write_text(text)
        (out / f"{case}.json").write_text(json.dumps({
            "case": case, "stratum": "V-" + "-".join(r["regroup"]["kinds"]),
            "rows": r["table_serialised"].split("\n"), "captions": [r["caption"], r["footer"]],
            "answers": {lab: who for lab, (who, _) in zip("AB", answers)}}))
        index.append({"case": case, "article_id": r["article_id"]})
    (out / "index.json").write_text(json.dumps(index, indent=1))
    print(len(index))


if __name__ == "__main__":
    main(*sys.argv[1:8])
