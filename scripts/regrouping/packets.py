"""Judging packets for a stratified sample of the record's regroupings.

usage: python -I packets.py CATALOG_SQLITE OUTDIR N_PER_STRATUM_JSON SEED

Reads OUTDIR/census.jsonl, OUTDIR/undersplit.jsonl and OUTDIR/oversplit.jsonl (classify.py). For each sampled
case writes OUTDIR/packets/<case>.md (what a judge reads), <case>.json (the same material, for checking quotes)
and <case>.txt (the paper's text).

Strata: U-P undersplit partitioned in contiguous row runs, U-S undersplit shared, U-M undersplit mixed (all
table sets), O-S oversplit within one table, O-X oversplit across tables.
"""
from __future__ import annotations

import json
import random
import re
import sqlite3
import sys
from pathlib import Path

MAX_ROWS = 70


def triple(p):
    return tuple(round(float(v)) for v in p[:3])


def stratum(kind, c):
    if kind == "under":
        if c["origin"] != "table":
            return None
        if c["shape"] == "partitioned":
            return "U-P" if c["row_runs"] else None
        return {"shared": "U-S", "mixed": "U-M"}[c["shape"]]
    return {"same_table": "O-S", "cross_table": "O-X"}.get(c["shape"])


def main(catalog, outdir, per, seed):
    out = Path(outdir)
    per = json.loads(per)
    db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
    sync = {a: json.loads(s or "{}").get("path") for a, s in db.execute(
        "SELECT article_id, summary FROM artifacts WHERE stage='sync' AND status='ok'")}
    cases = {s: [] for s in per}
    for kind, name in (("under", "undersplit.jsonl"), ("over", "oversplit.jsonl")):
        for line in open(out / name):
            c = json.loads(line)
            s = stratum(kind, c)
            if s in cases:
                cases[s].append(c)
    rng = random.Random(int(seed))
    picked = {}
    for s, n in per.items():
        rng.shuffle(cases[s])
        picked[s] = cases[s]
    census = {}
    want = {c["article_id"] for s in picked for c in picked[s][:n * 4]}
    for line in open(out / "census.jsonl"):
        r = json.loads(line)
        if r["article_id"] in want:
            census[r["article_id"]] = r
    pdir = out / "packets"
    pdir.mkdir(exist_ok=True)
    index = []
    for s, n in per.items():
        made, seen = 0, set()
        for c in picked[s]:
            if made >= n:
                break
            if c["article_id"] in seen or c["article_id"] not in census:
                continue
            p = packet(s, c, census[c["article_id"]], sync.get(c["article_id"]), pdir, made)
            if p:
                seen.add(c["article_id"])
                index.append(p)
                made += 1
    (pdir / "index.json").write_text(json.dumps(index, indent=1))
    print(json.dumps({s: sum(1 for p in index if p["stratum"] == s) for s in per}))


def packet(s, c, r, root, pdir, i):
    if not root:
        return None
    parsed = json.loads((Path(root) / "parse" / "parsed_paper.json").read_text("utf-8"))
    tables = {t.get("table_id"): t for t in parsed.get("tables") or []}
    keys = {k["key"]: k for k in r["keys"]}
    by_id = {a["id"]: a for a in r["analyses"]}
    if s.startswith("U"):
        tids = [c["table_id"]]
    else:
        tids = sorted({keys[k]["table_id"] for k in c["keys"]})
    if any(t not in tables for t in tids) or sum(len(tables[t].get("rows") or []) for t in tids) > MAX_ROWS:
        return None
    text = (Path(root) / parsed["text_path"]).read_text("utf-8", errors="replace")
    case = f"{s}-{i:02d}-{r['article_id']}"
    md = [f"# Case {case}", "", f"Paper: {parsed.get('header', {}).get('title') if isinstance(parsed.get('header'), dict) else ''}",
          f"Paper text: `{case}.txt` (grep it for the table number and the analysis names).", ""]
    material = {"rows": [], "captions": []}
    for tid in tids:
        t = tables[tid]
        md += [f"## Table `{tid}`", "", f"Caption: {t.get('caption') or ''}", "", f"Footer: {t.get('footer') or ''}", ""]
        if t.get("column_headings"):
            md += ["Column headings: " + " | ".join(t["column_headings"]), ""]
        md += ["Rows (row number: cells):", "", "```"]
        for row in t.get("rows") or []:
            line = " | ".join(row.get("cells") or [])
            md.append(f"r{row['row']}: {line}")
            material["rows"].append(line)
        md += ["```", ""]
        material["captions"] += [t.get("caption") or "", t.get("footer") or ""]
        sets = [k for k in r["keys"] if k["table_id"] == tid and k["origin"] == "table"]
        md += [f"Coordinate sets the table model made from `{tid}` (name: rows of its points):", ""]
        for k in sets:
            rows = [cell[0] for cell in k["cells"]]
            half = f" [sign-split half: {k['split'].get('half')}]" if k.get("split") else ""
            md.append(f"- `{k['key']}` \"{k['name']}\"{half}: rows {rows}")
        md.append("")
    md += ["## What the record did", ""]
    proposal = []
    if s.startswith("U"):
        k = keys[c["key"]]
        rows = [cell[0] for cell in k["cells"]] if len(k["cells"]) == len(k["points"]) else [None] * len(k["points"])
        md.append(f"The record gives the one set `{k['key']}` \"{k['name']}\" to {len(c['owners'])} record analyses:")
        md.append("")
        for o in c["owners"]:
            a = by_id[o]
            cited = {tuple(t) for t in a["cited"]}
            mine = [row for row, p in zip(rows, k["points"]) if triple(p) in cited]
            md += [f"- `{o}` \"{a['name']}\" (kind {a['kind']}, outcome {a['outcome']})",
                   f"  - definition: {a['definition']}",
                   f"  - rows whose coordinates its evidence quotes: {mine}"]
            proposal.append({"name": a["name"], "rows": mine})
        if s == "U-S":
            proposal = [{"name": p["name"], "rows": rows} for p in proposal]
            md += ["", "Proposed correction from the record: one copy of the set for each record analysis "
                   "(the same points, each analysis's own statistic where the table prints one)."]
        else:
            md += ["", "Proposed correction from the record: split the set into one analysis per record analysis, "
                   "each with the rows its evidence quotes (rows no analysis quotes stay with the run they sit in)."]
    else:
        a = by_id[c["record_analysis"]]
        md += [f"The record makes one analysis `{a['id']}` \"{a['name']}\" (kind {a['kind']}, outcome {a['outcome']}) "
               f"of {len(c['keys'])} coordinate sets: " + ", ".join(f"`{k}`" for k in c["keys"]),
               f"- definition: {a['definition']}", "",
               "Proposed correction from the record: merge those sets into one analysis."]
        proposal = [{"name": a["name"], "rows": [cell[0] for k in c["keys"] for cell in keys[k]["cells"]]}]
    md.append("")
    (pdir / f"{case}.md").write_text("\n".join(md))
    (pdir / f"{case}.txt").write_text(text)
    material["proposal"] = proposal
    (pdir / f"{case}.json").write_text(json.dumps({"case": case, "stratum": s, "classified": c, **material}))
    return {"case": case, "stratum": s, "article_id": r["article_id"]}


if __name__ == "__main__":
    main(*sys.argv[1:5])
