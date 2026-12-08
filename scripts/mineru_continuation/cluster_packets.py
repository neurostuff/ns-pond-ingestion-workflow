"""Packets for v24 rows from tables nu-v23 split into one analysis per "Cluster N" label row.

usage: python -I cluster_packets.py CLUSTER_TABLES_JSON CATALOG_SQLITE OUT_DIR

CLUSTER_TABLES_JSON lists {article_id, table_id, names} from the record-regrouping census: tables with two or
more analyses named "Cluster N...". For each table this writes OUT_DIR/packets/<case>.json (the v24 row's inputs:
title, abstract, caption, footer, coordinate_space, table_serialised as nspond_tables serialises it; nu-v23's
answer; and a draft target) and <case>.md for a judge. The draft merges each run of consecutive "Cluster N"
analyses into one, named after the caption when the run is the whole table, and keeps every other analysis.
Benchmark papers, tables in train_v23 (pmid or doi and table id) and tables already in v24build are left out.
"""
import gzip
import json
import re
import sqlite3
import sys
from pathlib import Path

from nspond_tables import serialize

V24 = Path("/data2/james/coordinate-fixes-20261117/v24build")
V23 = "/data2/james/coordinate-fixes-20261117/v23build/train_v23.jsonl"
BENCH = set(json.load(open("/data2/james/nu-v23-bench-20261120/split.json")))
CLUSTER = re.compile(r"^\s*cluster\s*#?\s*\d+\b", re.I)
LABEL = re.compile(r"^\s*(?:supplementary\s+file\s+\d+\s*\([^)]*\)\s*:?\s*)?(?:supplementa\w*\s+)?"
                   r"(?:table|tab\.)\s*[a-z]?\d+[a-z]?\s*[.:|-]?\s*", re.I)
TRIPLE = re.compile(r"(?<![\d.])([-−–]?\d{1,3}(?:\.\d+)?)[\s,;|]+([-−–]?\d{1,3}(?:\.\d+)?)[\s,;|]+([-−–]?\d{1,3}(?:\.\d+)?)(?![\d.])")

cases, catalog, out = json.load(open(sys.argv[1])), sys.argv[2], Path(sys.argv[3])
(out / "packets").mkdir(parents=True, exist_ok=True)
db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
blobs = Path(catalog).parent / "blobs"
load = lambda b: json.load(gzip.open(blobs / b[:2] / f"{b}.json.gz"))  # noqa: E731
seen = set()
for line in open(V23):
    r = json.loads(line)
    for key in (r["article_id"].split("-")[0], r.get("doi")):
        if key:
            seen.add((str(key).lower(), str(r["table_id"])))
for f in V24.glob("*.ids.jsonl"):
    for line in open(f):
        r = json.loads(line)
        for key in (r.get("pmid"), r.get("doi")):
            if key:
                seen.add((str(key).lower(), str(r["table_id"])))


def point(c):
    return [c["x"], c["y"], c["z"], c.get("statistic_type"), c.get("statistic_value"), c.get("cluster_size")]


def analysis(name, coords):
    measure = next((c.get("cluster_measure") for c in coords if c.get("cluster_size") is not None), None)
    return {"name": name, "points": [point(c) for c in coords], "measure": measure}


def caption_name(caption):
    text = LABEL.sub("", caption or "").strip()
    return re.split(r"(?<=[a-z0-9)])\.\s", text)[0].strip().rstrip(".") if text else ""


def printed(serialised):
    out = []
    for line in serialised.split("\n"):
        if line.startswith("#"):
            continue
        for m in TRIPLE.finditer(line.replace("−", "-").replace("–", "-")):
            out.append(tuple(round(float(v)) for v in m.groups()))
    return out


tally, index = {}, []
for case in cases:
    a, tid = case["article_id"], case["table_id"]
    why = None
    sync = db.execute("SELECT summary FROM artifacts WHERE article_id=? AND stage='sync' AND status='ok'", (a,)).fetchone()
    ab = db.execute("SELECT blob FROM artifacts WHERE article_id=? AND stage='analyses' AND status='ok'", (a,)).fetchone()
    if not sync or not ab:
        why = "no sync or analyses"
    else:
        d = Path(json.loads(sync[0])["path"])
        pp = json.load(open(d / "parse" / "parsed_paper.json"))
        ids = pp["header"].get("identifiers") or {}
        pmid, doi = ids.get("pmid"), ids.get("doi")
        table = next((t for t in pp["tables"] if t["table_id"] == tid), None)
        answer = load(ab[0]).get(tid)
        if pmid in BENCH:
            why = "benchmark paper"
        elif any((str(k).lower(), tid) in seen for k in (pmid, doi) if k):
            why = "already in train_v23 or v24build"
        elif table is None or not table.get("raw_path") or not answer:
            why = "no table or answer"
    if why:
        tally[why] = tally.get(why, 0) + 1
        continue
    raw = (d / table["raw_path"]).read_text(encoding="utf-8", errors="ignore")
    ser = serialize.serialize(raw)
    coords = [c for an in answer["analyses"] for c in an.get("coordinates") or []]
    space = next((c.get("space") for c in coords if c.get("space")), None)
    given = {"space": space, "analyses": [analysis(an["name"], an.get("coordinates") or []) for an in answer["analyses"]]}
    runs, draft = [], []
    for an in answer["analyses"]:
        if CLUSTER.match(an["name"] or "") and runs and runs[-1][0]:
            runs[-1][1].append(an)
        else:
            runs.append((bool(CLUSTER.match(an["name"] or "")), [an]))
    whole = len(runs) == 1 and runs[0][0]
    for is_cluster, group in runs:
        if is_cluster:
            name = caption_name(table.get("caption")) if whole else "<name this block>"
            draft.append(analysis(name, [c for an in group for c in an.get("coordinates") or []]))
        else:
            draft.extend(analysis(an["name"], an.get("coordinates") or []) for an in group)
    answered = {tuple(round(v) for v in p[:3]) for an in given["analyses"] for p in an["points"]}
    missing = [t for t in dict.fromkeys(printed(ser)) if t not in answered]
    n = len(index)
    cid = f"K{n:03d}-{a}-{tid}"
    row = {"article_id": pmid or a, "source": pp.get("source"), "table_id": tid,
           "title": (pp.get("bibliography") or {}).get("title"), "abstract": (pp.get("bibliography") or {}).get("abstract"),
           "caption": table.get("caption") or "", "footer": table.get("footer") or "",
           "coordinate_space": space, "table_serialised": ser}
    packet = {"case": cid, "row": row, "given": given, "draft": {"space": space, "analyses": draft},
              "printed_not_answered": missing, "pmid": pmid, "doi": doi, "base_study": d.name, "ns_article": a}
    (out / "packets" / f"{cid}.json").write_text(json.dumps(packet, ensure_ascii=False))
    md = [f"# {cid}", "", f"Title: {row['title']}", "", f"Caption: {row['caption'] or '(none)'}", "",
          f"Footer: {row['footer'] or '(none)'}", "", "Table (serialised, as the model sees it):", "", "```",
          ser[:12000] + ("\n… (cut)" if len(ser) > 12000 else ""), "```", "",
          "nu-v23's answer (names and point counts): " + "; ".join(f"{x['name']!r} ({len(x['points'])})" for x in given["analyses"]),
          "", "Draft target:", "", "```json", json.dumps(packet["draft"], ensure_ascii=False), "```", ""]
    if missing:
        md += [f"Coordinate-like triples printed in the table but in no analysis of the answer (check: some are not "
               f"coordinates): {missing[:30]}", ""]
    (out / "packets" / f"{cid}.md").write_text("\n".join(md))
    index.append(cid)
    tally["packet"] = tally.get("packet", 0) + 1
json.dump(index, open(out / "index.json", "w"))
print(tally)
