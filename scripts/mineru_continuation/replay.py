"""Replay `mineru_convert.continued` over the stored MinerU supplement tables, in a chain, and say why each
page-split piece is or is not joined.

usage: python -I replay.py BLOBS CAPTIONS_OUT OUT_JSONL

CAPTIONS_OUT is PR #287's `out/` (supp_context.jsonl, captionless.jsonl): a piece is a captionless table whose
text follows another table's rows. MinerU's page numbers are not stored, so the consecutive-page condition is
taken to hold. Writes one line per piece: the paths of the chain it would join (head first), whether it joins,
and the first condition that refuses it.
"""
import collections
import gzip
import json
import sys
from pathlib import Path

from ingestion_workflow.extractors import mineru_convert as mc

blobs, cdir, out_path = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
load = lambda b: json.load(gzip.open(blobs / b[:2] / f"{b}.json.gz"))  # noqa: E731
pieces = {(r["article_id"], r["table_id"]) for r in map(json.loads, open(cdir / "supp_context.jsonl"))
          if r["class"] == "after table rows"}
rows = {(r["article_id"], r["table_id"]): r for r in map(json.loads, open(cdir / "captionless.jsonl"))}


def text(rs):
    return [" | ".join(" ".join(c.split()) for c in mc._cells(r)) for r in rs]


def reason(prev, html):
    own = mc._header_rows(html, after_titles=True)
    if own:
        return "repeats header" if text(own) == text(mc._header_rows(prev)) else "another header"
    if not mc._header_rows(prev):
        return "previous has no header"
    w, pw = mc._width(html), mc._width(prev)
    if w != pw:
        return "piece wider" if w > pw else "piece narrower"
    return "column kinds differ"


C = collections.Counter()
with open(out_path, "w") as out:
    for a in sorted({a for a, _ in pieces}):
        r = next(rows[k] for k in rows if k[0] == a and k in pieces)
        ext = load(r["extract_blob"])
        items = {s["name"]: s for s in load(r["supp_blob"])["supplements"] if s.get("read_by") == "mineru"}
        for entry in ext.get("supplements") or []:
            item = items.get(entry["name"])
            if not item:
                continue
            current, chain = None, []
            for t in item.get("tables") or []:
                key = f"s{entry['index']}-{t['table_id']}"
                th = Path(t["raw_content_path"]).read_text(encoding="utf-8")
                joined = mc.continued(current, th) if current is not None and (a, key) in pieces else None
                if (a, key) in pieces:
                    why = ("joined" if joined is not None else
                           reason(current.html, th) if current is not None else "first table")
                    C[why] += 1
                    out.write(json.dumps({"article_id": a, "table_id": key, "why": why,
                                          "chain": [p for _, p in chain], "path": t["raw_content_path"],
                                          "caption": chain[0][0] if chain else ""}) + "\n")
                if joined is not None:
                    current.html = joined
                    chain.append((t.get("caption") or "", t["raw_content_path"]))
                else:
                    current = mc.MineruTable(caption=t.get("caption") or "", footer="", html=th, position=0)
                    chain = [(t.get("caption") or "", t["raw_content_path"])]
for k, v in C.most_common():
    print(k, v)
