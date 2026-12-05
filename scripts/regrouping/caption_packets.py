"""Judging packets for PR #287's recovered captions: is the recovered caption this table's own?

usage: python -I caption_packets.py CATALOG_SQLITE CAPTIONS_OUT_DIR OUTDIR N_ACE N_SCAN N_SUPP SEED

CAPTIONS_OUT_DIR is the caption session's `out/` (ace_fill.jsonl, ace_scan_fill.jsonl, supp_fill.jsonl). Samples
changed captions of each reader and writes OUTDIR/<case>.md (the table's rows, the caption before and after),
<case>.txt (the paper's text, supplements appended, as the current parse holds it) and <case>.json (for
checking quotes). The rows come from the current parse; a table the parse lacks is skipped.
"""
import json
import random
import sqlite3
import sys
from pathlib import Path

catalog, cdir, outdir, n_ace, n_scan, n_supp, seed = sys.argv[1:8]
db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
sync = {a: json.loads(s or "{}").get("path") for a, s in db.execute(
    "SELECT article_id, summary FROM artifacts WHERE stage='sync' AND status='ok'")}
cdir, out = Path(cdir), Path(outdir)
out.mkdir(parents=True, exist_ok=True)
rng = random.Random(int(seed))


def changed(path, supp=False):
    rows = []
    for line in open(path):
        r = json.loads(line)
        cap, before = (r.get("caption") or "").strip(), (r.get("caption_before") or "").strip()
        if cap and cap != before:
            rows.append(r)
    rng.shuffle(rows)
    return rows


index = []
for label, path, n in (("ACE", cdir / "ace_fill.jsonl", int(n_ace)), ("SCAN", cdir / "ace_scan_fill.jsonl", int(n_scan)),
                       ("SUPP", cdir / "supp_fill.jsonl", int(n_supp))):
    made, seen = 0, set()
    for r in changed(path):
        if made >= n:
            break
        a = r["article_id"]
        if a in seen or not sync.get(a):
            continue
        try:
            parsed = json.loads((Path(sync[a]) / "parse" / "parsed_paper.json").read_text())
            text = (Path(sync[a]) / parsed["text_path"]).read_text(errors="replace")
        except (OSError, ValueError, KeyError):
            continue
        t = next((t for t in parsed.get("tables") or [] if t.get("table_id") == r["table_id"]), None)
        if not t or not t.get("rows"):
            continue
        seen.add(a)
        case = f"C-{label}-{made:02d}-{a}"
        rows = [" | ".join(x.get("cells") or []) for x in t["rows"]]
        md = [f"# Case {case}", "", f"Paper text: `{case}.txt`", "", f"Table `{r['table_id']}`", "",
              "Rows:", "", "```", *rows[:40], *(["… (more rows)"] if len(rows) > 40 else []), "```", "",
              f"Caption before: {r.get('caption_before') or '(empty)'}", "",
              f"Caption recovered: {r['caption']}", ""]
        if "footer" in r:
            md += [f"Footnote before: {r.get('footer_before') or '(empty)'}", "",
                   f"Footnote recovered: {r.get('footer') or '(empty)'}", ""]
        (out / f"{case}.md").write_text("\n".join(md))
        (out / f"{case}.txt").write_text(text)
        (out / f"{case}.json").write_text(json.dumps({"case": case, "reader": label, "rows": rows,
                                                      "captions": [r.get("caption_before") or "", r["caption"],
                                                                   r.get("footer") or ""]}))
        index.append({"case": case, "article_id": a, "table_id": r["table_id"]})
        made += 1
(out / "index.json").write_text(json.dumps(index, indent=1))
print(len(index))
