"""The supplement PDFs to read again so their page-split tables join, with page counts for a GPU estimate.

usage: python -I refresh_list.py BLOBS CAPTIONS_OUT MAIN_JSONL NEW_JSONL OUT_DIR

MAIN_JSONL and NEW_JSONL are replay.py's output with main's `continued` and the branch's. Production read
these PDFs with a checkout that had no `continued`, so every PDF holding a piece either one joins is listed.
Writes OUT_DIR/refresh-pdfs.jsonl (one line per PDF: article, supplement, path, pages, pieces joined by
main and by the branch) and OUT_DIR/refresh-articles.txt (the articles, for --refresh).
"""
import collections
import gzip
import json
import subprocess
import sys
from pathlib import Path

blobs, cdir, main_path, new_path, out = (Path(a) for a in sys.argv[1:6])
load = lambda b: json.load(gzip.open(blobs / b[:2] / f"{b}.json.gz"))  # noqa: E731
joined = {}
for tag, path in (("main", main_path), ("branch", new_path)):
    for r in map(json.loads, open(path)):
        if r["why"] == "joined":
            joined.setdefault((r["article_id"], r["table_id"].split("-", 1)[0]), collections.Counter())[tag] += 1
supp_blob = {r["article_id"]: (r["extract_blob"], r["supp_blob"]) for r in map(json.loads, open(cdir / "captionless.jsonl"))}


def pages(pdf):
    try:
        info = subprocess.run(["pdfinfo", pdf], capture_output=True, text=True, timeout=60).stdout
    except subprocess.TimeoutExpired:
        return None
    return next((int(line.split()[-1]) for line in info.splitlines() if line.startswith("Pages:")), None)


rows = []
for (a, s), n in sorted(joined.items()):
    ext, supp = (load(b) for b in supp_blob[a])
    entry = next(e for e in ext["supplements"] if f"s{e['index']}" == s)
    item = next(x for x in load(supp_blob[a][1])["supplements"] if x.get("name") == entry["name"] and x.get("read_by") == "mineru")
    rows.append({"article_id": a, "supplement": s, "path": item["path"], "size": item.get("size"),
                 "pages": pages(item["path"]), "joined_main": n["main"], "joined_branch": n["branch"]})
out.mkdir(parents=True, exist_ok=True)
with open(out / "refresh-pdfs.jsonl", "w") as f:
    for r in rows:
        f.write(json.dumps(r) + "\n")
(out / "refresh-articles.txt").write_text("".join(f"{a}\n" for a in sorted({r["article_id"] for r in rows})))
known = [r["pages"] for r in rows if r["pages"]]
print(f"pdfs {len(rows)}  articles {len({r['article_id'] for r in rows})}  pages {sum(known)} "
      f"(median {sorted(known)[len(known) // 2]}, unknown {len(rows) - len(known)})")
print(f"pieces joined: main {sum(r['joined_main'] for r in rows)}, branch {sum(r['joined_branch'] for r in rows)}; "
      f"pdfs with a join only the branch makes {sum(1 for r in rows if not r['joined_main'])}")
