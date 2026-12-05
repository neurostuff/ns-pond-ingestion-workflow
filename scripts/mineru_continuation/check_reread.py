"""After the re-read: per refreshed MinerU supplement PDF, the tables before (the backup catalog) and after
(the production catalog), and how many of the replay's joins the new read made.

usage: python -I check_reread.py BACKUP_SQLITE CATALOG_SQLITE BLOBS REFRESH_PDFS_JSONL

A PDF read again has fewer tables by the pieces it joined. Its rows move into the table before them: the
row count summed over the file's tables stays the same unless MinerU read the page differently.
"""
import collections
import gzip
import json
import sqlite3
import sys
from pathlib import Path

backup, catalog, blobs, pdfs = sys.argv[1:5]
load = lambda b: json.load(gzip.open(Path(blobs) / b[:2] / f"{b}.json.gz"))  # noqa: E731


def supp_blobs(path):
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    return {a: b for a, b in db.execute("SELECT article_id, blob FROM artifacts WHERE stage='supplements' AND status='ok'")}


def rows(path):
    try:
        return Path(path).read_text(encoding="utf-8", errors="replace").count("<tr")
    except OSError:
        return None


before, after = supp_blobs(backup), supp_blobs(catalog)
C = collections.Counter()
for r in map(json.loads, open(pdfs)):
    a = r["article_id"]
    if before.get(a) == after.get(a):
        C["blob unchanged"] += 1
        continue
    name = Path(r["path"]).name.split("-", 1)[1]
    old = next((s for s in load(before[a])["supplements"] if s.get("name") == name), None)
    new = next((s for s in load(after[a])["supplements"] if s.get("name") == name), None)
    if not old or not new:
        C["file missing"] += 1
        continue
    if new.get("read_by") != "mineru":
        C[f"read by {new.get('read_by')}"] += 1
        continue
    n_old, n_new = len(old.get("tables") or []), len(new.get("tables") or [])
    C["pdfs read"] += 1
    C["tables before"] += n_old
    C["tables after"] += n_new
    C["expected joins (replay)"] += r["joined_branch"]
    C["pdfs with as many fewer tables as the replay joins"] += n_old - n_new == r["joined_branch"]
    C["pdfs with fewer tables"] += n_new < n_old
    C["pdfs with more tables"] += n_new > n_old
for k, v in C.items():
    print(f"{k:52s} {v}")
