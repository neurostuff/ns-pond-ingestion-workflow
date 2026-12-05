"""Tables the table model read as one analysis per row: every set one point, three or more sets.

usage: python -I one_peak_tables.py CATALOG_SQLITE WORKDIR

Reads WORKDIR/out/census.jsonl and each flagged paper's `analyses` artifact (for the table's caption and
footer as the model got them). Writes WORKDIR/out/one_peak_tables.jsonl and prints: how many such tables,
how many had no caption, whether each set is named by its own row's first cell, and how often the record
merged them (any record analysis owning 2+ of the table's sets).
"""
import gzip, json, sqlite3, sys
from collections import Counter, defaultdict
from pathlib import Path

catalog, work = sys.argv[1], Path(sys.argv[2])
db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
blobs = Path(catalog).parent / "blobs"
C = Counter()
flagged = []
for line in open(work / "out" / "census.jsonl"):
    r = json.loads(line)
    if "keys" not in r:
        continue
    by_table = defaultdict(list)
    for k in r["keys"]:
        if k["origin"] == "table":
            by_table[k["table_id"]].append(k)
    for tid, sets in by_table.items():
        C["tables"] += 1
        if len(sets) >= 3 and all(len(k["points"]) == 1 for k in sets):
            owners = Counter(o for k in sets for o in k["owners"])
            merged = any(v >= 2 for v in owners.values())
            flagged.append({"article_id": r["article_id"], "table_id": tid, "n_sets": len(sets),
                            "names": [k["name"] for k in sets], "record_merged": merged})
print("tables", C["tables"], "one-peak-per-set tables", len(flagged),
      "papers", len({f["article_id"] for f in flagged}))
by_article = defaultdict(list)
for f in flagged:
    by_article[f["article_id"]].append(f)
art_blob = dict(db.execute("SELECT article_id, blob FROM artifacts WHERE stage='analyses' AND status='ok'"))
with open(work / "out" / "one_peak_tables.jsonl", "w") as out:
    for a, fs in by_article.items():
        b = art_blob.get(a)
        held = json.load(gzip.open(blobs / b[:2] / f"{b}.json.gz")) if b else {}
        for f in fs:
            sets = (held.get(f["table_id"]) or {}).get("analyses") or []
            cap = (sets[0].get("table_caption") if sets else "") or ""
            foot = (sets[0].get("table_footer") if sets else "") or ""
            f["caption"], f["footer"] = cap, foot
            C["no caption" if not cap.strip() else "caption"] += 1
            C["record merged" if f["record_merged"] else "record kept the split"] += 1
            C[("no caption, " if not cap.strip() else "caption, ") + ("record merged" if f["record_merged"] else "record kept")] += 1
            C["sets"] += f["n_sets"]
            out.write(json.dumps(f) + "\n")
print(json.dumps(dict(sorted(C.items())), indent=1))
