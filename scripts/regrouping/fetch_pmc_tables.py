"""Fetch the PMC XML of the papers whose ACE captions PR #287 recovered, and keep each table's label, caption and
numbers: the answer key for `caption_vs_jats.py`.

usage: PUBMED_API_KEY=... python -I fetch_pmc_tables.py CATALOG_SQLITE FILL_JSONL [FILL_JSONL ...] OUT_JSONL

One NCBI efetch (db=pmc) per 50 PMCIDs, 3 requests a second. Writes one line per PMC table:
{"pmcid", "label", "caption", "triples"}, triples being every three consecutive numbers of a row.
"""
import json
import os
import re
import sqlite3
import sys
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

catalog, *fills, out_path = sys.argv[1:]
db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
pmcid_of = {a: v for v, a in db.execute("SELECT value, article_id FROM aliases WHERE kind='pmcid'")}
ids = set()
for f in fills:
    for line in open(f):
        a = json.loads(line)["article_id"]
        if a in pmcid_of:
            ids.add(pmcid_of[a].upper().removeprefix("PMC"))
ids = sorted(ids)
print(len(ids), "pmcids", file=sys.stderr)
key = os.environ.get("PUBMED_API_KEY", "")
NUM = re.compile(r"[-−–]?\d+(?:\.\d+)?")


def text(el):
    return re.sub(r"\s+", " ", "".join(el.itertext())).strip() if el is not None else ""


with open(out_path, "w") as out:
    for i in range(0, len(ids), 50):
        batch = ids[i:i + 50]
        q = urllib.parse.urlencode({"db": "pmc", "id": ",".join(batch), "retmode": "xml",
                                    **({"api_key": key} if key else {})})
        for attempt in range(3):
            try:
                with urllib.request.urlopen(f"https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi?{q}",
                                            timeout=120) as r:
                    root = ET.fromstring(r.read())
                break
            except Exception as exc:  # noqa: BLE001 - retried, then skipped
                print("retry", i, exc, file=sys.stderr)
                time.sleep(3)
        else:
            continue
        for art in root.iter("article"):
            pmcid = next((x.text for x in art.iter("article-id")
                          if x.get("pub-id-type") in ("pmc", "pmcid") and x.text), None)
            if not pmcid:
                continue
            pmcid = pmcid.upper().removeprefix("PMC")
            for tw in art.iter("table-wrap"):
                trip = []
                for tr in tw.iter("tr"):
                    n = [round(float(v.replace("−", "-").replace("–", "-"))) for v in NUM.findall(text(tr))]
                    trip += [list(t) for t in zip(n, n[1:], n[2:])]
                out.write(json.dumps({"pmcid": pmcid, "label": text(tw.find("label")),
                                      "caption": text(tw.find("caption")), "triples": trip}) + "\n")
        time.sleep(0.34)
        print(i + len(batch), file=sys.stderr, flush=True)
