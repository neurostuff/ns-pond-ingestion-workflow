"""Tally the caption judges' verdicts per reader and check their quotes against the paper text.

usage: python -I score_captions.py JUDGE_DIR

JUDGE_DIR holds packets/<case>.{json,txt} (caption_packets.py) and results/<case>.json.
"""
import collections
import json
import re
import sys
from pathlib import Path


def norm(s):
    s = (s or "").replace("−", "-").replace("–", "-").replace(" ", " ")
    return re.sub(r"\s+", " ", s).strip().lower()


d = Path(sys.argv[1])
tally = collections.defaultdict(collections.Counter)
for res in sorted((d / "results").glob("*.json")):
    r = json.loads(res.read_text())
    p = json.loads((d / "packets" / f"{r['case']}.json").read_text())
    text = norm((d / "packets" / f"{r['case']}.txt").read_text(errors="replace"))
    quotes = [q if isinstance(q, str) else q.get("quote", "") for q in r.get("quotes") or []]
    found = [bool(norm(q)) and norm(q) in text for q in quotes]
    for g in (p["reader"], "all"):
        t = tally[g]
        t["cases"] += 1
        t[f"recovered={r.get('recovered')}"] += 1
        t[f"better={r.get('better_than_before')}"] += 1
        if r.get("footnote") not in (None, "n/a"):
            t[f"footnote={r.get('footnote')}"] += 1
        t["found in text"] += bool(r.get("found_in_text"))
        t["quotes"] += len(found)
        t["quotes found"] += sum(found)
    if r.get("recovered") != "yes":
        print(f"{r['case']}: recovered={r.get('recovered')} better={r.get('better_than_before')} — {r.get('why')}")
for g in sorted(tally):
    print(g, dict(sorted(tally[g].items())))
