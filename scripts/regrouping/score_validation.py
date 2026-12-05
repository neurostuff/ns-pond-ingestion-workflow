"""Unblind the validation verdicts: was the record's correction or the table model's answer judged right?

usage: python -I score_validation.py VAL_DIR [TRUSTED_IDS]

VAL_DIR holds packets/<case>.json (which of A and B is the correction) and results/<case>.json. Quotes are
checked as in check_judgements.py. TRUSTED_IDS, when given, is a file of `article_id table_id` lines (the
rows the current rules keep); cases outside it are tallied apart.
"""
from __future__ import annotations

import collections
import json
import re
import sys
from pathlib import Path


def norm(s):
    s = (s or "").replace("−", "-").replace("–", "-").replace(" ", " ")
    return re.sub(r"\s+", " ", s).strip().lower()


def main(d, trusted=None):
    d = Path(d)
    keep = None
    if trusted:
        keep = {tuple(line.split()) for line in open(trusted) if line.strip()}
    tally = collections.defaultdict(collections.Counter)
    for res in sorted((d / "results").glob("*.json")):
        r = json.loads(res.read_text())
        p = json.loads((d / "packets" / f"{r['case']}.json").read_text())
        text = norm((d / "packets" / f"{r['case']}.txt").read_text(errors="replace"))
        src = norm("\n".join(p["rows"]) + "\n" + " ".join(p["captions"])) + "\n" + text
        found = [bool(norm(q.get("quote"))) and norm(q.get("quote")) in src for q in r.get("quotes") or []]
        who = {p["answers"][k]: r[f"{k}_right"] for k in "AB"}
        better = {"same": "same"}.get(r["better"]) or p["answers"][r["better"]]
        kind = p["stratum"]
        groups = [kind]
        if keep is not None:
            art = r["case"].rsplit("-", 1)[1]
            md = (d / "packets" / f"{r['case']}.md").read_text()
            table = re.search(r"^Table `([^`]*)`", md, re.M).group(1)
            kept = (art, table) in keep
            groups.append(kind + (" (kept by current rules)" if kept else " (dropped by current rules)"))
        for g in groups:
            t = tally[g]
            t["cases"] += 1
            t[f"correction={who['correction']}"] += 1
            t[f"table_model={who['table_model']}"] += 1
            t[f"better={better}"] += 1
            t["quotes"] += len(found)
            t["quotes found"] += sum(found)
        print(f"{r['case']}: correction={who['correction']} table_model={who['table_model']} better={better}")
    for g in sorted(tally):
        print(g, dict(sorted(tally[g].items())))


if __name__ == "__main__":
    main(*sys.argv[1:3])
