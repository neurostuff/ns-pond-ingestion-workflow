"""Check the judges' quotes against their packets and tally the verdicts per stratum.

usage: python -I check_judgements.py JUDGE_DIR

JUDGE_DIR holds packets/<case>.json and .txt and results/<case>.json. A quote counts as found when, with
runs of whitespace collapsed and minus signs unified, it is a substring of the table rows, caption or footer
(`table`, `caption`, `footer`) or of the paper text (`text`); any source is accepted when the named one fails,
and that is counted. Writes JUDGE_DIR/checked.json and prints the tallies.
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


def main(d):
    d = Path(d)
    tally = collections.defaultdict(collections.Counter)
    out = []
    for res in sorted((d / "results").glob("*.json")):
        r = json.loads(res.read_text())
        case = r.get("case") or res.stem
        p = json.loads((d / "packets" / f"{case}.json").read_text())
        text = norm((d / "packets" / f"{case}.txt").read_text(errors="replace"))
        sources = {"table": norm("\n".join(p["rows"])), "caption": norm(" ".join(p["captions"])),
                   "footer": norm(" ".join(p["captions"])), "text": text}
        rows_flat = norm(" ".join(" ".join(x.split(" | ")) for x in p["rows"]))
        checked = []
        for q in r.get("quotes") or []:
            qq = norm(q.get("quote"))
            where = q.get("where")
            ok = bool(qq) and (qq in sources.get(where, "") or (where == "table" and qq in rows_flat))
            anywhere = ok or any(qq in v for v in sources.values()) or qq in rows_flat
            checked.append({"where": where, "found": ok, "found_elsewhere": anywhere and not ok})
        s = p["stratum"]
        t = tally[s]
        t["cases"] += 1
        t["quotes"] += len(checked)
        t["quotes found"] += sum(c["found"] for c in checked)
        t["quotes found elsewhere"] += sum(c["found_elsewhere"] for c in checked)
        all_found = bool(checked) and all(c["found"] or c["found_elsewhere"] for c in checked)
        t["cases with every quote found"] += all_found
        for k in ("record_matches_paper", "table_model_right_by_rules", "proposal_right_by_rules"):
            t[f"{k}={r.get(k)}"] += 1
        t[f"pattern={r.get('pattern')}"] += 1
        out.append({"case": case, "stratum": s, "quotes_ok": all_found, **{k: r.get(k) for k in (
            "record_matches_paper", "table_model_right_by_rules", "proposal_right_by_rules", "pattern",
            "record_why", "paper_says")}, "checked": checked})
    (d / "checked.json").write_text(json.dumps(out, indent=1))
    for s in sorted(tally):
        print(s, dict(sorted(tally[s].items())))


if __name__ == "__main__":
    main(sys.argv[1])
