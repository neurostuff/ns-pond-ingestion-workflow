"""Count replayed pieces per group, and those that look like coordinate tables: a row holding three
numbers in a row that fit an MNI/Talairach peak (each within +-100, integers or one decimal).

usage: python -P coord_pieces.py REPLAY_JSONL [OUT_JSONL]
"""
import collections
import json
import re
import sys
from pathlib import Path

from ingestion_workflow.extractors import mineru_convert as mc

NUM = re.compile(r"(?<![\d.])[-−–]?\d{1,3}(?:\.\d)?(?![\d.])")


def coordinates(html):
    for row in mc._rows(html):
        vals = [float(v.replace("−", "-").replace("–", "-")) for v in NUM.findall(" ".join(mc._cells(row)))]
        if any(all(abs(v) <= 100 for v in vals[i:i + 3]) and len(vals[i:i + 3]) == 3 and
               len({round(v) for v in vals[i:i + 3]}) > 1 for i in range(len(vals))):
            return True
    return False


C = collections.Counter()
out = open(sys.argv[2], "w") if len(sys.argv) > 2 else None
for r in map(json.loads, open(sys.argv[1])):
    c = coordinates(Path(r["path"]).read_text(encoding="utf-8"))
    C[(r["why"], c)] += 1
    if out:
        out.write(json.dumps({**r, "coords": c}) + "\n")
for why in sorted({w for w, _ in C}, key=lambda w: -C[(w, True)] - C[(w, False)]):
    print(f"{why:28s} {C[(why, True)] + C[(why, False)]:6d}  coordinate-like {C[(why, True)]:6d}")
