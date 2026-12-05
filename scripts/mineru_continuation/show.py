"""Print a sample of replayed pieces of one group for reading by hand: the head's caption and header, the
last rows before the piece, and the piece's first rows.

usage: python -P show.py REPLAY_JSONL WHY N SEED
"""
import json
import random
import sys
from pathlib import Path

from ingestion_workflow.extractors import mineru_convert as mc

path, why, n, seed = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
rows = [r for r in map(json.loads, open(path)) if r["why"] == why]
random.Random(seed).shuffle(rows)


def lines(html):
    return [" | ".join(" ".join(c.split()) for c in mc._cells(r)) for r in mc._rows(html)]


for r in rows[:n]:
    head = Path(r["chain"][0]).read_text(encoding="utf-8")
    last = Path(r["chain"][-1]).read_text(encoding="utf-8")
    piece = Path(r["path"]).read_text(encoding="utf-8")
    hl = lines(head)
    nh = len(mc._header_rows(head))
    print(f"=== {r['article_id']} {r['table_id']}  chain {len(r['chain'])}  widths {mc._width(head)}/{mc._width(piece)}")
    print(f"caption: {r['caption'][:150]}")
    for x in hl[:max(nh, 1)]:
        print(f"  H  {x[:160]}")
    for x in lines(last)[-3:]:
        print(f"  .. {x[:160]}")
    for x in lines(piece)[:5]:
        print(f"  P  {x[:160]}")
