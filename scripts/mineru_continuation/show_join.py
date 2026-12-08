"""Print pieces that one replay joins and another did not, as joined: the header, the last rows before the
page break, and the first rows after it.

usage: python -P show_join.py OLD_JSONL NEW_JSONL OLD_WHY N SEED
"""
import json
import random
import sys
from pathlib import Path

from ingestion_workflow.extractors import mineru_convert as mc

old = {(r["article_id"], r["table_id"]): r["why"] for r in map(json.loads, open(sys.argv[1]))}
rows = [r for r in map(json.loads, open(sys.argv[2]))
        if r["why"] == "joined" and old[(r["article_id"], r["table_id"])] == sys.argv[3]]
random.Random(int(sys.argv[5])).shuffle(rows)


def lines(html):
    return [" | ".join(" ".join(c.split()) for c in mc._cells(r)) for r in mc._rows(html)]


for r in rows[:int(sys.argv[4])]:
    paths = r["chain"]
    head = mc.MineruTable(caption=r["caption"], footer="", html=Path(paths[0]).read_text(encoding="utf-8"))
    for p in paths[1:]:
        head.html = mc.continued(head, Path(p).read_text(encoding="utf-8")) or head.html
    before = len(mc._rows(head.html))
    joined = mc.continued(head, Path(r["path"]).read_text(encoding="utf-8"))
    ls = lines(joined)
    nh = len(mc._header_rows(head.html))
    print(f"=== {r['article_id']} {r['table_id']}  caption: {r['caption'][:100]}")
    for x in ls[:min(nh, 3)]:
        print(f"  H  {x[:150]}")
    for x in ls[max(nh, before - 2):before]:
        print(f"  .. {x[:150]}")
    for x in ls[before:before + 3]:
        print(f"  P  {x[:150]}")
