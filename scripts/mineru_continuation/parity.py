"""Hash the table each joined piece of a replay makes, rebuilding its chain with the `continued` on the path:
run it under main and under the branch and compare the two outputs.

usage: python -P parity.py REPLAY_JSONL OUT_TSV
"""
import hashlib
import json
import sys
from pathlib import Path

from ingestion_workflow.extractors import mineru_convert as mc

with open(sys.argv[2], "w") as out:
    for r in map(json.loads, open(sys.argv[1])):
        if r["why"] != "joined":
            continue
        head = mc.MineruTable(caption=r["caption"], footer="", html=Path(r["chain"][0]).read_text(encoding="utf-8"))
        html = head.html
        for p in r["chain"][1:] + [r["path"]]:
            html = mc.continued(head, Path(p).read_text(encoding="utf-8"))
            if html is None:
                break
            head.html = html
        digest = hashlib.sha256(html.encode()).hexdigest() if html else "refused"
        out.write(f"{r['article_id']}\t{r['table_id']}\t{digest}\n")
