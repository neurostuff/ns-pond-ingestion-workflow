"""Add `n_tokens` to the candidate rows as v23's rows count it.

usage: python -I add_ntokens.py V23_CURATED_JSONL CANDIDATE_JSONL

v23's `n_tokens` is the training text's length in NuExtract3 tokens. Its exact template isn't in the
dataset, so the count here is the document (as `build_document` lays it out) plus the target plus the
median offset measured on 300 v23 rows; the measured spread of that offset is printed. Rewrites
CANDIDATE_JSONL in place.
"""
import json
import os
import statistics
import sys

os.environ["HF_HUB_OFFLINE"] = "1"
from transformers import AutoTokenizer  # noqa: E402

tok = AutoTokenizer.from_pretrained("numind/NuExtract3")


def n(s):
    return len(tok(s or "")["input_ids"])


def document(r):
    parts = ["Title: " + (r.get("title") or "")]
    for label, k in (("Abstract", "abstract"), ("Caption", "caption"), ("Footer", "footer")):
        if r.get(k):
            parts.append(f"{label}: {r[k]}")
    return "\n".join(parts + ["", r["table_serialised"]])


offsets = []
for i, line in enumerate(open(sys.argv[1])):
    if i >= 300:
        break
    r = json.loads(line)
    offsets.append(r["n_tokens"] - n(document(r)) - n(r["target_json"]))
off = int(statistics.median(offsets))
print("offset median", off, "min", min(offsets), "max", max(offsets))
rows = [json.loads(line) for line in open(sys.argv[2])]
with open(sys.argv[2], "w") as f:
    for r in rows:
        r["n_tokens"] = n(document(r)) + n(r["target_json"]) + off
        f.write(json.dumps(r, ensure_ascii=False) + "\n")
print(len(rows), "rows; max n_tokens", max(r["n_tokens"] for r in rows),
      "over 6000:", sum(r["n_tokens"] > 6000 for r in rows))
