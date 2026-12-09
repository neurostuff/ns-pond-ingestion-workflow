"""How many of a sample's coordinate tables `services.table_citations` finds a citing sentence for.

The sample is the one the label-only baseline was measured on (beast,
`reprocess-20261208/src/cite_find.py`): N articles that pass triage, drawn with seed 7, and in
them each table whose analyses hold points. Each table is counted as cited by that baseline's
rule (its caption's label, else its number, matched in the main text's sentences) and by
`table_citations.find` (by any marker; by a link; by its label alone):

    python scripts/table_citations_coverage.py <catalog root> [N] [--out rows.jsonl]

The catalog is opened read-only and nothing is written but `--out`.
"""

from __future__ import annotations

import argparse
import collections
import gzip
import json
import random
import re
import sqlite3
from pathlib import Path

from ingestion_workflow.models import DownloadResult
from ingestion_workflow.services.table_citations import find

#: The baseline's label and sentence rules, as it ran them.
BASE_LABEL = re.compile(r"\b(?:supplementa(?:ry|l)\s+|suppl?\.?\s+)?tables?\s+(s?\d+[a-z]?)\b", re.I)
BASE_SENTENCE = re.compile(r"(?<=[.!?])\s+(?=[A-Z(])")
COLUMNS = ("tables", "base cited", "cited", "by link", "by label only", "base only", "new only",
           "labelled")


def baseline(extraction: dict, text: str, table: dict, supplement: bool) -> str:
    """"cited", "not cited" or "no label", as the baseline judged the table."""
    body = text
    for caption in (t.get("caption") or "" for t in extraction.get("tables") or []):
        if len(caption) > 25:
            body = body.replace(caption.strip(), " ")
    caption = re.sub(r"^supplementary file \d+ \([^)]*\)\s*:?", "", table.get("caption") or "", flags=re.I)
    m = BASE_LABEL.search(caption)
    if m:
        label = m.group(1).lower()
    elif not supplement and table.get("table_number") is not None:
        label = str(table["table_number"]).lower()
    else:
        return "no label"
    pat = re.compile(rf"\btables?\s+(?:\d+[a-z]?\s*(?:,|and|&|–|-)\s*)*{re.escape(label)}\b"
                     rf"|\btables?\s+{re.escape(label)}\b", re.I)
    return "cited" if any(pat.search(s) for s in BASE_SENTENCE.split(body)) else "not cited"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("catalog_root", type=Path)
    parser.add_argument("n", type=int, nargs="?", default=600)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    root = args.catalog_root
    db = sqlite3.connect(f"file:{root}/catalog.sqlite?mode=ro", uri=True, timeout=60)

    def blob(digest):
        return json.loads(gzip.decompress((root / "blobs" / digest[:2] / f"{digest}.json.gz").read_bytes()))

    triage = {a: json.loads(s) for a, s in db.execute(
        "select article_id, summary from artifacts where stage='triage' and status='ok'")
        if (json.loads(s or "{}").get("passed") or 0) > 0}
    ids = sorted(triage)
    random.Random(7).shuffle(ids)
    n = collections.Counter()
    out = args.out.open("w") if args.out else None
    for aid in ids[:args.n]:
        source = triage[aid].get("source")
        e = db.execute("select blob, summary from artifacts where article_id=? and stage='extract' "
                       "and status='ok' and source=?", (aid, source)).fetchone()
        a = db.execute("select blob from artifacts where article_id=? and stage='analyses' and status='ok'",
                       (aid,)).fetchone()
        if not e or not a or not a[0]:
            continue
        extraction, analyses = blob(e[0]), blob(a[0])
        try:
            base_text = Path(extraction.get("base_text_path") or extraction["full_text_path"]).read_text(
                errors="replace")
            text = Path(extraction["full_text_path"]).read_bytes().decode("utf-8")
        except (OSError, TypeError, KeyError):
            n["no text"] += 1
            continue
        read = json.loads(e[1] or "{}").get("download_source", source)
        d = db.execute("select blob from artifacts where article_id=? and stage='download' and status='ok' "
                       "and source=?", (aid, read)).fetchone()
        download = DownloadResult.from_dict(blob(d[0])) if d and d[0] else None
        found, _ = find(source, download, text, extraction.get("tables") or [],
                        extraction.get("supplements") or [])
        for table in extraction.get("tables") or []:
            read_as = analyses.get(table["table_id"])
            if not isinstance(read_as, dict) or not any(x.get("coordinates") for x in read_as.get("analyses") or []):
                continue
            supplement = "supplement" in (table.get("metadata") or {})
            key = "supplement" if supplement else source
            base = baseline(extraction, base_text, table, supplement)
            got = found.get(table["table_id"]) or {}
            citations = got.get("citations") or []
            by = {x for c in citations for m in c["markers"] for x in m["found_by"]}
            n[key, "tables"] += 1
            n[key, "base cited"] += base == "cited"
            n[key, "cited"] += bool(citations)
            n[key, "by link"] += bool(by - {"label"})
            n[key, "by label only"] += by == {"label"}
            n[key, "base only"] += base == "cited" and not citations
            n[key, "new only"] += base != "cited" and bool(citations)
            n[key, "labelled"] += got.get("label") is not None
            if out:
                out.write(json.dumps({"article": aid, "source": source, "table": table["table_id"],
                                      "supplement": supplement, "base": base, "label": got.get("label"),
                                      "citations": [c["text"][:400] for c in citations]}) + "\n")
    print("source".ljust(12) + "".join(c.rjust(15) for c in COLUMNS))
    for key in ("pubget", "pmc", "europepmc", "springer", "elsevier", "ace", "pdf", "supplement"):
        if n[key, "tables"]:
            print(key.ljust(12) + "".join(str(n[key, c]).rjust(15) for c in COLUMNS))
    if n["no text"]:
        print("articles whose text is gone:", n["no text"])


if __name__ == "__main__":
    main()
