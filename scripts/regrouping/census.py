"""Census of how the 27B record regroups the coordinate sets of each paper's parse.

usage: python -I census.py CATALOG_SQLITE OUT_JSONL [WORKERS]

Reads the catalog `mode=ro`, each paper's newest ns-27b record (the normalize artifact, else the record),
and the coordinate parse the paper's sync wrote. Writes one line per paper:

- `keys`: each parse analysis (coordinate set) with its table, origin, sign-split half, points, and the
  record analyses that own it: those whose `source_table_analysis` names it, plus the one its
  `coordinate_sets` entry names.
- `analyses`: each record analysis with its name, effect kind, outcome, the keys it owns and the
  coordinates its own evidence quotes (`cited`, three consecutive numbers of a quote, rounded).

A paper whose record names a key its current parse lacks is written with `stale` and no keys: the record read an
earlier parse.
"""
from __future__ import annotations

import gzip
import json
import re
import sqlite3
import sys
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

NUMBER = re.compile(r"[-−–]?\d+(?:\.\d+)?")


def value(x):
    return x.get("value") if isinstance(x, dict) else x


def quotes(x):
    if isinstance(x, dict):
        own = [s.get("text") or "" for s in x.get("spans") or [] if isinstance(s, dict)] \
            if isinstance(x.get("spans"), list) else []
        return own + [q for v in x.values() for q in quotes(v)]
    if isinstance(x, list):
        return [q for v in x for q in quotes(v)]
    return []


def triples(texts):
    out = set()
    for t in texts:
        n = [round(float(v.replace("−", "-").replace("–", "-"))) for v in NUMBER.findall(t or "")]
        out.update(zip(n, n[1:], n[2:]))
    return out


def one(job):
    article_id, blob_path, parse_path, record_keys = job
    out = {"article_id": article_id}
    try:
        record = json.load(gzip.open(blob_path))
        parse = json.loads(Path(parse_path).read_text("utf-8"))
    except (OSError, ValueError) as exc:
        out["error"] = str(exc)[:200]
        return out
    parse_keys = {a.get("key") for a in parse.get("analyses") or []}
    out["parse_id"] = parse.get("parse_id")
    owners: dict[str, set] = {}
    analyses = []
    for a in record.get("analyses") or []:
        if not isinstance(a, dict):
            continue
        sta = value(a.get("source_table_analysis"))
        effect = a.get("effect") or {}
        analyses.append({
            "id": a.get("local_id"), "name": value(a.get("name")), "sta": sta,
            "kind": value(effect.get("kind")) if isinstance(effect, dict) else None,
            "outcome": value(a.get("outcome")), "definition": value(a.get("definition")),
            "cited": sorted(triples(quotes(a)))})
        if sta:
            owners.setdefault(sta, set()).add(a.get("local_id"))
    for s in record.get("coordinate_sets") or []:
        if isinstance(s, dict) and s.get("local_id"):
            owners.setdefault(s["local_id"], set())
            if s.get("analysis"):
                owners[s["local_id"]].add(s["analysis"])
    named = set(owners) | set(record_keys or [])
    missing = sorted(k for k in named if k not in parse_keys)
    if missing:
        out["stale"] = len(missing)
        return out
    keys = []
    for a in parse.get("analyses") or []:
        k = a.get("key")
        keys.append({
            "key": k, "origin": a.get("origin"), "table_id": a.get("table_id"), "name": a.get("name"),
            "role": a.get("role"), "split": a.get("split"), "derived_from": a.get("derived_from"),
            "cells": [(c.get("row"), c.get("column_group")) for c in a.get("cells") or []],
            "points": [[*(p.get("coordinates") or [])[:3]] for p in a.get("points") or []],
            "owners": sorted(o for o in owners.get(k, ()) if o)})
    by_analysis: dict[str, list] = {}
    for k in keys:
        for o in k["owners"]:
            by_analysis.setdefault(o, []).append(k["key"])
    for a in analyses:
        a["keys"] = by_analysis.get(a["id"], [])
    out.update(keys=keys, analyses=analyses)
    return out


def main(catalog: str, out_path: str, workers: int = 8) -> None:
    db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
    blobs = Path(catalog).parent / "blobs"
    rec = {a: (blob, json.loads(s or "{}").get("parse_keys")) for a, blob, s in db.execute(
        "SELECT article_id, blob, summary FROM artifacts WHERE stage='record' AND source='ns-27b' AND status='ok'")}
    norm = dict(db.execute(
        "SELECT article_id, blob FROM artifacts WHERE stage='normalize' AND source='ns-27b' AND status='ok'"))
    sync = {a: json.loads(s or "{}").get("path") for a, s in db.execute(
        "SELECT article_id, summary FROM artifacts WHERE stage='sync' AND status='ok'")}
    jobs = []
    for a, (blob, keys) in rec.items():
        b = norm.get(a) or blob
        if not b or not sync.get(a):
            continue
        jobs.append((a, str(blobs / b[:2] / f"{b}.json.gz"), f"{sync[a]}/parse/coordinate_parse.json", keys))
    print(f"{len(jobs)} papers with a record and a sync", file=sys.stderr)
    with open(out_path, "w") as f, ProcessPoolExecutor(workers) as pool:
        for i, r in enumerate(pool.map(one, jobs, chunksize=64)):
            f.write(json.dumps(r) + "\n")
            if i % 5000 == 0:
                print(i, file=sys.stderr, flush=True)


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 8)
