"""Sort the census's regroupings into cases and shapes.

usage: python -I classify.py CATALOG_SQLITE CENSUS_JSONL OUTDIR

Writes OUTDIR/oversplit.jsonl (a record analysis owning several coordinate sets), OUTDIR/undersplit.jsonl (a
coordinate set several record analyses own) and OUTDIR/summary.json.

Oversplit shapes:
- `sign_halves`: the sets are the two halves ns-pond's sign split made of one extracted analysis; not the table
  model's doing.
- `table_and_text`: a table's set and a set read from the text (the text restating the table, mostly).
- `cross_table`: sets from different tables.
- `same_table`: sets the table model made from one table. `boundary` then says what the table prints between
  the sets (the rows with no coordinates between the last row of one and the first of the next), and
  `name_diff` the words that tell their names apart.

Undersplit shapes, from which owner's evidence quotes each point's coordinates:
- `partitioned`: every point is quoted by one owner at most, and at least two owners quote some: the record
  splits the set.
- `shared`: no point is quoted by one owner alone (each by all of them or none): the same peaks for each.
- `mixed`: some points quoted by one owner alone, some by several.
`row_runs` says whether each owner's quoted points are a contiguous run of the table's rows.
"""
from __future__ import annotations

import collections
import json
import re
import sqlite3
import sys
from pathlib import Path

HEMI = re.compile(r"\b(left|right|l|r|lh|rh|bilateral|hemisphere)\b", re.I)
ANAT = re.compile(r"\b(frontal|parietal|temporal|occipital|limbic|insula\w*|cerebell\w*|subcortical|cortical|"
                  r"lobe|brainstem|basal ganglia|thalam\w*|striat\w*|midline|gyrus|cortex|region\w*|"
                  r"prefrontal|cingulate|motor|visual|amygdala|hippocamp\w*)\b", re.I)
THRESH = re.compile(r"(p\s*[<≤=]|fwe|fdr|uncorrected|corrected|threshold|svc|small volume)", re.I)
CLUSTER = re.compile(r"\bcluster\s*\d*|\bpeak\b|\bsub-?peak|\blocal maxim", re.I)
DIRECTION = re.compile(r"[<>]|\bvs\.?\b|\bversus\b|\bminus\b|\bincrease|\bdecrease|\bactivation|\bdeactivation|"
                       r"\bpositive|\bnegative", re.I)


def words(name):
    return set(re.findall(r"[\w<>]+", (name or "").lower()))


def name_diff(names):
    common = set.intersection(*(words(n) for n in names)) if names else set()
    return sorted(set().union(*(words(n) for n in names)) - common)


def diff_kind(names):
    d = " ".join(name_diff(names))
    if not d:
        return "same_name"
    for label, rx in (("threshold", THRESH), ("cluster", CLUSTER), ("hemisphere", HEMI), ("anatomy", ANAT),
                      ("direction", DIRECTION)):
        if rx.search(d):
            return label
    return "other"


def tables_of(path):
    try:
        held = json.loads((Path(path) / "parse" / "parsed_paper.json").read_text("utf-8"))
    except (OSError, ValueError):
        return {}
    return {t.get("table_id"): t for t in held.get("tables") or []}


def rows_of(key):
    return sorted({c[0] for c in key["cells"] if c and c[0] is not None})


def boundary(table, keys):
    """the printed rows with no coordinates between consecutive sets (in row order)"""
    if not table:
        return None
    rows = {r["row"]: r.get("cells") or [] for r in table.get("rows") or []}
    spans = sorted((rows_of(k)[0], rows_of(k)[-1]) for k in keys if rows_of(k))
    between = []
    for (_, end), (start, _) in zip(spans, spans[1:]):
        between.append([" | ".join(c for c in rows.get(r, []) if c) for r in range(end + 1, start)])
    return between


def triple(p):
    return tuple(round(float(v)) for v in p[:3])


def main(catalog, census, outdir):
    out = Path(outdir)
    db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
    sync = {a: json.loads(s or "{}").get("path") for a, s in db.execute(
        "SELECT article_id, summary FROM artifacts WHERE stage='sync' AND status='ok'")}
    C = collections.Counter()
    over = open(out / "oversplit.jsonl", "w")
    under = open(out / "undersplit.jsonl", "w")
    for line in open(census):
        r = json.loads(line)
        if "keys" not in r:
            continue
        keys = {k["key"]: k for k in r["keys"]}
        tables = None
        for a in r["analyses"]:
            ks = [keys[k] for k in a["keys"] if k in keys]
            if len(ks) < 2:
                continue
            origins = {k["origin"] for k in ks}
            tids = {k["table_id"] for k in ks if k["origin"] == "table"}
            originals = {(k.get("split") or {}).get("original_analysis") for k in ks}
            halves = {(k.get("split") or {}).get("half") for k in ks}
            case = {"article_id": r["article_id"], "record_analysis": a["id"], "record_name": a["name"],
                    "kind": a["kind"], "outcome": a["outcome"], "keys": [k["key"] for k in ks],
                    "names": [k["name"] for k in ks], "tables": sorted(t for t in tids if t),
                    "n_points": [len(k["points"]) for k in ks], "roles": [k["role"] for k in ks]}
            if "inverse" in halves and (originals & set(keys)):
                rest = [k for k in ks if (k.get("split") or {}).get("half") != "inverse"
                        and k["key"] not in originals]
                case["shape"] = "sign_halves" if not rest else "sign_halves_plus"
            elif origins == {"table", "text"}:
                case["shape"] = "table_and_text"
            elif origins == {"text"}:
                case["shape"] = "text_only"
            elif len(tids) > 1:
                case["shape"] = "cross_table"
            else:
                case["shape"] = "same_table"
                if tables is None:
                    tables = tables_of(sync.get(r["article_id"]))
                case["boundary"] = boundary(tables.get(next(iter(tids))), ks)
                case["name_kind"] = diff_kind(case["names"])
                case["name_diff"] = name_diff(case["names"])
            C[f"oversplit {case['shape']}"] += 1
            C[f"oversplit points {case['shape']}"] += sum(case["n_points"])
            if case.get("name_kind"):
                C[f"oversplit same_table name_kind {case['name_kind']}"] += 1
            over.write(json.dumps(case) + "\n")
        by_id = {a["id"]: a for a in r["analyses"]}
        for k in r["keys"]:
            if len(k["owners"]) < 2:
                continue
            owners = [by_id[o] for o in k["owners"] if o in by_id]
            cited = {o["id"]: {tuple(t) for t in o["cited"]} for o in owners}
            per_point = [[o for o in cited if triple(p) in cited[o]] for p in k["points"]]
            single = sum(1 for q in per_point if len(q) == 1)
            several = sum(1 for q in per_point if len(q) > 1)
            quoted_owners = {q[0] for q in per_point if len(q) == 1}
            if single and not several and len(quoted_owners) >= 2:
                shape = "partitioned"
            elif not single:
                shape = "shared"
            else:
                shape = "mixed"
            rows = [c[0] for c in k["cells"]] if len(k["cells"]) == len(k["points"]) else None
            runs = None
            if rows and shape in ("partitioned", "mixed"):
                order = [q[0] if len(q) == 1 else None for q in per_point]
                seq = [o for _, o in sorted(zip(rows, order), key=lambda x: (x[0] is None, x[0] or 0)) if o]
                changes = sum(1 for x, y in zip(seq, seq[1:]) if x != y)
                runs = changes == len(set(seq)) - 1
            case = {"article_id": r["article_id"], "key": k["key"], "origin": k["origin"],
                    "table_id": k["table_id"], "set_name": k["name"], "split": bool(k.get("split")),
                    "n_points": len(k["points"]), "owners": [o["id"] for o in owners],
                    "owner_names": [o["name"] for o in owners], "owner_kinds": [o["kind"] for o in owners],
                    "shape": shape, "points_single": single, "points_several": several,
                    "points_unquoted": len(per_point) - single - several, "row_runs": runs,
                    "name_kind": diff_kind([o["name"] for o in owners])}
            C[f"undersplit {k['origin']} {shape}"] += 1
            C[f"undersplit points {k['origin']} {shape}"] += len(k["points"])
            if runs is not None:
                C[f"undersplit {shape} row_runs={runs}"] += 1
            C[f"undersplit {k['origin']} {shape} name_kind {case['name_kind']}"] += 1
            C[f"undersplit owners={min(len(owners), 4)}"] += 1
            under.write(json.dumps(case) + "\n")
    summary = dict(sorted(C.items()))
    (out / "summary.json").write_text(json.dumps(summary, indent=1))
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main(*sys.argv[1:4])
