"""Candidate corrective training rows for the table model from the record's regroupings.

usage: py.sh -I build_candidates.py CATALOG_SQLITE WORKDIR

Reads WORKDIR/out/{census,undersplit,oversplit}.jsonl (census.py, classify.py) and writes
WORKDIR/candidates/<kind>.jsonl, one row per table in the nu-tables training format (`article_id`, `source`,
`table_id`, `title`, `abstract`, `caption`, `footer`, `coordinate_space`, `table_serialised`, `n_analyses`,
`target_json`, `origin`, `kind`), plus `regroup`: what changed, the table model's own answer
(`before_json`) and the checks each row passed or failed (`checks`).

The input is rebuilt as the analyses stage built it: the extraction triage judged, the table's raw markup
serialised by `CreateAnalysesService._serialise`, and the metadata's title and abstract. The table model's
answer is the analyses stage's output for the table with ns-pond's sign splits undone (the inverse half's
values negated back and its points returned to their printed rows).

Kinds:
- `split` (undersplit): one table set the record gives to several analyses, each quoting its own rows. The
  set becomes one analysis per record analysis, named `<set name> — <qualifier>` when the record names it
  `<set name> (<qualifier>)`.
- `merge` (oversplit): several sets of one table the record makes one analysis. They become one analysis,
  at the first set's place, named by the first set's name less the words the sets do not share.

Checks (all recorded, none filtered here):
- `points_kept`: the corrected answer holds the same points as the table model's;
- `printed`: every point's x, y, z are three consecutive numbers of one serialised line;
- `qualifier_printed` (split): each qualifier is printed in the table, caption or footer;
- `runs` (split): each analysis's rows are one contiguous run of the table's rows;
- `unassigned` (split): points no record analysis quotes, placed with the run they sit in.
"""
from __future__ import annotations

import gzip
import json
import re
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path

from ingestion_workflow.pipeline.stages.analyses import metadata_read
from ingestion_workflow.services.create_analyses import CreateAnalysesService

NUMBER = re.compile(r"[-−–]?\d+(?:\.\d+)?")
SIGNED_OUT = re.compile(r"\s*\(inverse\)$")


def number(v):
    if isinstance(v, float) and v.is_integer():
        return int(v)
    return v


def tri(p):
    return tuple(round(float(v)) for v in p[:3])


def line_triples(text):
    out = set()
    for line in text.split("\n"):
        n = [round(float(v.replace("−", "-").replace("–", "-"))) for v in NUMBER.findall(line)]
        out.update(zip(n, n[1:], n[2:]))
    return out


class Catalog:
    def __init__(self, path):
        self.db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        self.blobs = Path(path).parent / "blobs"

    def payload(self, blob):
        with gzip.open(self.blobs / blob[:2] / f"{blob}.json.gz") as f:
            return json.load(f)

    def one(self, stage, article_id, source=None):
        q = "SELECT source, blob, summary FROM artifacts WHERE stage=? AND article_id=? AND status='ok'"
        rows = self.db.execute(q, (stage, article_id)).fetchall()
        rows = [r for r in rows if source is None or r[0] == source]
        return rows[0] if rows else None


def table_input(cat, article_id, table_id):
    """(fields of the training row's input, source) as the analyses stage built them, or (None, why)"""
    tri_row = cat.one("triage", article_id)
    if not tri_row:
        return None, "no triage"
    source = json.loads(tri_row[2] or "{}").get("source")
    ext = cat.one("extract", article_id, source)
    if not ext or not ext[1]:
        return None, "no extraction"
    tables = {t.get("table_id"): t for t in cat.payload(ext[1]).get("tables") or []}
    t = tables.get(table_id)
    if t is None:
        return None, "table not in the extraction triage judged"
    try:
        raw = Path(t["raw_content_path"]).read_text(encoding="utf-8", errors="ignore")
    except (OSError, KeyError):
        return None, "raw table missing"
    meta = cat.one("metadata", article_id)
    read = metadata_read(cat.payload(meta[1]) if meta and meta[1] else None)
    return {"source": source, "title": str(read["title"]) if read["title"] else None,
            "abstract": read["abstract"], "caption": t.get("caption") or "", "footer": t.get("footer") or "",
            "table_serialised": CreateAnalysesService._serialise(raw, table_id)}, None


def model_answer(cat, article_id, table_id, parse_sets):
    """The table model's answer for the table as [(name, [point...], measure, [parse keys])], space; points as
    [x, y, z, stat_type, stat_value, cluster_size, row]. Sign splits undone. None when the analyses stage's
    output and the parse disagree."""
    row = cat.one("analyses", article_id)
    if not row or not row[1]:
        return None, "no analyses output"
    table = cat.payload(row[1]).get(table_id)
    if not table:
        return None, "table not in the analyses output"
    found = table.get("analyses") or []
    if len(found) != len(parse_sets):
        return None, f"analyses output has {len(found)} sets, the parse {len(parse_sets)}"
    merged, index_of = [], {}
    for i, (a, k) in enumerate(zip(found, parse_sets)):
        coords = a.get("coordinates") or []
        if [tri((c["x"], c["y"], c["z"])) for c in coords] != [tri(p) for p in k["points"]]:
            return None, "analyses output and parse points differ"
        rows = [c[0] for c in k["cells"]] if len(k["cells"]) == len(coords) else [None] * len(coords)
        split = (a.get("metadata") or {}).get("split") or {}
        pts = []
        for c, r in zip(coords, rows):
            v = c.get("statistic_value")
            if split.get("half") == "inverse" and isinstance(v, (int, float)) and not isinstance(v, bool):
                v = -v
            pts.append([number(c["x"]), number(c["y"]), number(c["z"]), c.get("statistic_type"), number(v),
                        number(c.get("cluster_size")), r])
        measure = next((c.get("cluster_measure") for c in coords if c.get("cluster_measure")), None)
        if split.get("half") == "inverse":
            j = index_of.get(split.get("original_index"))
            if j is None:
                return None, "inverse half without its original"
            merged[j][1].extend(pts)
            merged[j][3].append(k["key"])
            merged[j][1].sort(key=lambda p: (p[6] is None, p[6] if p[6] is not None else 0))
            continue
        if split.get("half") == "original":
            index_of[split.get("index")] = len(merged)
        merged.append([a.get("name"), pts, measure, [k["key"]]])
    return (merged, table.get("coordinate_space")), None


def target(space, analyses):
    return json.dumps({"space": space, "analyses": [
        {"name": n, "points": [p[:6] for p in pts], "measure": m} for n, pts, m, _ in analyses]},
        ensure_ascii=False, separators=(",", ":"))


def qualifier(set_name, record_name):
    s, r = (set_name or "").strip(), (record_name or "").strip()
    s = SIGNED_OUT.sub("", s)
    if r.startswith(s + " (") and r.endswith(")"):
        return r[len(s) + 2:-1]
    return None


def norm(s):
    return re.sub(r"\s+", " ", (s or "").replace("−", "-").replace("–", "-")).strip().lower()


def common_name(names):
    first = names[0] or ""
    shared = set.intersection(*(set(re.findall(r"\w+", (n or "").lower())) for n in names))
    kept = [w for w in re.split(r"(\s+)", first) if not re.findall(r"\w+", w.lower()) or
            all(x in shared for x in re.findall(r"\w+", w.lower()))]
    name = re.sub(r"\s+", " ", "".join(kept)).strip(" —-–:,;()")
    return name or first


def apply(kind, c, after, by_id):
    """Apply one fix to `after` in place; its checks, or None when its sets are not in the answer."""
    checks = {}
    if kind == "split":
        pos = next((i for i, a in enumerate(after) if c["key"] in a[3]), None)
        if pos is None:
            return None
        name, pts, measure, akeys = after[pos]
        owners = [by_id[o] for o in c["owners"] if o in by_id]
        cited = [{tuple(t) for t in o["cited"]} for o in owners]
        who = []
        for p in pts:
            hit = [i for i, cs in enumerate(cited) if tri(p) in cs]
            who.append(hit[0] if len(hit) == 1 else None)
        # an unquoted point goes with the run it sits in: the owner of the nearest quoted point above it
        filled, last = [], None
        for w in who:
            filled.append(w if w is not None else last)
            last = filled[-1]
        first_owner = next((w for w in who if w is not None), None)
        filled = [first_owner if w is None else w for w in filled]
        quals = [qualifier(name, o["name"]) for o in owners]
        parts = []
        for i, o in enumerate(owners):
            mine = [p for p, w in zip(pts, filled) if w == i]
            if mine:
                parts.append([f"{SIGNED_OUT.sub('', name)} — {quals[i]}" if quals[i] else o["name"], mine,
                              measure, akeys])
        parts.sort(key=lambda a: min((p[6] for p in a[1] if p[6] is not None), default=0))
        checks.update(runs=sum(1 for x, y in zip(filled, filled[1:]) if x != y) == len(set(filled)) - 1,
                      qualifier_named=all(quals), qualifiers=[q for q in quals if q],
                      unassigned=sum(1 for w in who if w is None), owners=len(owners),
                      owners_with_points=len(parts), shape=c["shape"])
        after[pos:pos + 1] = parts
        return checks
    idx = [i for i, a in enumerate(after) if set(a[3]) & set(c["keys"])]
    if len(idx) < 2:
        return None
    members = [after[i] for i in idx]
    pts = sorted((p for m in members for p in m[1]), key=lambda p: (p[6] is None, p[6] if p[6] is not None else 0))
    name = common_name([m[0] for m in members])
    merged = [name, pts, members[0][2], [k for m in members for k in m[3]]]
    after[:] = [merged if i == idx[0] else a for i, a in enumerate(after) if i not in idx[1:]]
    checks.update(contiguous=idx == list(range(idx[0], idx[-1] + 1)), renamed=name != members[0][0],
                  members=len(members))
    return checks


def main(catalog, work):
    work = Path(work)
    cat = Catalog(catalog)
    census = {}
    under = defaultdict(list)
    over = defaultdict(list)
    for line in open(work / "out" / "undersplit.jsonl"):
        c = json.loads(line)
        if c["origin"] == "table" and c["shape"] in ("partitioned", "mixed"):
            under[c["article_id"]].append(c)
    for line in open(work / "out" / "oversplit.jsonl"):
        c = json.loads(line)
        if c["shape"] == "same_table":
            over[c["article_id"]].append(c)
    wanted = set(under) | set(over)
    for line in open(work / "out" / "census.jsonl"):
        r = json.loads(line)
        if r["article_id"] in wanted:
            census[r["article_id"]] = r
    outdir = work / "candidates"
    outdir.mkdir(exist_ok=True)
    files = {k: open(outdir / f"{k}.jsonl", "w") for k in ("split", "merge", "both")}
    skipped = open(outdir / "skipped.jsonl", "w")
    tally = Counter()
    for article_id in sorted(wanted):
        r = census[article_id]
        by_id = {a["id"]: a for a in r["analyses"]}
        cases_by_table = defaultdict(list)
        keys = {k["key"]: k for k in r["keys"]}
        for c in under.get(article_id, []):
            cases_by_table[c["table_id"]].append(("split", c))
        for c in over.get(article_id, []):
            cases_by_table[keys[c["keys"][0]]["table_id"]].append(("merge", c))
        for table_id, cases in cases_by_table.items():
            for kind, c in cases:
                tally[f"{kind} cases"] += 1
            parse_sets = [k for k in r["keys"] if k["table_id"] == table_id and k["origin"] == "table"]
            answer, why = model_answer(cat, article_id, table_id, parse_sets)
            if answer is None:
                tally[f"skipped: {why}"] += len(cases)
                skipped.write(json.dumps({"article_id": article_id, "table_id": table_id, "why": why}) + "\n")
                continue
            fields, why = table_input(cat, article_id, table_id)
            if fields is None:
                tally[f"skipped: {why}"] += len(cases)
                skipped.write(json.dumps({"article_id": article_id, "table_id": table_id, "why": why}) + "\n")
                continue
            analyses, space = answer
            printed = line_triples(fields["table_serialised"])
            context = norm(" ".join([fields["table_serialised"], fields["caption"], fields["footer"]]))
            before = target(space, analyses)
            after, done = [list(a) for a in analyses], []
            for kind, c in sorted(cases, key=lambda x: x[0] != "split"):
                checks = apply(kind, c, after, by_id)
                if checks is None:
                    tally[f"skipped: {kind} set not in the answer"] += 1
                    continue
                done.append({"kind": kind, "case": c, "checks": checks})
            if not done:
                continue
            before_pts = Counter(tri(p) for a in analyses for p in a[1])
            after_pts = Counter(tri(p) for a in after for p in a[1])
            table_checks = {"points_kept": before_pts == after_pts, "printed": all(t in printed for t in after_pts)}
            for d in done:
                d["checks"]["qualifier_printed"] = d["checks"].get("qualifier_printed") is not False and (
                    d["kind"] != "split" or all(norm(q) in context for q in d["checks"]["qualifiers"]))
            kinds = sorted({d["kind"] for d in done})
            row = {"article_id": article_id, **fields, "table_id": table_id, "coordinate_space": space,
                   "n_analyses": len(after), "target_json": target(space, after),
                   "origin": "record-regroup", "kind": "coordinates",
                   "regroup": {"kinds": kinds, "fixes": done, "before_json": before, "checks": table_checks}}
            name = kinds[0] if len(kinds) == 1 else "both"
            files[name].write(json.dumps(row, ensure_ascii=False) + "\n")
            tally[f"{name} rows"] += 1
            tally[f"{name} fixes"] += len(done)
            tally[f"{name} rows points_kept+printed"] += all(table_checks.values())
    (outdir / "build_summary.json").write_text(json.dumps(dict(sorted(tally.items())), indent=1))
    print(json.dumps(dict(sorted(tally.items())), indent=1))


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2])
