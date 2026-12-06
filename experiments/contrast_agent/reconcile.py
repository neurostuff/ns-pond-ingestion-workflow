"""Qwen3.8 reconciles a paper's record and coordinate parse into one audited list of analyses (H25).

    python -I reconcile.py build OUT_CASES.jsonl           # Stroop gold papers + adjudicator tables (CPU, read-only)
    python -I reconcile.py run CASES.jsonl OUT.jsonl --model M --url U
    python -I reconcile.py score CASES.jsonl OUT.jsonl

Each paper has two extractions that should describe the same analyses: the record (an LLM extraction: names,
conditions, groups, effect cells, and links to coordinate sets) and the coordinate parse (the table model's sets of
table rows or text points). The judges built so far each settle one disagreement between them (row grouping,
re-links, the contrast label, the group design). Here one pass per paper settles them together: Qwen reads the
focus tables, the parse's sets on them, the record analyses that touch them (with their evidence located in the
main text) and the paper, and returns the analyses the paper really reports, each with its sides, design, rows,
the parse sets and record analyses it corresponds to, what it overrides, and verbatim quotes.

Gold: the 30 hand-checked Stroop incongruent > congruent analyses (verdicts-stroop-inc-con-claude.json) and the 88
judged table groupings of PR #286 (adjudicate-cases.jsonl). Nothing is written back to the catalog.
"""
import argparse, collections, gzip, json, re, sqlite3, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402
from relink import triples  # noqa: E402

C = "/data/alejandro/projects/ns-pond/catalog"
DATA = Path("/data/alejandro/projects/ns-pond/data")
V = lambda x: (x.get("value") if isinstance(x, dict) else x)
norm = lambda s: re.sub(r"\W+", " ", str(s or "")).strip().lower()
SCOPES = ("whole_brain", "roi", "small_volume", "partial_coverage", "unclear")
DESIGNS = ("within", "interaction", "group_at_condition", "group_main", "correlation", "conjunction", "other")
MAX_ROWS, MAX_RECORD = 80, 25

SYSTEM = """A neuroimaging paper has two automated extractions that should describe the same analyses, and both
can be wrong:
- the record: analyses with names, conditions, groups and effect cells (positive side minus negative side),
  linked to coordinate sets by key;
- the coordinate parse: coordinate sets the table model cut from the tables (rows) or the text.
Reconcile them into the analyses the paper really reports for the tables and text you are shown. An analysis is
one statistical result the authors computed and report as its own finding -- one contrast, group comparison,
seed map, test or direction, usually one thresholded map; all its peaks belong to it however the table lays
them out (cluster numbers, regions, hemispheres, subpeaks and threshold tiers only sort one result's peaks). A
split makes one experiment look like several; a merge mixes effects; a reversed direction flips a finding.

Work from the paper, not the extractions: start at the record's evidence passages and the tables, then read
(grep_paper, read_paper) the methods that define the task, conditions, groups and design, and the results text.
For each analysis give: its name in the paper's words; the task; positive and negative sides (the conditions or
groups compared, the larger first as reported; null negative for a correlation or a one-sample effect); the
design -- `within` (conditions or states of the same participants, including a contrast held at one group or
pooled over groups), `interaction` (a group difference in a within-subject contrast), `group_at_condition`
(groups compared within one condition or vs baseline), `group_main` (groups over the whole task),
`correlation`, `conjunction`, `other`; its spatial scope -- `whole_brain` (a voxelwise search of the whole
brain), `roi` (values or peaks within predefined regions: ROI analyses, centres of mass of ROIs, ROI-to-ROI
connectivity), `small_volume` (peaks reported only after small-volume correction in an a priori mask or sphere),
`partial_coverage` (the acquisition or mask covers part of the brain), or `unclear` -- read from the methods,
the caption and the footer, since table names often do not say; its rows per table (or its text sentence ids); the parse set keys and the
record analysis ids that correspond to it (empty when none does); `overrides`: what you changed and why (a
wrong name, reversed sides, a set split or merged, a wrong link); and quotes that settle it. Every record
analysis listed must appear in some analysis or in `record_not_found` with the reason. At most {max_calls} tool
calls. Submit
{{"analyses": [{{"name": "...", "task": "...", "positive": "...", "negative": "... or null", "design": "...",
"scope": "...", "scope_quote": "<exact text that shows the scope>",
"rows": {{"<table id>": [<row numbers>]}}, "text_sids": [<sentence ids>], "parse_sets": ["analysis#..."],
"record_analyses": ["<record id>"], "overrides": ["..."], "quotes": [{{"quote": "...", "ref": "<sid or table id>"}}]}}],
"record_not_found": [{{"id": "<record id>", "why": "..."}}]}}"""


def catalog():
    return sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)


def base_of(cat, art):
    s = cat.execute("select summary from artifacts where article_id=? and stage='sync'", (art,)).fetchone()
    return json.loads(s[0]).get("base_study_id") if s else None


def spans_of(x):
    ev = (x or {}).get("evidence") or {} if isinstance(x, dict) else {}
    return [{"text": s.get("text", ""), "start": s.get("start_char")} for st in ev.get("sets") or [] for s in st.get("spans") or []]


def paper_material(cat, art):
    base = base_of(cat, art)
    d = DATA / str(base) / "parse"
    if not base or not (d / "coordinate_parse.json").exists() or not (d / "parsed_paper.json").exists():
        return None
    cp = json.loads((d / "coordinate_parse.json").read_text())
    pp = json.loads((d / "parsed_paper.json").read_text())
    rec = P.record_of(art)
    return {"base": base, "sets": cp.get("analyses") or [], "tables": {t["table_id"]: t for t in pp.get("tables") or []},
            "record": rec, "title": (pp.get("header") or {}).get("title") if isinstance(pp.get("header"), dict) else None}


def set_rows(s):
    return sorted({c.get("row") for c in s.get("cells") or [] if c.get("row") is not None}) or \
        sorted({p.get("row") for p in s.get("points") or [] if p.get("row") is not None})


def record_sets(rec, aid):
    return [c.get("local_id") for c in rec.get("coordinate_sets") or [] if c.get("analysis") == aid]


def packet(art, m, focus_tables, focus_records):
    """What Qwen reads, plus what the check needs (valid keys, ids, rows)."""
    rec, sets = m["record"] or {}, m["sets"]
    focus_tables = [t for t in focus_tables if t in m["tables"]][:3]
    shown = [s for s in sets if s.get("table_id") in focus_tables]
    if not focus_tables:
        shown = [s for s in sets if s.get("origin") == "text"][:12]
    keys = {s["key"] for s in shown}
    pts = {tuple(float(v) for v in (p.get("coordinates") or [])) for s in shown for p in s.get("points") or []}
    an = {a["local_id"]: a for a in rec.get("analyses") or []}
    pick = list(dict.fromkeys(focus_records))
    for aid, a in an.items():
        if aid in pick:
            continue
        linked = set(record_sets(rec, aid)) & keys
        quoted = set().union(*(triples(x["text"]) for x in spans_of(a.get("name")) + spans_of(a.get("definition"))), set())
        if linked or len(quoted & pts) >= 1:
            pick.append(aid)
    pick = [p for p in pick if p in an][:MAX_RECORD]
    md = [f"Paper: {m['title']}", ""]
    rows_ok = {}
    for tid in focus_tables:
        t = m["tables"][tid]
        rows = t.get("rows") or []
        rows_ok[tid] = [r["row"] for r in rows]
        md += [f"## Table `{tid}`", f"Caption: {t.get('caption') or ''}", f"Footer: {t.get('footer') or ''}"]
        if t.get("column_headings"):
            md.append("Column headings: " + " | ".join(map(str, t["column_headings"])))
        md += ["Rows (row number: cells):", "```"]
        md += [f"r{r['row']}: " + " | ".join(str(c)[:160] for c in r.get("cells") or []) for r in rows[:MAX_ROWS]]
        if len(rows) > MAX_ROWS:
            md.append(f"... {len(rows) - MAX_ROWS} more rows")
        md += ["```", ""]
    md += ["## Coordinate sets the parse made from these", ""]
    for s in shown:
        where = f"rows {set_rows(s)} of `{s.get('table_id')}`" if s.get("origin") == "table" else \
            f"text, points {[p.get('coordinates') for p in s.get('points') or []][:6]}"
        md.append(f"- `{s['key']}` \"{s.get('name')}\": {where}")
    md += ["", "## Record analyses that touch them", ""]
    db = P.dbs()["records"]
    for aid in pick:
        a = an[aid]
        cells = [(c.get("term"), V(c.get("level")), V(c.get("direction"))) for c in (a.get("effect") or {}).get("cells") or []]
        gname = {g.get("local_id"): V(g.get("name")) for g in rec.get("groups") or []}
        linked = record_sets(rec, aid)
        md += [f"### `{aid}` \"{V(a.get('name'))}\"",
               f"definition: {str(V(a.get('definition')) or '')[:300]}",
               f"cells (term, level, direction): {cells[:8]}",
               f"groups: {[gname.get(g.get('group')) for g in a.get('groups') or []]}",
               f"linked sets: {[(k, 'in current parse' if k in {x['key'] for x in sets} else 'not in current parse') for k in linked]}"]
        ctx = P.evidence_context(db, art, spans_of(a.get("name")) + spans_of(a.get("definition")))
        if ctx:
            md += ["evidence in the paper:", "\n".join(ctx)[:1200]]
        md.append("")
    return {"article": art, "packet": "\n".join(md), "focus_tables": focus_tables, "rows_ok": rows_ok,
            "set_keys": sorted(keys), "set_rows": {s["key"]: set_rows(s) for s in shown},
            "record_ids": pick, "focus_records": [p for p in focus_records if p in an]}


def build(out):
    cat, cases = catalog(), []
    gold = json.load(open(A.WORK / "runs" / "verdicts-stroop-inc-con-claude.json"))
    for g in gold:
        m = paper_material(cat, g["article"])
        if not m:
            continue
        rec = m["record"] or {}
        a = next((x for x in rec.get("analyses") or [] if x["local_id"] == g["analysis"]), {})
        tids = [s.get("table_id") for s in m["sets"] if s["key"] in set(record_sets(rec, g["analysis"])) and s.get("table_id")]
        quoted = set().union(*(triples(x["text"]) for x in spans_of(a.get("name")) + spans_of(a.get("definition"))), set())
        tids += [s.get("table_id") for s in m["sets"] if s.get("table_id") and quoted & {
            tuple(float(v) for v in (p.get("coordinates") or [])) for p in s.get("points") or []}]
        c = packet(g["article"], m, list(dict.fromkeys(tids)), [g["analysis"]])
        cases.append({**c, "set": "stroop", "gold": g})
    for k in map(json.loads, open(A.WORK / "runs" / "adjudicate-cases.jsonl")):
        tid = re.search(r"^(?:## )?Table `([^`]+)`", k["packet"], re.M)
        m = paper_material(cat, k["article"])
        if not m or not tid or tid.group(1) not in m["tables"]:
            continue
        c = packet(k["article"], m, [tid.group(1)], [])
        answers, by = {}, "rows" if k["set"] == "design" else "coords"
        for lab in "AB":
            blk = re.search(rf"^## Answer {lab}\n(.*?)(?=^## |\Z)", k["packet"], re.M | re.S)
            body = blk.group(1) if blk else ""
            if by == "rows":
                answers[k["answers"][lab]] = [[int(x) for x in g.split(",") if x.strip()]
                                              for g in re.findall(r"rows \[([0-9, ]*)\]", body)]
            else:
                answers[k["answers"][lab]] = [[list(map(float, t)) for t in re.findall(r"\((-?[\d.]+), (-?[\d.]+), (-?[\d.]+)\)", line)]
                                              for line in body.splitlines() if line.startswith("- ")]
        row_coords = collections.defaultdict(list)
        for s_ in m["sets"]:
            if s_.get("table_id") == tid.group(1):
                for q in s_.get("points") or []:
                    if q.get("row") is not None and q.get("coordinates"):
                        row_coords[str(q["row"])].append([float(v) for v in q["coordinates"]])
        c["row_coords"] = row_coords
        c["grade_by"] = by
        cases.append({**c, "set": "tables:" + k["set"], "gold": {"case": k["case"], "right": k["right"],
                                                                 "answers": answers, "rules_grouping": k["rules_grouping"]}})
    with open(out, "w") as f:
        for c in cases:
            f.write(json.dumps(c, ensure_ascii=False) + "\n")
    n = collections.Counter(c["set"] for c in cases)
    print(len(cases), "cases", dict(n), "| packet chars median",
          sorted(len(c["packet"]) for c in cases)[len(cases) // 2], "max", max(len(c["packet"]) for c in cases))


def item(c, args):
    paper = A.Paper(P.dbs()["records"], c["article"])
    hay = norm(c["packet"] + " " + " ".join(t for _, _, t in paper.sents))
    tools = [A.TOOLS[0], A.TOOLS[1], P.tool("submit", "Submit the reconciled analyses.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8))}
    keys, rids = set(c["set_keys"]), set(c["record_ids"])

    def check(ans):
        if not isinstance(ans, dict) or not isinstance(ans.get("analyses"), list) or not ans["analyses"]:
            return ["submit {analyses: [...], record_not_found: [...]}"]
        p, seen = [], set()
        for i, x in enumerate(ans["analyses"]):
            tag = x.get("name") or f"analysis {i}"
            if x.get("design") not in DESIGNS:
                p.append(f"{tag}: design must be one of {', '.join(DESIGNS)}")
            if x.get("scope") not in SCOPES:
                p.append(f"{tag}: scope must be one of {', '.join(SCOPES)}")
            elif x["scope"] != "unclear" and (len(norm(x.get("scope_quote"))) < 10 or norm(x.get("scope_quote"))[:100] not in hay):
                p.append(f"{tag}: scope_quote must be verbatim text (methods, caption or footer) that shows the scope")
            p += [f"{tag}: {k} is not a parse set key shown" for k in x.get("parse_sets") or [] if k not in keys]
            p += [f"{tag}: {r} is not a record analysis id shown" for r in x.get("record_analyses") or [] if r not in rids]
            for tid, rows in (x.get("rows") or {}).items():
                if tid not in c["rows_ok"]:
                    p.append(f"{tag}: table {tid} is not shown")
                else:
                    p += [f"{tag}: row {r} is not a row of {tid}" for r in rows or [] if r not in c["rows_ok"][tid]]
            bad = [q.get("quote") for q in x.get("quotes") or [] if isinstance(q, dict)
                   and norm(q.get("quote"))[:100] not in hay]
            if bad:
                p.append(f"{tag}: quotes not verbatim in the tables or paper: {bad[:2]}")
            if not x.get("quotes"):
                p.append(f"{tag}: give at least one verbatim quote")
            seen |= set(x.get("record_analyses") or [])
        seen |= {r.get("id") for r in ans.get("record_not_found") or [] if isinstance(r, dict)}
        miss = rids - seen
        if miss:
            p.append(f"record analyses not placed (put each in an analysis or in record_not_found): {sorted(miss)}")
        return p
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), c["packet"][:60000], tools, handlers, check,
                               args, args.max_calls)
    return {"article": c["article"], "set": c["set"], "key": (c["gold"].get("case") or c["gold"].get("analysis")),
            "finish": finish, "answer": ans, "trace": trace}


def run(cases, out, args):
    done = {(x["article"], x["key"]) for x in map(json.loads, open(out))} if Path(out).exists() else set()
    jobs = [c for c in map(json.loads, open(cases))
            if (c["article"], c["gold"].get("case") or c["gold"].get("analysis")) not in done]
    print(len(jobs), "papers", flush=True)
    with open(out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda c: item(c, args), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["set"], r["article"], r["finish"], len((r["answer"] or {}).get("analyses") or []), flush=True)


def partition(groups, involved):
    return frozenset(frozenset(g) & involved for g in groups if frozenset(g) & involved) if groups else None


def stroop_label(x):
    """Derived verdict of a reconciled analysis against the pool (colour-word Stroop, incongruent > congruent)."""
    if not x:
        return "missing", False
    task, pos, neg = str(x.get("task") or "").lower(), str(x.get("positive") or "").lower(), str(x.get("negative") or "").lower()
    variant = re.search(r"count|numer|emotion|spatial|face|auditor|crossmodal|word.?picture|number", task)
    ok_task = "stroop" in task and not variant
    ok_sides = bool(re.search(r"incongru", pos)) and bool(re.search(r"\bcongru", neg)) and not re.search(
        r"incongru|neutral|fixat|rest|baseline", neg) and not re.search(r"semantic|response|stimulus", pos)
    ok_design = x.get("design") == "within"
    label = "correct" if ok_task and ok_sides and ok_design else "wrong"
    usable = label == "correct" and bool(x.get("parse_sets") or any(x.get("rows", {}).values()) or x.get("text_sids"))
    return label, usable


def score(cases, out):
    import verify_contrast as VC
    first = lambda s: str(s or "").split(":")[0].split(" ")[0].strip().lower()
    case = {(c["article"], c["gold"].get("case") or c["gold"].get("analysis")): c for c in map(json.loads, open(cases))}
    t = collections.defaultdict(collections.Counter)
    for r in map(json.loads, open(out)):
        c = case.get((r["article"], r["key"]))
        if not c:
            continue
        a, g = r.get("answer") or {}, c["gold"]
        t[c["set"]]["n"] += 1
        t[c["set"]]["finish=" + r["finish"]] += 1
        if c["set"] == "stroop":
            x = next((y for y in a.get("analyses") or [] if g["analysis"] in (y.get("record_analyses") or [])), None)
            label, usable = stroop_label(x)
            gl = VC.label_verdict(g, first)
            gu = gl == "correct" and first(g.get("coordinates")) == "yes"
            t["stroop"]["label_agrees"] += (label == "correct") == (gl == "correct")
            t["stroop"]["usable_agrees"] += usable == gu
            t["stroop"]["focus_placed"] += x is not None
            if x:
                t["stroop"]["scope=" + str(x.get("scope"))] += 1
        else:
            tid = c["focus_tables"][0]
            mine = [y.get("rows", {}).get(tid) or [] for y in a.get("analyses") or []]
            if c.get("grade_by") == "coords":
                rc = c.get("row_coords") or {}
                mine = [[tuple(q) for r_ in grp for q in rc.get(str(r_), [])] for grp in mine]
                g = {**g, "answers": {k_: [[tuple(q) for q in gr] for gr in v_] for k_, v_ in g["answers"].items()}}
            involved = frozenset(r_ for grp in g["answers"].values() for gr in grp for r_ in gr)
            right = [k for k, v in g["right"].items() if v == "yes"]
            want = [partition(g["answers"][k], involved) for k in right if g["answers"].get(k)]
            if not want and g.get("rules_grouping"):
                want = [partition([x["rows"] for x in g["rules_grouping"]], involved)]
            if want:
                t[c["set"]]["gradable"] += 1
                t[c["set"]]["grouping_right"] += partition(mine, involved) in want
    for k, v in sorted(t.items()):
        print(k, dict(v))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "run", "score"]); ap.add_argument("a"); ap.add_argument("b", nargs="?")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=12000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=8)
    args = ap.parse_args()
    {"build": lambda: build(args.a), "run": lambda: run(args.a, args.b, args),
     "score": lambda: score(args.a, args.b)}[args.mode]()


if __name__ == "__main__":
    main()
