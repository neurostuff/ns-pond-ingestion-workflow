"""Qwen3.8 reads the paper to say what a "group x condition" analysis really is (H24).

    python -I group_judge.py build SHAPES.json CASES.jsonl     # stratified sample with the record's groups and cells (CPU)
    python -I group_judge.py run CASES.jsonl OUT.jsonl --model M --url U
    python -I group_judge.py summary CASES.jsonl OUT.jsonl

The catalog's design normalizer marks an analysis `group_by_condition` when an effect term's levels are groups.
Its cells then say more than the canonical keeps: a group term crossed with a two-sided condition term is an
interaction; a group term with one held condition level is a group difference within that condition; a group term
alone is a group difference over the task; a term whose two "groups" are one participant group is a
within-subject factor (drug on vs off, session). Strata follow `scratch/group_cells2.py`'s shapes, plus the
canonicals whose two groups are the same (`A > A`) and those whose condition is only `task > ...`.
"""
import argparse, collections, gzip, json, random, re, sqlite3, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

C = "/data/alejandro/projects/ns-pond/catalog"
V = lambda x: (x.get("value") if isinstance(x, dict) else x)
DESIGNS = ("interaction", "group_at_condition", "group_main", "within_subject", "not_group", "unclear")

SYSTEM = """An extraction pipeline labelled one neuroimaging analysis; its label may or may not say it compares
groups of participants. Verify what
the paper really did from its main text, not from the record: start at the evidence passages you are given, then
read (grep_paper, read_paper) the methods that define the participants and the design (who is in each group;
whether the factor varied between participants or within the same participants) and the results sentence or table
that reports this analysis. Say what the analysis really compares. design:
- `interaction`: a between-group difference in a within-subject contrast ((A > B) in patients vs controls);
- `group_at_condition`: groups compared within one condition or one condition vs baseline (patients > controls
  during incongruent trials), not in a difference between conditions;
- `group_main`: groups compared over the whole task (main effect of group);
- `within_subject`: the "groups" are conditions, sessions, drugs or states of the same participants (drug vs
  placebo in one sample, pre vs post in one group, hypnosis vs normal), so it is not a group comparison;
- `not_group`: no group factor: one group's contrast (held at one group), a contrast pooled over all groups,
  a correlation or a conjunction within one group;
- `unclear`.
Also give the two groups (or the two within-subject levels) as the paper names them, with the larger side first as
the analysis reports it; the within-subject condition comparison (`a > b`), the held condition, or null; and
whether the label's group order is right. Quote one verbatim sentence or caption that settles it. At most
{max_calls} tool calls. Submit {{"design", "groups": "X > Y", "condition": "... or null", "group_order_ok": true|false|null,
"quote", "ref": "sid", "why"}}."""


def record(cat, art):
    h = cat.execute("select blob from artifacts where article_id=? and stage='normalize' and status='ok'", (art,)).fetchone()
    r = json.load(gzip.open(f"{C}/blobs/{h[0][:2]}/{h[0]}.json.gz"))
    return r.get("study", r) if "tasks" not in r else r


def stratum(x):
    m = re.search(r"\(([^()>]+?) > ([^()]+?)\) x", x["canonical"] or "")
    if m and m.group(1).strip() == m.group(2).strip():
        return "same_group"
    s = x["shape"].split(":")[0]
    if s.startswith("group term x"):
        return "interaction_generic" if "x (task" in x["canonical"] else "interaction"
    return {"group term only": "group_only", "group term + held condition level": "held_condition"}.get(s, "no_participant_term")


def spans(x):
    """The evidence spans of a record field: text and character offset in the paper."""
    ev = (x or {}).get("evidence") or {} if isinstance(x, dict) else {}
    return [{"text": s.get("text", "")[:400], "start": s.get("start_char")}
            for st in ev.get("sets") or [] for s in st.get("spans") or []][:3]


def build(shapes, out, per=10, seed=20261206):
    rows = json.load(open(shapes))
    by = collections.defaultdict(list)
    for x in rows:
        by[stratum(x)].append(x)
    print({k: len(v) for k, v in by.items()})
    rng, cat, cases = random.Random(seed), sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True), []
    for s, xs in sorted(by.items()):
        seen = set()
        for x in rng.sample(xs, len(xs)):
            if x["article"] in seen or len([c for c in cases if c["stratum"] == s]) >= per:
                continue
            seen.add(x["article"])
            r = record(cat, x["article"])
            a = next(a for a in r.get("analyses") or [] if a["local_id"] == x["analysis"])
            cases.append({"stratum": s, "article": x["article"], "analysis": x["analysis"], "canonical": x["canonical"],
                          "name": V(a.get("name")), "name_evidence": spans(a.get("name")),
                          "definition": V(a.get("definition")), "definition_evidence": spans(a.get("definition")),
                          "cells": [{"term": c.get("term"), "level": V(c.get("level")), "direction": V(c.get("direction")),
                                     "evidence": spans(c.get("level"))[:1]} for c in (a.get("effect") or {}).get("cells") or []],
                          "record_groups": [{"id": g.get("local_id"), "name": V(g.get("name")), "n": V(g.get("n")),
                                             "condition": V(g.get("medical_condition"))} for g in r.get("groups") or []],
                          "analysis_groups": [g.get("group") for g in a.get("groups") or []]})
    with open(out, "w") as f:
        for c in cases:
            f.write(json.dumps(c, ensure_ascii=False) + "\n")
    print(len(cases), "cases")


def build_rule(disagree, out, per=10, seed=20261206, one_per_paper=True):
    """Add cases where the record-based between-group rule disagrees with the analysis kind (H24b)."""
    rng, cat = random.Random(seed), sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)
    d, cases = json.load(open(disagree)), []
    for s, xs in d.items():
        seen = set()
        for x in rng.sample(xs, len(xs)):
            if one_per_paper and x["article"] in seen or len([c for c in cases if c["stratum"] == s]) >= per:
                continue
            seen.add(x["article"])
            r = record(cat, x["article"])
            a = next(a for a in r.get("analyses") or [] if a["local_id"] == x["analysis"])
            cases.append({"stratum": s, "rule_between": s == "newly_excluded", "kind": x["kind"],
                          "article": x["article"], "analysis": x["analysis"], "canonical": x["canonical"],
                          "name": V(a.get("name")), "name_evidence": spans(a.get("name")),
                          "definition": V(a.get("definition")), "definition_evidence": spans(a.get("definition")),
                          "cells": [{"term": c.get("term"), "level": V(c.get("level")), "direction": V(c.get("direction")),
                                     "evidence": spans(c.get("level"))[:1]} for c in (a.get("effect") or {}).get("cells") or []],
                          "record_groups": [{"id": g.get("local_id"), "name": V(g.get("name")), "n": V(g.get("n")),
                                             "condition": V(g.get("medical_condition"))} for g in r.get("groups") or []],
                          "analysis_groups": [g.get("group") for g in a.get("groups") or []]})
    with open(out, "a") as f:
        for c in cases:
            f.write(json.dumps(c, ensure_ascii=False) + "\n")
    print(len(cases), "rule cases added")


norm = lambda s: re.sub(r"\s+", " ", str(s or "")).strip().lower()


def item(c, args):
    paper = A.Paper(P.dbs()["records"], c["article"])
    ev = c["name_evidence"] + c["definition_evidence"] + [e for x in c["cells"] for e in x.get("evidence") or []]
    record = {k: c[k] for k in ("canonical", "name", "definition", "cells", "record_groups", "analysis_groups")}
    for x in record["cells"]:
        x.pop("evidence", None)
    user = ("The record (an automated extraction; it can be wrong):\n" + json.dumps(record, ensure_ascii=False)[:9000]
            + "\n\nWhere the record's evidence sits in the paper (sentence ids in brackets):\n\n"
            + "\n\n".join(P.evidence_context(P.dbs()["records"], c["article"], ev))[:9000])
    tools = [A.TOOLS[0], A.TOOLS[1], P.tool("submit", "Submit the judgement.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8))}
    text = norm(" ".join(t for _, _, t in paper.sents)) + " " + norm(json.dumps(c, ensure_ascii=False))

    def check(ans):
        if not isinstance(ans, dict) or ans.get("design") not in DESIGNS:
            return [f"submit design ({'/'.join(DESIGNS)}), groups, condition, group_order_ok, quote, ref, why"]
        q = norm(ans.get("quote")).strip(" .\"'")
        if ans["design"] != "unclear" and (len(q) < 15 or q[:120] not in text):
            return ["quote must be verbatim from the paper (from grep_paper/read_paper)"]
        return []
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args, args.max_calls)
    return {"stratum": c["stratum"], "article": c["article"], "analysis": c["analysis"], "canonical": c["canonical"],
            "name": c["name"], "finish": finish, "answer": ans, "trace": trace}


def run(cases, out, args):
    done = {(x["article"], x["analysis"]) for x in map(json.loads, open(out))} if Path(out).exists() else set()
    jobs = [c for c in map(json.loads, open(cases)) if (c["article"], c["analysis"]) not in done]
    print(len(jobs), "cases", flush=True)
    with open(out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda c: item(c, args), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["stratum"], r["article"], r["analysis"], (r["answer"] or {}).get("design"), flush=True)


def summary(cases, out):
    case = {(c["article"], c["analysis"]): c for c in map(json.loads, open(cases))}
    t = collections.defaultdict(collections.Counter)
    for x in map(json.loads, open(out)):
        a = x.get("answer") or {}
        t[x["stratum"]][a.get("design")] += 1
        t[x["stratum"]]["order_ok=" + str(a.get("group_order_ok"))] += 1
        c = case.get((x["article"], x["analysis"])) or {}
        if "rule_between" in c and a.get("design") not in (None, "unclear"):
            t[x["stratum"]]["rule_agrees"] += c["rule_between"] == (a["design"] in ("interaction", "group_at_condition", "group_main"))
    for s, c in sorted(t.items()):
        print(s, dict(c))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "build-rule", "run", "summary"]); ap.add_argument("a"); ap.add_argument("b")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=8000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=6)
    args = ap.parse_args()
    {"build": lambda: build(args.a, args.b), "build-rule": lambda: build_rule(args.a, args.b), "run": lambda: run(args.a, args.b, args),
     "summary": lambda: summary(args.a, args.b)}[args.mode]()


if __name__ == "__main__":
    main()
