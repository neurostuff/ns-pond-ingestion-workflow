"""Qwen3.8 audits analyses of the Cognitive Construct Atlas against their papers (H26).

    python -I atlas_audit.py build CASES.jsonl        # stratified sample of atlas analyses (CPU, read-only)
    python -I atlas_audit.py run CASES.jsonl OUT.jsonl --model M --url U
    python -I atlas_audit.py summary CASES.jsonl OUT.jsonl

The atlas (studyset SEQAMjFz8pit, build-v4j) gives each analysis a contrast identity (task, positive and negative
atoms, held atoms, frame, direction) and constructs, each from a rule (own reading, carried from another
analysis, the task's constructs, a table reading, claims, a pool, deactivation). For one atlas analysis, Qwen
reads the paper, starting at the record's evidence in the main text, and judges: is the contrast identity what
the paper computed; the analysis's spatial scope (whole brain or restricted); its design (within or between
groups); and each construct link (supported by what the paper says about this contrast, weakly, unsupported, or
the wrong polarity), with verbatim quotes. Sample: 10 analyses per construct source, plus 60 at random (for
rates over the whole atlas), one per paper within a stratum.
"""
import argparse, collections, json, random, re, sqlite3, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

B = Path("/data2/james/atlas-catalog-20261128/build-v4j")
C = "/data/alejandro/projects/ns-pond/catalog"
V = lambda x: (x.get("value") if isinstance(x, dict) else x)
norm = lambda s: re.sub(r"\W+", " ", str(s or "")).strip().lower()
SCOPES = ("whole_brain", "roi", "small_volume", "partial_coverage", "unclear")
DESIGNS = ("within", "interaction", "group_at_condition", "group_main", "correlation", "conjunction", "other")
LINKS = ("supported", "weak", "unsupported", "wrong_polarity")

SYSTEM = """You audit one analysis of a brain atlas that links neuroimaging contrasts to cognitive constructs. The
atlas's entry was built by automated readers and can be wrong. Verify it against the paper (grep_paper,
read_paper): start at the record's evidence passages you are given, then read the methods (task, conditions,
groups, design, how the analysis was computed and thresholded) and the results for this analysis.

Judge, with verbatim quotes from the paper:
1. contrast: does the atlas's identity (task; positive side; negative side; held atoms) match what the paper
   computed for this analysis? "correct", "wrong" (say what it really compares), or "unclear". The task is a
   paradigm, defined by its logic: its implementation (stimuli, response modality) does not make it another task
   (colour-word, counting and numerical Stroop are one paradigm), so judge the paradigm and record the
   implementation in `implementation`.
2. scope: `whole_brain` (a voxelwise whole-brain search), `roi` (values or peaks within predefined regions),
   `small_volume` (peaks reported after small-volume correction in an a priori mask or sphere),
   `partial_coverage` (acquisition or mask covers part of the brain), or `unclear`. Read the methods, caption
   and footer: names often do not say.
3. design: `within` (conditions of the same participants, including a contrast held at one group),
   `interaction`, `group_at_condition`, `group_main`, `correlation`, `conjunction`, `other`.
4. each construct the atlas links: `supported` (the paper says this contrast, or this comparison of
   conditions, measures, isolates or engages it, in its introduction, design rationale, results or discussion),
   `weak` (only the task as a whole is said to measure it, the quote merely describes the task instructions or
   stimuli, or the link is indirect), `unsupported` (nothing in the paper supports it for this contrast), or `wrong_polarity` (the
   contrast shows activity that decreases with the construct's demand, e.g. low load > high load, or it is a
   deactivation, while the link implies engagement). Give the quote that decides it (null only for
   unsupported).
   For every quote say what kind of statement it is (`evidence`): `design` (the comparison was built to isolate
   or measure the construct), `result` (the authors interpret this contrast's result as reflecting it), `task`
   (the task as a whole is said to measure it), or `background` (a general statement from the literature, or
   about another comparison). Only `design` and `result` make a link `supported`; `task` and `background` make it
   `weak` at most.
5. missing: up to 3 constructs the paper says this contrast measures that the atlas lacks, each with a `design`
   or `result` quote. A construct is a cognitive process or function (priming, response inhibition, problem
   solving), not a finding (a repetition decrement), a brain region, a gene or neurotransmitter system, or a
   group difference.
At most {max_calls} tool calls. Submit
{{"contrast": {{"verdict": "...", "paper_contrast": "<what the analysis compares, in the paper's words>",
"quote": "..."}}, "implementation": {{"stimuli": "...", "response": "...", "modality": "..."}},
"scope": {{"scope": "...", "quote": "..."}}, "design": "...",
"constructs": [{{"construct": "<atlas construct id>", "verdict": "...", "quote": "... or null", "evidence": "design|result|task|background|null",
"ref": "<sid>"}}], "missing": [{{"construct": "...", "quote": "...", "evidence": "design|result"}}], "why": "<two sentences>"}}"""


def catalog():
    return sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)


def spans_of(x):
    ev = (x or {}).get("evidence") or {} if isinstance(x, dict) else {}
    return [{"text": s.get("text", "")[:400], "start": s.get("start_char")} for st in ev.get("sets") or [] for s in st.get("spans") or []]


def build(out, per=10, n_random=60, seed=20261206):
    notes = json.load(open(B / "neurostore-production" / "annotation.json"))["notes"]
    atlas = {n["analysis"]: n for n in notes if n["note"].get("constructs")}
    ident = {json.loads(l)["neurostore_analysis"]: json.loads(l) for l in open(B / "export" / "export.tsv.identities.jsonl")}
    ac = json.load(open(B / "constructs" / "analysis_constructs.json"))
    cogat = json.load(open(B / "cogat_normalize.json"))
    cat = catalog()
    art_of = {}
    for art, s in cat.execute("select article_id, summary from artifacts where stage='sync'"):
        try:
            b = json.loads(s).get("base_study_id")
        except Exception:
            continue
        if b:
            art_of[b] = art
    have = set(r[0] for r in P.dbs()["records"].execute("select article_id from spans"))
    pool = [a for a in atlas if a in ac and ac[a].get("constructs") and art_of.get(ident.get(a, {}).get("paper")) in have]
    by = collections.defaultdict(list)
    for a in pool:
        by[f"{ac[a]['rule']}:{ac[a]['source']}"].append(a)
    rng, picked = random.Random(seed), []
    for s, xs in sorted(by.items()):
        seen = set()
        for a in rng.sample(xs, len(xs)):
            if len([p for p in picked if p[1] == s]) >= per:
                break
            if ident[a]["paper"] not in seen:
                seen.add(ident[a]["paper"]); picked.append((a, s))
    chosen = {a for a, _ in picked}
    for a in rng.sample(pool, len(pool)):
        if len([p for p in picked if p[1] == "random"]) >= n_random:
            break
        if a not in chosen:
            picked.append((a, "random")); chosen.add(a)
    cases = []
    for a, s in picked:
        x, c = ident[a], ac[a]
        art = art_of[x["paper"]]
        rec = P.record_of(art) or {}
        aids = x["record_analysis"] if isinstance(x["record_analysis"], list) else [x["record_analysis"]]
        ra = next((r for r in rec.get("analyses") or [] if r["local_id"] in aids), {})
        gname = {g.get("local_id"): V(g.get("name")) for g in rec.get("groups") or []}
        cons = [{"construct": k, "cognitive_atlas": (cogat.get(k) or {}).get("concept") or None,
                 "mapping": (cogat.get(k) or {}).get("relation")} for k in c["constructs"]]
        cases.append({"stratum": s, "neurostore_analysis": a, "neurostore_study": atlas[a]["study"], "paper": x["paper"],
                      "article": art, "record_analysis": ra.get("local_id"),
                      "atlas": {"tasks": x.get("tasks"), "identity": x.get("identity"), "kind": x.get("kind"),
                                "direction": x.get("direction"), "record_name": x.get("record_name"),
                                "construct_rule": c["rule"], "construct_source": c["source"], "reason": c.get("reason"),
                                "constructs": cons, "annotation_constructs": atlas[a]["note"]["constructs"]},
                      "record": {"name": V(ra.get("name")), "definition": V(ra.get("definition")),
                                 "scope": V(ra.get("spatial_scope")),
                                 "cells": [(e.get("term"), V(e.get("level")), V(e.get("direction")))
                                           for e in (ra.get("effect") or {}).get("cells") or []][:8],
                                 "groups": [gname.get(g.get("group")) for g in ra.get("groups") or []]},
                      "evidence": spans_of(ra.get("name")) + spans_of(ra.get("definition"))})
    with open(out, "w") as f:
        for c in cases:
            f.write(json.dumps(c, ensure_ascii=False) + "\n")
    print(len(cases), "cases", dict(collections.Counter(c["stratum"] for c in cases)), "| pool", len(pool), "of", len(atlas))


def item(c, args):
    paper = A.Paper(P.dbs()["records"], c["article"])
    hay = norm(" ".join(t for _, _, t in paper.sents))
    ctx = P.evidence_context(P.dbs()["records"], c["article"], c["evidence"])
    user = ("The atlas's entry (automated; it can be wrong):\n" + json.dumps(c["atlas"], ensure_ascii=False)
            + "\n\nThe extraction record's analysis:\n" + json.dumps(c["record"], ensure_ascii=False)
            + "\n\nWhere the record's evidence sits in the paper (sentence ids in brackets):\n\n" + "\n\n".join(ctx)[:7000])
    tools = [A.TOOLS[0], A.TOOLS[1], P.tool("submit", "Submit the audit.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8))}
    want = {k["construct"] for k in c["atlas"]["constructs"]}
    verbatim = lambda q: len(norm(q)) >= 10 and norm(q)[:100] in hay

    def check(ans):
        if not isinstance(ans, dict):
            return ["submit {contrast, scope, design, constructs, missing, why}"]
        p = []
        k = ans.get("contrast") or {}
        if k.get("verdict") not in ("correct", "wrong", "unclear"):
            p.append("contrast.verdict must be correct, wrong or unclear")
        elif k["verdict"] != "unclear" and not verbatim(k.get("quote")):
            p.append("contrast.quote must be verbatim from the paper")
        s = ans.get("scope") or {}
        if s.get("scope") not in SCOPES:
            p.append(f"scope.scope must be one of {', '.join(SCOPES)}")
        elif s["scope"] != "unclear" and not verbatim(s.get("quote")):
            p.append("scope.quote must be verbatim from the paper (methods, caption or footer)")
        if ans.get("design") not in DESIGNS:
            p.append(f"design must be one of {', '.join(DESIGNS)}")
        got = {x.get("construct"): x for x in ans.get("constructs") or [] if isinstance(x, dict)}
        if set(got) != want:
            p.append(f"judge exactly the atlas's constructs: {sorted(want)}")
        for kname, x in got.items():
            if x.get("verdict") not in LINKS:
                p.append(f"{kname}: verdict must be one of {', '.join(LINKS)}")
            elif x["verdict"] != "unsupported" and not verbatim(x.get("quote")):
                p.append(f"{kname}: quote must be verbatim from the paper")
            elif x["verdict"] != "unsupported" and x.get("evidence") not in ("design", "result", "task", "background"):
                p.append(f"{kname}: say what kind of statement the quote is (evidence: design, result, task, background)")
            elif x["verdict"] == "supported" and x.get("evidence") not in ("design", "result"):
                p.append(f"{kname}: a {x.get('evidence')} quote makes a link weak at most, not supported")
        p += [f"missing {m.get('construct')}: quote must be verbatim" for m in ans.get("missing") or []
              if isinstance(m, dict) and not verbatim(m.get("quote"))]
        p += [f"missing {m.get('construct')}: needs a design or result quote about this contrast" for m in ans.get("missing") or []
              if isinstance(m, dict) and m.get("evidence") not in ("design", "result")]
        return p
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args, args.max_calls)
    return {"stratum": c["stratum"], "neurostore_analysis": c["neurostore_analysis"], "article": c["article"],
            "finish": finish, "answer": ans, "trace": trace}


def run(cases, out, args):
    done = {x["neurostore_analysis"] for x in map(json.loads, open(out))} if Path(out).exists() else set()
    jobs = [c for c in map(json.loads, open(cases)) if c["neurostore_analysis"] not in done]
    print(len(jobs), "analyses", flush=True)
    with open(out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda c: item(c, args), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            a = r["answer"] or {}
            print(r["stratum"], r["neurostore_analysis"], r["finish"], (a.get("contrast") or {}).get("verdict"),
                  (a.get("scope") or {}).get("scope"), flush=True)


def summary(cases, out):
    t = collections.defaultdict(collections.Counter)
    for x in map(json.loads, open(out)):
        a = x.get("answer") or {}
        for s in (x["stratum"], "ALL"):
            t[s]["n"] += 1
            t[s]["contrast=" + str((a.get("contrast") or {}).get("verdict"))] += 1
            t[s]["scope=" + str((a.get("scope") or {}).get("scope"))] += 1
            t[s]["design=" + str(a.get("design"))] += 1
            for k in a.get("constructs") or []:
                t[s]["link=" + str(k.get("verdict"))] += 1
            t[s]["missing"] += len(a.get("missing") or [])
    for s, c in sorted(t.items()):
        print(s, dict(sorted(c.items())))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "run", "summary"]); ap.add_argument("a"); ap.add_argument("b", nargs="?")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=10000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=8)
    args = ap.parse_args()
    {"build": lambda: build(args.a), "run": lambda: run(args.a, args.b, args),
     "summary": lambda: summary(args.a, args.b)}[args.mode]()


if __name__ == "__main__":
    main()
