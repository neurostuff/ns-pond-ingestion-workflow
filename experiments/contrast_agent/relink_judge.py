"""Qwen3.8 checks the uncertain re-links of stale record analyses (H14): is the current-parse set the record's
analysis, the same analysis reversed, or a different one?

    python -I relink_judge.py build RELINK.jsonl CASES.jsonl     # stratified sample, with the parse sets (CPU)
    python -I relink_judge.py run CASES.jsonl OUT.jsonl --model M --url U
    python -I relink_judge.py summary CASES.jsonl OUT.jsonl

Strata: `auto` (full coverage, names share a word, 2+ points: the tier proposed for re-linking without review,
here as a control), `names_differ` (full coverage), `partial` (half or more of the set's points quoted), and
`direction` (the record's sides and the set's sides are swapped).
"""
import argparse, collections, json, random, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402
from relink import DATA, C  # noqa: E402

V = lambda x: (x.get("value") if isinstance(x, dict) else x) or ""
WORDS = lambda s: {w for w in re.findall(r"[a-z0-9]+", s.lower()) if len(w) > 2 and w not in A.STOP}


def sides(name):
    """(greater, lesser) word sets of `a > b`, `a < b`, `a vs b`-free names; None when the name has no direction."""
    m = re.match(r"^(.*?)\s*(>|<|minus|−|-)\s+(.*)$", name)
    if not m or m.group(2) in ("-", "−") and not re.search(r"\s[-−]\s", name):
        return None
    a, b = WORDS(m.group(1)), WORDS(m.group(3))
    return (b, a) if m.group(2) == "<" else (a, b)


def stratum(r):
    pr = r["proposal"]
    k, n = map(int, pr["covered"].split("/"))
    rn, sn = V(r["name"]), pr.get("name") or ""
    sr, ss = sides(rn), sides(sn)
    if sr and ss and sr[0] & ss[1] and sr[1] & ss[0] and not (sr[0] & ss[0]):
        return "direction"
    if k < n:
        return "partial"
    if not WORDS(rn) & WORDS(sn):
        return "names_differ"
    return "auto" if k >= 2 else "auto_1pt"


def build(relink, out, seed=20261206):
    import sqlite3
    cat = sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)
    base = {a: json.loads(s).get("base_study_id") for a, s in
            cat.execute("select article_id, summary from artifacts where stage='sync' and status='ok'")}
    by = collections.defaultdict(list)
    for r in map(json.loads, open(relink)):
        if r.get("proposal"):
            by[stratum(r)].append(r)
    print({k: len(v) for k, v in by.items()})
    rng = random.Random(seed)
    want = {"auto": 15, "names_differ": 20, "partial": 20, "direction": 20}
    with open(out, "w") as f:
        for s, n in want.items():
            for r in rng.sample(by[s], min(n, len(by[s]))):
                parse = json.loads((DATA / str(base.get(r["article"])) / "parse" / "coordinate_parse.json").read_text())
                sets = [{"key": x.get("key"), "name": x.get("name"),
                         "points": [q.get("coordinates") for q in x.get("points") or []][:15]}
                        for x in parse.get("analyses") or []]
                ev = [sp.get("text") for st in ((r["name"] or {}).get("evidence") or {}).get("sets") or []
                      for sp in st.get("spans") or []] if isinstance(r["name"], dict) else []
                label = next((x.get("label") for x in (r["name"] or {}).get("normalized") or [] if x.get("label")), None) \
                    if isinstance(r["name"], dict) else None
                f.write(json.dumps({"stratum": s, "article": r["article"], "analysis": r["analysis"],
                                    "record_name": V(r["name"]), "record_label": label, "record_evidence": ev[:4],
                                    "quoted_points": r["quoted_points"], "proposal": r["proposal"], "parse_sets": sets},
                                   ensure_ascii=False) + "\n")
    print("wrote", out)


SYSTEM = """A paper's extraction record names an analysis (a contrast) and quotes the text it read its coordinates
from, but the coordinate set it pointed to is gone from the paper's current coordinate parse. A matcher proposed
the current set whose points the record quotes. Decide from the paper's main text, not the record, whether the
proposed set reports the record's analysis: start at the evidence passages you are given, then read
(grep_paper, read_paper) the methods that define the contrast and the table or results text the set comes from.
- `same`: the same contrast, in the record's direction;
- `reversed`: the same comparison, but the set reports the other direction (the record's name or sides are flipped);
- `different`: another contrast (another condition, baseline, group, or a conjunction or correlation); if another
  listed set is the record's analysis, give its key;
- `unclear`.
Also say whether the record's name is right for the analysis the paper reports (`record_name_ok`: yes/no). Quote
one sentence or table caption from the paper that settles it (verbatim, from the tools). At most {max_calls} tool
calls. Submit {{"verdict": "same|reversed|different|unclear", "set": "analysis#... or null", "record_name_ok":
"yes|no", "quote": "...", "ref": "sid", "why": "..."}}"""


def norm(s):
    return re.sub(r"\s+", " ", str(s or "")).strip().lower()


def item(c, args):
    paper = A.Paper(P.dbs()["records"], c["article"])
    ctx = P.evidence_context(P.dbs()["records"], c["article"], [{"text": t} for t in c["record_evidence"][:4]])
    user = ("The record (an automated extraction; it can be wrong) and the matcher's proposal:\n"
            + json.dumps({k: c[k] for k in ("record_name", "record_label", "record_evidence", "quoted_points",
                                             "proposal", "parse_sets")}, ensure_ascii=False)[:14000]
            + "\n\nWhere the record's evidence sits in the paper (sentence ids in brackets):\n\n"
            + "\n\n".join(ctx)[:6000])
    tools = [A.TOOLS[0], A.TOOLS[1], P.tool("submit", "Submit the judgement.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8))}
    keys = {s["key"] for s in c["parse_sets"]}
    text = norm(" ".join(t for _, _, t in paper.sents)) + " " + norm(" ".join(c["record_evidence"]))

    def check(ans):
        if not isinstance(ans, dict) or ans.get("verdict") not in ("same", "reversed", "different", "unclear"):
            return ["submit verdict (same/reversed/different/unclear), set, record_name_ok, quote, ref, why"]
        p = []
        if ans.get("set") and ans["set"] not in keys:
            p.append(f"set {ans['set']!r} is not one of the listed parse set keys")
        q = norm(ans.get("quote")).strip(" .\"'")
        if ans["verdict"] != "unclear" and (len(q) < 15 or q[:120] not in text):
            p.append("quote must be a verbatim sentence or caption from the paper (from grep_paper/read_paper)")
        return p
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args, args.max_calls)
    return {"stratum": c["stratum"], "article": c["article"], "analysis": c["analysis"], "proposal": c["proposal"],
            "record_name": c["record_name"], "finish": finish, "answer": ans, "trace": trace}


def run(cases, out, args):
    done = {(x["article"], x["analysis"]) for x in map(json.loads, open(out))} if Path(out).exists() else set()
    jobs = [c for c in map(json.loads, open(cases)) if (c["article"], c["analysis"]) not in done]
    print(len(jobs), "cases", flush=True)
    with open(out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda c: item(c, args), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["stratum"], r["article"], r["analysis"], (r["answer"] or {}).get("verdict"), flush=True)


def summary(cases, out):
    t = collections.defaultdict(collections.Counter)
    for x in map(json.loads, open(out)):
        a = x.get("answer") or {}
        t[x["stratum"]][a.get("verdict")] += 1
        t[x["stratum"]]["name_ok=" + str(a.get("record_name_ok"))] += 1
        t[x["stratum"]]["other set"] += bool(a.get("set") and a["set"] != x["proposal"]["key"])
    for s, c in t.items():
        print(s, dict(c))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "run", "summary"]); ap.add_argument("a"); ap.add_argument("b")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=8000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=6)
    args = ap.parse_args()
    {"build": lambda: build(args.a, args.b), "run": lambda: run(args.a, args.b, args),
     "summary": lambda: summary(args.a, args.b)}[args.mode]()


if __name__ == "__main__":
    main()
