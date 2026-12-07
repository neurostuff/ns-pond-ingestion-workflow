"""Qwen3.8 checks pooled analyses against their papers: is each really the contrast its pool claims?

    python -I verify_contrast.py PACKETS.jsonl OUT.jsonl "POOL DESCRIPTION" --model M --url U
    python -I verify_contrast.py --score OUT.jsonl REFERENCE.json      # agreement with a hand-judged set

Packets come from spotcheck_packets.py. The rubric is the one the hand spot check used: the task, the sides, the
direction, whether the owned coordinates report that contrast, and scope (whole brain, healthy). The agent can grep
and read the full paper; every judgement cites sentence ids that submit checks exist.
"""
import argparse, collections, json, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

SYSTEM = """You audit an automated pipeline that pooled neuroimaging analyses under one label: {pool}. You get one
analysis from one paper: the extraction record's name, definition and effect cells (positive side minus negative
side), the evidence it read them from, the record's task and conditions, the coordinate sets the analysis owns
(whether each is in the paper's current coordinate parse, its origin, block name, points) with their table or text,
and sentences from the paper. Read the paper itself with grep_paper and read_paper before judging; the record can be
wrong. Judge:
1. task: is the task an instance of the pool's task paradigm? A paradigm is defined by its logic, not by its
   stimuli or response: colour-word, counting, numerical, spatial, face-word, auditory or crossmodal versions of
   the Stroop paradigm are all the Stroop paradigm. "yes", "no: <the paradigm it is>" (e.g. flanker, go/no-go),
   or "unclear". Record how it was implemented in `implementation` (stimuli, what conflicts, response).
2. sides: are the two sides the pool's two conditions (not vs another baseline, not a group difference, not an
   interaction, not a connectivity index, not a sorting by memory or accuracy)? "yes" / "no: <what>" / "unclear".
   A side restricted to a sub-type of the pool's condition (easy stop trials, semantic incongruent, negative
   faces only) is still the pool's contrast: "yes", and name the sub-type in `implementation` as a facet. It is
   "no" only when the comparison itself changes: sub-type against sub-type (hard vs easy stop), or a side that is
   not the pool's condition at all (No-go where the pool wants Go).
3. direction: the pool's direction, not the reverse? "yes" / "no" / "unclear".
4. coordinates: do the owned sets report that contrast? "yes" / "no: <what they report>" / "no_coordinates" (no set,
   a set not in the current parse, or 0 points) / "unclear".
5. scope: "ok", or what breaks whole-brain (ROI, small volume, limited coverage) or healthy-only.
verdict (is the analysis this contrast?): "correct" when 1-3 are all yes, "wrong" when any of 1-3 is no, else
"unclear". Coordinates are judged apart: an analysis can be the right contrast with no usable coordinates.
At most {max_calls} tool calls. Submit {{"task", "implementation", "sides", "direction", "coordinates", "scope", "verdict", "why",
"refs": ["sid", ...]}} with refs as sentence ids of this paper from the tools."""


def item(p, args):
    paper = A.Paper(P.dbs()["records"], p["article"])
    user = json.dumps({k: p[k] for k in ("title", "year", "name", "definition", "name_evidence", "definition_evidence",
                                         "cells", "task", "coordinate_sets", "tables", "paper_sentences")},
                      ensure_ascii=False)[:24000]
    tools = [A.TOOLS[0], A.TOOLS[1], A.TOOLS[[t["name"] for t in A.TOOLS].index("task_details")],
             P.tool("submit", "Submit the judgement.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8)),
                "task_details": lambda a: A.task_details(a["query"])}

    def check(ans):
        if not isinstance(ans, dict) or ans.get("verdict") not in ("correct", "wrong", "unclear"):
            return ["submit task, sides, direction, coordinates, scope, verdict (correct/wrong/unclear), why, refs"]
        n = len(paper.sents)
        bad = [r for r in ans.get("refs") or [] if not str(r).isdigit() or int(r) >= n]
        return [f"refs {bad} are not sentence ids of this paper (0..{n - 1})"] if bad else []
    ans, finish, trace = P.run(SYSTEM.format(pool=" ".join(args.pool), max_calls=args.max_calls), user, tools, handlers, check,
                               args, args.max_calls)
    return {"article": p["article"], "analysis": p["analysis"], "finish": finish, "answer": ans,
            "seconds": None, "trace": trace}


def label_verdict(a, first):
    """Whether the analysis is the pool's contrast, from the task, sides and direction answers (coordinates apart)."""
    v = [first(a.get(f)) for f in ("task", "sides", "direction")]
    return "wrong" if "no" in v else "correct" if v == ["yes"] * 3 else "unclear"


def score(out, ref):
    got = {(x["article"], x["analysis"]): x.get("answer") or {} for x in map(json.loads, open(out))}
    ref = {(x["article"], x["analysis"]): x for x in json.load(open(ref))}
    t = collections.Counter(); conf = collections.Counter()
    first = lambda s: str(s or "").split(":")[0].split(" ")[0].strip().lower()
    for k, r in ref.items():
        g = got.get(k)
        if g is None:
            continue
        t["n"] += 1
        rv, gv = label_verdict(r, first), label_verdict(g, first)
        conf[(rv, gv)] += 1
        t["label"] += rv == gv
        t["usable"] += (rv == "correct" and first(r.get("coordinates")) == "yes") == \
                       (gv == "correct" and first(g.get("coordinates")) == "yes")
        for f in ("task", "sides", "direction", "coordinates"):
            t[f] += first(r.get(f)) == first(g.get(f))
    print({k: (f"{v}/{t['n']}" if k != "n" else v) for k, v in t.items()})
    print("reference -> qwen:", dict(conf))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("packets")
    ap.add_argument("out")
    ap.add_argument("pool", nargs="*", help="the pool's description (words joined; avoid shell characters such as > in queue lines)")
    ap.add_argument("--score", action="store_true")
    ap.add_argument("--url", default="http://localhost:8460/v1")
    ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=8)
    ap.add_argument("--max-tokens", type=int, default=8000)
    ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.score:
        return score(args.packets, args.out)
    packets = [json.loads(l) for l in open(args.packets)]
    done = {(json.loads(l)["article"], json.loads(l)["analysis"]) for l in open(args.out)} if Path(args.out).exists() else set()
    todo = [p for p in packets if (p["article"], p["analysis"]) not in done]
    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda p: item(p, args), todo):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["article"], r["analysis"], (r["answer"] or {}).get("verdict"), flush=True)


if __name__ == "__main__":
    main()
