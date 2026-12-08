"""Are the sentences cited for a contrast's construct really claims of that construct for that contrast?

    python -I judge_quotes.py CONSTRUCTS.jsonl OUT.jsonl --model M --url U

One Qwen3.8 call per (pooled contrast, construct): each cited sentence is classed `claims_this_direction` (says
this comparison, in this direction, reflects/isolates/engages the construct), `claims_comparison_only` (about the
comparison but not its direction, or the reverse), `claims_other_comparison` (another baseline,
group effect, condition or phase), `topic_only` (about the task or construct in general), or
`unrelated`; the construct is `supported` when some sentence is claims_this_direction.
"""
import argparse, json, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pool_agent as P  # noqa: E402

SYSTEM = """You check evidence for a claim. A pooled neuroimaging contrast (target > comparison) was linked to a
cognitive construct, citing sentences from papers. For each sentence decide:
- claims_this_direction: it says this comparison, in this direction, reflects, indexes, isolates or engages the
  construct (or an obvious synonym);
- claims_comparison_only: it is about this comparison but not this direction, or about the reverse. Exception: when
  the link's polarity is `decreases_with` (the construct is on the negative side), a sentence saying the reverse
  comparison reflects the construct is claims_this_direction;
- claims_other_comparison: it is about a different comparison: another baseline (failed > correct is not
  failed > baseline), a group difference or group x condition effect when the contrast is within-subject (or
  the reverse), another condition, phase or task;
- topic_only: it is about the task, the conditions or the construct in general, not what this comparison shows.
  Exception: when the contrast is the task against rest, fixation or a low-level control task (frame
  `condition_vs_baseline`, or the negative side marked rest, fixation or control_state), a sentence saying what the
  task measures is about this comparison: class it claims_this_direction;
- unrelated.
Then read the sentences together: evidence may take several sentences, e.g. one defines the paper's condition
codes ("response switching (RS) and response repetition (RR) blocks") and another says the coded comparison
reflects the construct ("RS > RR engaged a motor network supporting motor control"). `joint` lists the refs that
together say this comparison, in this direction, reflects the construct (empty if none do), with `joint_why`.
Overall: "supported" if any sentence is claims_this_direction or `joint` is non-empty, else "unsupported". Submit
{"sentences": [{"ref": "...", "class": "...", "why": "..."}], "joint": ["ref", ...], "joint_why": "...",
"overall": "supported|unsupported"}"""


def item(x, c, args):
    user = (f"Contrast: {x['canonical']} (task {x['task']}; frame {x.get('frame') or 'unknown'}; negative side {x.get('negative_kind') or 'condition'})\nConstruct: {c['construct']}; polarity {c.get('polarity') or 'engages'} ({P.NODES.get(c['construct'], '')})\n"
            "Sentences:\n" + "\n".join(f"[{r}] {q}" for r, q in (c.get("quotes") or {}).items()))
    tools = [P.tool("submit", "Submit the classes.", {"answer": {"type": "object"}}, ["answer"])]

    def check(ans):
        return [] if isinstance(ans, dict) and ans.get("overall") in ("supported", "unsupported") else ["submit sentences and overall"]
    ans, finish, trace = P.run(SYSTEM, user, tools, {}, check, args, 0)
    return {"task": x["task"], "type": x["type"], "canonical": x["canonical"], "construct": c["construct"],
            "quotes": c.get("quotes"), "direction_specific": c.get("direction_specific"), "finish": finish, "answer": ans}


def majority(runs):
    """One verdict from several runs of the judge: the majority `overall`, with every run's verdict kept as `votes`
    and the sentence classes of a run that agrees with the majority. A single run flips about 1 link in 6."""
    votes = [(r["answer"] or {}).get("overall") for r in runs]
    top = max(("supported", "unsupported"), key=votes.count)
    r = next((r for r, v in zip(runs, votes) if v == top), runs[0])
    return {**r, "votes": votes, "answer": {**(r["answer"] or {}), "overall": top}}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("constructs"); ap.add_argument("out")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=6000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=0)
    ap.add_argument("--runs", type=int, default=3, help="judge each link this many times and take the majority")
    args = ap.parse_args()
    jobs = [(x, c) for x in map(json.loads, open(args.constructs)) if isinstance(x.get("answer"), dict)
            for c in x["answer"].get("constructs") or [] if c.get("quotes")]
    done = set()
    if Path(args.out).exists():  # resume: skip links already judged
        done = {(r["type"], r["construct"]) for r in map(json.loads, open(args.out))}
    jobs = [(x, c) for x, c in jobs if (x["type"], c["construct"]) not in done]
    print(len(jobs), "construct assignments to judge", flush=True)
    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda j: majority([item(*j, args) for _ in range(args.runs)]), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["task"], r["type"], r["construct"], (r["answer"] or {}).get("overall"), flush=True)


if __name__ == "__main__":
    main()
