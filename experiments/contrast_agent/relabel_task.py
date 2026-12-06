"""Which paradigm did the participants actually perform? Qwen3.8 re-labels a paper's task by reading the paper.

    python -I relabel_task.py PACKETS.jsonl OUT.jsonl --family conflict_and_interference --model M --url U
    python -I relabel_task.py --score OUT.jsonl REFERENCE.json

One call per paper (the first packet of each paper). Output: the inventory task id, a `variant` (an open value with
suggested names, since the inventory has no ids for most Stroop variants), whether the paper runs more than one
paradigm, and cited sentence ids. Scored against hand verdicts' `task` field (yes = the pool's task).
"""
import argparse, collections, json, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

VARIANTS = ["colour-word", "emotional-word", "counting", "numerical", "spatial/arrow-word", "face-word",
            "emotional face-word", "picture-word", "auditory", "crossmodal", "size-word", "other"]

SYSTEM = """Decide which paradigm the participants in this paper performed, from the paper's own Methods. An earlier
pipeline filed it as {task}; that is often wrong for task variants. Read the paper (grep_paper, read_paper): what
was presented, what the participants had to judge or name, and what made a trial conflicting. Then choose:
- task: the inventory id that fits best (task_details lists candidates; tct_interference_generic for an
  interference task with no specific id);
- variant: one of {variants}, or a short new name; for a Stroop-type task, colour-word means naming the ink colour
  of colour words;
- several: true when the paper runs more than one paradigm in the analyses described, and name them.
At most {max_calls} tool calls. Submit {{"task": "...", "variant": "...", "several": false, "others": [],
"refs": [sentence ids], "why": "..."}}"""


def item(p, args):
    paper = A.Paper(P.dbs()["records"], p["article"])
    user = json.dumps({"title": p.get("title"), "record_task": p.get("task"), "analysis_name": p.get("name"),
                       "paper_sentences": p.get("paper_sentences")}, ensure_ascii=False)[:16000]
    tools = [A.TOOLS[0], A.TOOLS[1], A.TOOLS[[t["name"] for t in A.TOOLS].index("task_details")],
             P.tool("submit", "Submit the label.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8)),
                "task_details": lambda a: A.task_details(a["query"])}

    def check(ans):
        if not isinstance(ans, dict) or not ans.get("variant") or ans.get("task") not in A.INVENTORY:
            return [f"task must be an inventory id (task_details), variant one of {VARIANTS} or a short name"]
        return []
    system = SYSTEM.format(task=args.task, variants=", ".join(VARIANTS), max_calls=args.max_calls)
    ans, finish, trace = P.run(system, user, tools, handlers, check, args, args.max_calls)
    return {"article": p["article"], "analysis": p["analysis"], "finish": finish, "answer": ans, "trace": trace}


def score(out, ref):
    got = {x["article"]: x.get("answer") or {} for x in map(json.loads, open(out))}
    t = collections.Counter(); rows = []
    for r in json.load(open(ref)):
        g = got.get(r["article"])
        if g is None:
            continue
        hand_cw = str(r.get("task")).lower().startswith("yes")
        qwen_cw = g.get("task") == "hedtsk_stroop_color_word" and g.get("variant") == "colour-word"
        t["n"] += 1; t["agree"] += hand_cw == qwen_cw
        t[f"hand {'colour-word' if hand_cw else 'other'} / qwen {'colour-word' if qwen_cw else 'other'}"] += 1
        rows.append((r["article"], str(r.get("task"))[:60], g.get("task"), g.get("variant")))
    print(dict(t))
    for x in rows:
        print("  ", x)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("packets"); ap.add_argument("out")
    ap.add_argument("--score", action="store_true")
    ap.add_argument("--task", default="hedtsk_stroop_color_word")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=6); ap.add_argument("--max-tokens", type=int, default=6000)
    ap.add_argument("--temperature", type=float, default=1.0); ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.score:
        return score(args.packets, args.out)
    seen, packets = set(), []
    for p in map(json.loads, open(args.packets)):
        if p["article"] not in seen:
            seen.add(p["article"]); packets.append(p)
    done = {json.loads(l)["article"] for l in open(args.out)} if Path(args.out).exists() else set()
    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda p: item(p, args), [p for p in packets if p["article"] not in done]):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["article"], (r["answer"] or {}).get("task"), (r["answer"] or {}).get("variant"), flush=True)


if __name__ == "__main__":
    main()
