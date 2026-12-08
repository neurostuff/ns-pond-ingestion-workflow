"""Which task paradigm did the participants perform, and how was it implemented? Qwen3.8 reads the paper.

    python -I relabel_task.py PACKETS.jsonl OUT.jsonl --family conflict_and_interference --model M --url U
    python -I relabel_task.py --score OUT.jsonl REFERENCE.json

A task is a paradigm; its implementation (the stimuli, what conflicts with what, the response and its modality)
is recorded with it but does not make another task: colour-word, counting and numerical Stroop are all the Stroop
paradigm. The task follows from what the paper's analyses compare, not from its stimuli: a Stroop-type paper whose
analyses compare valence runs the emotional Stroop, a separate task. One call per paper (its first packet). Output: the paradigm (an
inventory id), the implementation, the contrast-defined variant, whether the
paper runs more than one paradigm, and cited sentence ids. Scored against hand verdicts at the paradigm level.
"""
import argparse, collections, json, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

PARADIGM = {"hedtsk_stroop_color_word": "stroop", "hedtsk_emotional_stroop": "emotional_stroop"}   # separate tasks

SYSTEM = """Decide which task paradigm the participants in this paper performed, and how it was implemented, from
the paper's own Methods. An earlier pipeline filed it as {task}. A paradigm is defined by its logic (for the Stroop
paradigm: a prepotent stimulus dimension conflicts with the one to be judged, compared across congruent and
incongruent trials), not by its stimuli or response: colour-word, counting, numerical and other Stroop tasks are
all the Stroop paradigm. Read the paper (grep_paper, read_paper) and give:
- task: the inventory id of the paradigm (task_details lists candidates; for the Stroop paradigm use
  hedtsk_stroop_color_word; tct_interference_generic for an interference task with no specific id; another id
  when the logic is another paradigm's, e.g. flanker or picture-word interference);
- implementation: the stimuli, what conflicts with what, the response and its modality, as the paper describes
  them (e.g. {{"stimuli": "digits of different physical sizes", "conflict": "numerical value vs physical size",
  "response": "button press", "modality": "visual"}});
- contrast_variant: what the paper's analyses compare, when it is not the paradigm's usual contrast; a task
  follows from what its analyses compare, so a Stroop-type paper whose analyses compare valence (negative vs
  neutral words) runs the emotional Stroop, its own task (hedtsk_emotional_stroop); otherwise null;
- several: true when the paper runs more than one paradigm in the analyses described, and name them.
At most {max_calls} tool calls. Submit {{"task": "...", "implementation": {{...}}, "contrast_variant": "... or null",
"several": false, "others": [], "refs": [sentence ids], "why": "..."}}"""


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
        if not isinstance(ans, dict) or ans.get("task") not in A.INVENTORY:
            return ["task must be an inventory id (task_details)"]
        if not isinstance(ans.get("implementation"), dict) or not ans["implementation"]:
            return ["give implementation: stimuli, conflict, response, modality as the paper describes them"]
        return []
    system = SYSTEM.format(task=args.task, max_calls=args.max_calls)
    ans, finish, trace = P.run(system, user, tools, handlers, check, args, args.max_calls)
    return {"article": p["article"], "analysis": p["analysis"], "finish": finish, "answer": ans, "trace": trace}


def score(out, ref):
    got = {x["article"]: x.get("answer") or {} for x in map(json.loads, open(out))}
    t = collections.Counter(); rows = []
    for r in json.load(open(ref)):
        g = got.get(r["article"])
        if g is None:
            continue
        hand = str(r.get("task")).lower()
        hand_stroop = hand.startswith("yes") or (hand.startswith("no") and "stroop" in hand)   # any Stroop implementation
        qwen_stroop = PARADIGM.get(g.get("task")) == "stroop"
        t["n"] += 1; t["agree"] += hand_stroop == qwen_stroop
        t[f"hand {'stroop' if hand_stroop else 'other'} / qwen {'stroop' if qwen_stroop else 'other'}"] += 1
        rows.append((r["article"], str(r.get("task"))[:60], g.get("task"), g.get("contrast_variant"), (g.get("implementation") or {}).get("stimuli")))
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
            print(r["article"], (r["answer"] or {}).get("task"), (r["answer"] or {}).get("contrast_variant"), flush=True)


if __name__ == "__main__":
    main()
