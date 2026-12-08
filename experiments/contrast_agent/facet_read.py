"""Read each task instance's facets from its paper's methods, citing the sentences (PRD combined pass, `facets`).

    python -I facet_read.py run ARTICLES.txt OUT.jsonl
    python -I facet_read.py show OUT.jsonl

One Qwen call per paper. Code gives the record's task instances (name, the record's own facet fields) and candidate
sentences that mention responses, effectors, stimulus delivery or laterality; Qwen can grep and read the paper.
For each task instance and facet it returns a value and the sentence ids stating it, or `not_reported`.
"""
import argparse, json, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

V = lambda x: x.get("value") if isinstance(x, dict) else x
FACETS = ["stimulus_modality", "stimulus_type", "response_type", "effector", "response_laterality", "stimulus_laterality", "instruction"]
CUE = re.compile(r"\b(finger|thumb|hand|hands|button|key ?pad|keypad|keyboard|response (box|pad|device|glove)|joystick|mouse|"
                 r"press(ed|ing)?|foot|pedal|saccad\w*|eye movement|vocal\w*|spok\w+|overt\w*|covert\w*|silent\w*|"
                 r"respond\w*|headphones?|earphones?|goggles|mirror|projector|screen|presented|displayed|"
                 r"left|right|bilateral|visual field|hemifield|instructed|asked to)\b", re.I)

SYSTEM = """You read how each task of a neuroimaging paper was run. For each task instance give these facets:
- stimulus_modality: visual, auditory, tactile, olfactory, gustatory, interoceptive, or a combination;
- stimulus_type: what was presented (words, faces, shapes, tones, pictures, movies, ...);
- response_type: button_press, speech, saccade, joystick, foot_press, covert (silent, imagined), or none (passive);
- effector: the body part that responded, as specifically as the paper says (right index finger, both hands, eyes);
- response_laterality: left, right, bilateral, alternating, or not_applicable;
- stimulus_laterality: where stimuli appear: central, left, right, bilateral, or by_condition when trials differ
  (a target left or right of fixation, as in the Simon task, is by_condition: left / right). not_applicable only when
  the paper gives no position and the stimuli are not visual or tactile;
- instruction: what the participant was told to do, in a few words.
Each stated value cites the sentence ids that state it. If the paper does not say, the value is `not_reported`
(never guess: "pressed a button" says nothing about the hand). If conditions of one task differ on a facet (left
hand in some blocks, right in others), give `by_condition` with each condition's value.
Tools: grep_paper (regex), read_paper (a sentence and its neighbours). At most {max_calls} calls. Submit
{{"tasks": [{{"task": "task id", "facets": {{"stimulus_modality": {{"value": "...", "evidence": ["sid"]}}, ...,
"effector": {{"value": "...", "evidence": [...], "by_condition": {{"condition": "value"}} or null}}}}}}]}}"""


def item(art, args):
    paper = A.Paper(P.dbs()["records"], art)
    rec = P.record_of(art) or {}
    tasks = [{"task": t.get("local_id"), "name": V(t.get("name")), "record": {k: V(t.get(k)) for k in
              ("stimulus_modality", "response_modality", "stimuli", "instructions")},
              "conditions": [V(c.get("name")) for c in t.get("conditions") or []]} for t in rec.get("tasks") or []]
    text = {s: t for s, _, t in paper.sents}
    secs = [(s, (sec or "").lower(), t) for s, sec, t in paper.sents]
    meth = [s for s, sec, t in secs if any(w in sec for w in ("method", "procedure", "task", "stimul", "design", "paradigm", "material"))]
    cand = [s for s in (meth or list(text)) if CUE.search(text[s])][:40]
    user = json.dumps({"tasks": tasks, "candidate_sentences": [f"[{s}] {text[s][:350]}" for s in cand]}, ensure_ascii=False)[:30000]
    tools = [A.TOOLS[0], A.TOOLS[1], P.tool("submit", "Submit the facets.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8))}
    want = {t["task"] for t in tasks}

    def shape(ans):
        """Accept {"tasks": {id: {...}}} and a bare {"facets": ...} for a one-task paper, as the list form."""
        if isinstance(ans, dict) and isinstance(ans.get("tasks"), dict):
            ans["tasks"] = [{"task": k, **(v if "facets" in v else {"facets": v})} for k, v in ans["tasks"].items()]
        if isinstance(ans, dict) and "facets" in ans and "tasks" not in ans and len(want) == 1:
            ans["tasks"] = [{"task": next(iter(want)), "facets": ans.pop("facets")}]
        return ans

    def check(ans):
        ans = shape(ans)
        xs = (ans or {}).get("tasks") if isinstance(ans, dict) else None
        if not isinstance(xs, list):
            return ['submit {"tasks": [...]}']
        errs = []
        if {x.get("task") for x in xs if isinstance(x, dict)} != want:
            errs.append(f"one entry per task id: {sorted(want)}")
        for x in xs:
            fs = x.get("facets") or {}
            for f in FACETS:
                v = fs.get(f)
                if not isinstance(v, dict) or not v.get("value"):
                    errs.append(f"{x.get('task')}: give {f} (a value, or not_reported)"); continue
                if v["value"] not in ("not_reported", "not_applicable") and not v.get("evidence"):
                    errs.append(f"{x.get('task')}: {f} = {v['value']!r} needs the sentence ids that state it, or not_reported")
                bad = [e for e in v.get("evidence") or [] if not str(e).isdigit() or int(e) not in text]
                if bad:
                    errs.append(f"{x.get('task')}: {f} evidence {bad} are not sentence ids")
        return errs
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args, args.max_calls, fixes=3)
    return {"article": art, "tasks": tasks, "finish": finish, "answer": shape(ans), "last_errors": check(ans) if ans else None}


def run(args):
    arts = [l.split()[0] for l in open(args.articles) if l.strip()]
    with open(args.out, "w") as f, ThreadPoolExecutor(args.workers) as pool:
        def safe(a):
            try:
                return item(a, args)
            except Exception as e:  # noqa: BLE001
                return {"article": a, "finish": f"error: {e}", "answer": None}
        for r in pool.map(safe, arts):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["article"], r["finish"], flush=True)


def show(args):
    for r in map(json.loads, open(args.out)):
        print("=" * 70); print(r["article"], r["finish"])
        rec = {t["task"]: t for t in r.get("tasks") or []}
        for x in ((r.get("answer") or {}).get("tasks") or []):
            t = rec.get(x.get("task"), {})
            print(f"  {t.get('name')}  | record response: {t.get('record', {}).get('response_modality')}")
            for f in FACETS:
                v = (x.get("facets") or {}).get(f) or {}
                print(f"    {f:20s} {v.get('value')}  ev={v.get('evidence')}" + (f"  by_condition={v['by_condition']}" if v.get("by_condition") else ""))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["run", "show"]); ap.add_argument("paths", nargs="+")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=8); ap.add_argument("--max-tokens", type=int, default=12000)
    ap.add_argument("--temperature", type=float, default=1.0); ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.mode == "run":
        args.articles, args.out = args.paths; run(args)
    else:
        args.out = args.paths[0]; show(args)


if __name__ == "__main__":
    main()
