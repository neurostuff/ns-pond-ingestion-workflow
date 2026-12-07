"""Define the shared factors from the conditions that use them, and split a factor into senses when one name covers
different things (PRD D12, D13; stage S5b).

    python -I factor_defs.py run OUT.jsonl [--top 100] [--factors a,b]
    python -I factor_defs.py show OUT.jsonl

One Qwen call per factor. Input: its levels with counts and, for each level, up to 6 record conditions that carry
the atom (task, condition name, description), numbered. Output: the factor's definition; its senses (a sense is
one meaning, with a proposed factor name, a definition, its levels with definitions, and the example numbers that
belong to it); other listed factors that mean the same as a sense.
"""
import argparse, collections, json, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pool_agent as P  # noqa: E402

SYSTEM = """You define one factor of a shared vocabulary of experimental conditions in neuroimaging papers. A
condition atom is `factor:level`; many papers' conditions were labelled with this factor. You get its levels and,
for each, numbered examples of the conditions that carry it (task, condition name, the paper's description).

Decide what the factor means from the examples, not its name. If the examples show more than one meaning (for
`switch`: changing task, changing response, changing semantic category), make one sense per meaning. A sense
has a factor name (keep the given name for the main sense; name others specifically, e.g. `response_switch`),
a one-sentence definition, its levels each with a one-sentence definition, and the example numbers that belong
to it. Every example number goes to exactly one sense, or to `misfiled` when the condition is not about this
factor at all. Under `same_as`, list factors from `other_factors` that mean the same as a sense (they could be
merged), and under `not_same_as` those a reader might confuse with it but that differ, with the difference.
Submit {"definition": "...", "senses": [{"factor": "...", "definition": "...", "levels": [{"level": "...",
"definition": "..."}], "examples": [1, 2, ...], "same_as": ["..."], "not_same_as": [{"factor": "...",
"difference": "..."}]}], "misfiled": [{"example": 3, "why": "..."}]}"""


def inputs(factor, census, index, others):
    lv = census[factor]["levels"][:15]
    ex, k = [], 0
    for level, n in lv:
        for e in index["examples"].get(f"{factor}:{level}", [])[:6]:
            k += 1
            ex.append({"n": k, "level": level, "task": e["task"], "condition": e["name"], "description": e["description"]})
    return {"factor": factor, "levels": [{"level": l, "count": n} for l, n in lv], "examples": ex, "other_factors": others}, k


def item(factor, census, index, others, args):
    user, k = inputs(factor, census, index, others)
    tools = [P.tool("submit", "Submit the definition.", {"answer": {"type": "object"}}, ["answer"])]

    def check(ans):
        if not isinstance(ans, dict) or not ans.get("definition") or not isinstance(ans.get("senses"), list) or not ans["senses"]:
            return ["submit definition and a non-empty senses list"]
        seen = collections.Counter()
        errs = []
        for s in ans["senses"]:
            if not s.get("factor") or not s.get("definition") or not s.get("levels"):
                errs.append("each sense needs factor, definition and levels")
            seen.update(int(e) for e in s.get("examples") or [] if str(e).isdigit())
        seen.update(int(m.get("example")) for m in ans.get("misfiled") or [] if str(m.get("example")).isdigit())
        missing = [i for i in range(1, k + 1) if not seen[i]]
        twice = [i for i, c in seen.items() if c > 1]
        if missing: errs.append(f"assign every example to one sense or misfiled; missing {missing[:20]}")
        if twice: errs.append(f"examples given twice: {twice[:20]}")
        return errs
    ans, finish, _ = P.run(SYSTEM, json.dumps(user, ensure_ascii=False)[:40000], tools, {}, check, args, 0, fixes=3)
    return {"factor": factor, "n_examples": k, "finish": finish, "answer": ans, "examples": user["examples"]}


def run(args):
    census = json.load(open("runs/factor-census.json"))
    index = json.load(open("runs/atom-index.json"))
    top = [f for f, _ in sorted(census.items(), key=lambda kv: -kv[1]["n"]) if f != "level"][:args.top]
    todo = args.factors.split(",") if args.factors else top
    done = {json.loads(l)["factor"] for l in open(args.out)} if Path(args.out).exists() else set()
    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        def safe(fac):
            try:
                return item(fac, census, index, [o for o in top if o != fac], args)
            except Exception as e:  # noqa: BLE001
                return {"factor": fac, "finish": f"error: {e}", "answer": None}
        for r in pool.map(safe, [x for x in todo if x not in done]):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["factor"], r["finish"], len((r.get("answer") or {}).get("senses") or []), flush=True)


def show(args):
    for r in map(json.loads, open(args.out)):
        a = r.get("answer") or {}
        print("=" * 70); print(r["factor"], r["finish"], "|", a.get("definition"))
        for s in a.get("senses") or []:
            print(f"  [{s.get('factor')}] {s.get('definition')}  ex={len(s.get('examples') or [])} same_as={s.get('same_as')}")
            print("     levels:", "; ".join(f"{l.get('level')}" for l in s.get("levels") or [])[:200])
            for d in s.get("not_same_as") or []: print("     not:", d.get("factor"), "-", str(d.get("difference"))[:120])
        for m in a.get("misfiled") or []: print("  misfiled", m)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["run", "show"]); ap.add_argument("out")
    ap.add_argument("--top", type=int, default=100); ap.add_argument("--factors")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=12000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=0)
    args = ap.parse_args()
    run(args) if args.mode == "run" else show(args)


if __name__ == "__main__":
    main()
