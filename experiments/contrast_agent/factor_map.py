"""Map the factors outside the defined set onto defined factors, or keep them as their own (PRD D13, stage S5b).

    python -I factor_map.py tail OUT.jsonl [--skip 400] [--batch 5]   # factors ranked after the defined ones
    python -I factor_map.py merges OUT.jsonl                          # the `same_as` pairs factor_defs proposed
    python -I factor_map.py show OUT.jsonl

splits: the factors factor_defs split off an existing name (e.g. `cue_valence` from `cue`) go through the same
decision as the tail, before it, against every other defined factor.
tail: one Qwen call per batch of factors. Each comes with its levels and example conditions (task, name,
description). Code proposes candidates from the defined factors (runs/factor-defs.jsonl, one per sense) by shared
words in names, levels and definitions; Qwen may look up more. For each factor Qwen decides `maps_to` (a defined
factor, and for every level the defined level it is, or a new level of that factor with a definition) or
`independent` (its own definition and level definitions), judging from the examples, not the names.
Merged and mapped names are never deleted: `aliases` mode writes them as atom aliases (`old:level` ->
`kept:level`), the same form as the per-task vocabularies' `aliases`, so the original proposal stays recoverable
and a grouping strategy can still tell the two apart.
merges: one call per proposed pair, both definitions with their example conditions: `same`, `subsumed` (one is a
sense or subset of the other), or `different`, with the reason.
"""
import argparse, collections, json, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pool_agent as P  # noqa: E402

WORDS = lambda t: {w for w in re.findall(r"[a-z]+", str(t).lower().replace("_", " ")) if len(w) > 2} - {"the", "and", "for", "with", "not", "condition", "trial", "trials", "task", "level", "whether"}

TAIL = """You decide whether factors of a vocabulary of experimental conditions are new or are an existing factor
under another name. A condition atom is `factor:level`. You get factors from the long tail, each with its levels
and example conditions (task, condition name, the paper's description), and candidate defined factors with their
definitions and level definitions. For each tail factor, judge from its examples, not its name:
- `maps_to`: the examples are what a defined factor means. Give that factor and, for each tail level, the defined
  level it is, or `new_level` with a one-sentence definition when the factor fits but the level is new. The tail
  factor's name is kept as an alias of the defined factor, so every one of its levels needs a mapping.
- `independent`: no defined factor means this. Give a one-sentence definition and a definition per level.
- `misfiled`: the examples are not one factor at all (a stimulus name, a group, a statistic); say what they are.
A factor that is a defined factor applied to one event of the trial (`cue_valence`, `feedback_valence`,
`target_emotion`) maps to that factor: the event is recorded by `phase`, so `cue_valence:negative` is `valence:negative`.
A factor that is a defined factor applied to one channel or part of a stimulus (`verbal_valence`, `nonverbal_valence`,
`distractor_emotion`) also maps to that factor; the channel becomes a qualifier, `valence[verbal]`, so give it in `why`.
Two events of one condition that systematically differ on a factor (stimulus side vs response side, sample vs
target modality) are two specific factors: keep such a factor independent rather than mapping it to the general one.
A factor whose name matches but whose definition does not is not a match ("match" for eye movements to the
matching face is not stimulus correspondence). Use factor_lookup to find defined factors not among the candidates.
At most {max_calls} tool calls. Submit {{"factors": [{{"factor": "...", "decision": "maps_to|independent|misfiled",
"maps_to": "defined factor or null", "levels": [{{"level": "...", "maps_to_level": "... or null", "new_level": null,
"definition": "... (for new levels and independent factors)"}}], "definition": "... (independent)", "why": "..."}}]}}"""

MERGE = """Two factors of a vocabulary of experimental conditions were proposed as meaning the same thing. You get
each factor's definition, its levels with definitions, and example conditions that carry it (task, condition
name, the paper's description). Judge from the examples:
- `same`: one factor under two names; say which name to keep and how the levels correspond. The other name is
  not lost: it stays as an alias, so give `level_map` for every level of the alias.
- `subsumed`: one is a sense or a subset of the other (e.g. `task_complexity` is a kind of `difficulty`); say which.
- `different`: they mean different things; give the difference in one sentence.
Submit {"verdict": "same|subsumed|different", "keep": "...", "level_map": {"a:level": "b:level"}, "why": "..."}"""


def defined():
    out = {}
    for r in map(json.loads, open("runs/factor-defs.jsonl")):
        for s in ((r.get("answer") or {}).get("senses") or []):
            out[s["factor"]] = {"definition": s.get("definition"), "levels": {l.get("level"): l.get("definition") for l in s.get("levels") or []},
                                "from": r["factor"], "examples": [e for e in r.get("examples") or [] if e["n"] in set(map(int, [x for x in s.get("examples") or [] if str(x).isdigit()]))][:6]}
    return out


def examples(factor, census, index, k=4):
    ex = []
    for level, _ in census[factor]["levels"][:10]:
        for e in index["examples"].get(f"{factor}:{level}", [])[:k]:
            ex.append({"level": level, "task": e["task"], "condition": e["name"], "description": e["description"][:200]})
    return ex


EMB = Path("runs/factor-emb.npz")
_emb = {}


def neighbours(factor, D, k):
    """Defined senses nearest to a census factor by embedding (scratch/factor_embed.py: name, levels and example
    conditions vs name, definition and level definitions). Empty if the embeddings are missing."""
    if not EMB.exists():
        return []
    if not _emb:
        import numpy as np
        z = np.load(EMB); names, kinds = list(z["names"]), list(z["kinds"])
        E = z["E"].copy()  # centre each group on its own mean: removes the hub entries near every query
        for t in ("defined", "census"):
            ix = [i for i, k in enumerate(kinds) if k == t]
            E[ix] -= E[ix].mean(0)
        E /= np.linalg.norm(E, axis=1, keepdims=True)
        _emb["E"], _emb["census"] = E, {n: i for i, (n, t) in enumerate(zip(names, kinds)) if t == "census"}
        _emb["defined"] = [(n, i) for i, (n, t) in enumerate(zip(names, kinds)) if t == "defined" and n in D]
    i = _emb["census"].get(factor)
    if i is None:
        i = next((j for n, j in _emb["defined"] if n == factor), None)
    if i is None:
        return []
    E = _emb["E"]; sims = [(float(E[i] @ E[j]), n) for n, j in _emb["defined"] if n != factor]
    return [n for _, n in sorted(sims, reverse=True)[:k]]


def candidates(factor, census, D, k=6):
    """Embedding neighbours first, then defined factors sharing words with the factor's name and levels."""
    w = WORDS(factor) | {x for l, _ in census[factor]["levels"][:10] for x in WORDS(l)}
    score = {f: len(w & (WORDS(f) | WORDS(" ".join(d["levels"])))) * 2 + len(w & WORDS(d["definition"])) for f, d in D.items()}
    lex = [f for f, s in sorted(score.items(), key=lambda kv: -kv[1])[:k] if s > 0]
    return list(dict.fromkeys(neighbours(factor, D, k) + lex))[:k + 3]


def tail_item(batch, census, index, D, args):
    lookup = lambda a: json.dumps({f: {"definition": D[f]["definition"], "levels": D[f]["levels"]}
                                   for f in [f for f in D if any(x in f or x in (D[f]["definition"] or "").lower()
                                                                 for x in WORDS(a.get("query")))][:8]}, ensure_ascii=False)[:6000]
    cands = sorted({c for f in batch for c in candidates(f, census, D)})
    user = {"tail_factors": [{"factor": f, "levels": [l for l, _ in census[f]["levels"][:10]], "examples": examples(f, census, index)} for f in batch],
            "candidates": {c: {"definition": D[c]["definition"], "levels": D[c]["levels"]} for c in cands}}
    tools = [P.tool("factor_lookup", "Defined factors whose name or definition contains the words.", {"query": {"type": "string"}}, ["query"]),
             P.tool("submit", "Submit the decisions.", {"answer": {"type": "object"}}, ["answer"])]

    def check(ans):
        xs = (ans or {}).get("factors") if isinstance(ans, dict) else None
        if not isinstance(xs, list):
            return ['submit {"factors": [...]}']
        errs = []
        got = {x.get("factor") for x in xs if isinstance(x, dict)}
        if got != set(batch):
            errs.append(f"one entry per factor: missing {sorted(set(batch) - got)}, extra {sorted(got - set(batch))}")
        for x in xs:
            d = x.get("decision")
            if d not in ("maps_to", "independent", "misfiled"):
                errs.append(f"{x.get('factor')}: decision must be maps_to, independent or misfiled")
            if d == "maps_to":
                if x.get("maps_to") not in D:
                    errs.append(f"{x.get('factor')}: maps_to {x.get('maps_to')!r} is not a defined factor (use factor_lookup)")
                else:
                    for l in x.get("levels") or []:
                        if l.get("maps_to_level") and l["maps_to_level"] not in D[x["maps_to"]]["levels"]:
                            errs.append(f"{x.get('factor')}: level {l['maps_to_level']!r} is not a level of {x['maps_to']}; give new_level and its definition")
                        if not l.get("maps_to_level") and not l.get("definition"):
                            errs.append(f"{x.get('factor')}: new level {l.get('level')!r} needs a definition")
            if d == "independent" and not x.get("definition"):
                errs.append(f"{x.get('factor')}: an independent factor needs a definition")
        return errs
    ans, finish, _ = P.run(TAIL.format(max_calls=args.max_calls), json.dumps(user, ensure_ascii=False)[:40000], tools,
                           {"factor_lookup": lookup}, check, args, args.max_calls, fixes=3)
    return {"factors": batch, "candidates": cands, "finish": finish, "answer": ans}


def merge_item(pair, D, args):
    a, b = pair
    user = {x: {"definition": D[x]["definition"], "levels": D[x]["levels"], "examples": D[x]["examples"]} for x in (a, b)}
    tools = [P.tool("submit", "Submit the verdict.", {"answer": {"type": "object"}}, ["answer"])]
    check = lambda ans: [] if isinstance(ans, dict) and ans.get("verdict") in ("same", "subsumed", "different") else ["submit a verdict"]
    ans, finish, _ = P.run(MERGE, json.dumps(user, ensure_ascii=False)[:30000], tools, {}, check, args, 0, fixes=3)
    return {"pair": [a, b], "finish": finish, "answer": ans}


def run(args):
    D = defined()
    done = set()
    if Path(args.out).exists():
        for r in map(json.loads, open(args.out)):
            done.update(r.get("factors") or ["|".join(r.get("pair") or [])])
    if args.mode == "splits":
        # every factor split off by factor_defs is a new factor like any other: map it onto an existing one or keep it
        census = json.load(open("runs/factor-census.json"))
        splits = []
        for r in map(json.loads, open("runs/factor-defs.jsonl")):
            for sn in ((r.get("answer") or {}).get("senses") or [])[1:]:
                if sn["factor"] not in done: splits.append(sn["factor"])
        for f in splits:  # give each split the census shape the tail prompt reads: its levels and its own examples
            census[f] = {"levels": [[l, 0] for l in D[f]["levels"]], "n": 0}
        index = {"examples": {}}
        for f in splits:
            for e in D[f]["examples"]:
                index["examples"].setdefault(f"{f}:{e['level']}", []).append({"task": e["task"], "name": e["condition"], "description": e["description"]})
        others = {k: v for k, v in D.items()}
        jobs = [splits[i:i + args.batch] for i in range(0, len(splits), args.batch)]
        fn = lambda b: tail_item(b, census, index, {k: v for k, v in others.items() if k not in b}, args)
    elif args.mode == "tail":
        census = json.load(open("runs/factor-census.json")); index = json.load(open("runs/atom-index.json"))
        ranked = [f for f, _ in sorted(census.items(), key=lambda kv: -kv[1]["n"]) if f != "level"]
        tail = [f for f in ranked[args.skip:] if f not in D and f not in done]
        jobs = [tail[i:i + args.batch] for i in range(0, len(tail), args.batch)]
        fn = lambda b: tail_item(b, census, index, D, args)
    else:
        pairs = []
        for r in map(json.loads, open("runs/factor-defs.jsonl")):
            for s in ((r.get("answer") or {}).get("senses") or []):
                for o in s.get("same_as") or []:
                    p = tuple(sorted((s["factor"], o)))
                    if o in D and p not in pairs and "|".join(p) not in done: pairs.append(p)
        jobs, fn = pairs, (lambda p: merge_item(p, D, args))
    print(len(jobs), "jobs", flush=True)
    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        def safe(j):
            try:
                return fn(j)
            except Exception as e:  # noqa: BLE001
                return {"factors" if args.mode == "tail" else "pair": list(j), "finish": f"error: {e}", "answer": None}
        for r in pool.map(safe, jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r.get("factors") or r.get("pair"), r["finish"], flush=True)


def aliases(args):
    """Atom aliases from merge verdicts (`same`) and tail mappings (`maps_to`): OUT is the merges or tail file;
    writes OUT with .aliases.json: {"old:level": {"to": "kept:level", "source": "merge|tail", "why": ...}}."""
    out = {}
    for r in map(json.loads, open(args.out)):
        a = r.get("answer") or {}
        if "pair" in r and a.get("verdict") == "same" and a.get("keep") in r["pair"]:
            old = next(x for x in r["pair"] if x != a["keep"])
            for k, v in (a.get("level_map") or {}).items():
                src = k if ":" in k else f"{old}:{k}"
                if src.split(":")[0] == old:
                    out[src] = {"to": v if ":" in v else f"{a['keep']}:{v}", "source": "merge", "why": a.get("why")}
        for x in a.get("factors") or []:
            if x.get("decision") == "maps_to":
                for l in x.get("levels") or []:
                    to = l.get("maps_to_level") or l.get("level")
                    out[f"{x['factor']}:{l.get('level')}"] = {"to": f"{x['maps_to']}:{to}", "source": "tail",
                                                              "new_level": not l.get("maps_to_level"),
                                                              "definition": l.get("definition"), "why": x.get("why")}
    Path(args.out).with_suffix(".aliases.json").write_text(json.dumps(out, ensure_ascii=False, indent=1))
    print(len(out), "aliases")


def show(args):
    for r in map(json.loads, open(args.out)):
        a = r.get("answer") or {}
        if "pair" in r:
            print(r["pair"], a.get("verdict"), "keep", a.get("keep"), "|", str(a.get("why"))[:200]); continue
        for x in a.get("factors") or []:
            lv = "; ".join(f"{l.get('level')}->{l.get('maps_to_level') or 'NEW'}" for l in x.get("levels") or [])
            print(f"{x.get('factor')}: {x.get('decision')} {x.get('maps_to') or ''} [{lv[:150]}] | {str(x.get('why') or x.get('definition'))[:160]}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["splits", "tail", "merges", "aliases", "show"]); ap.add_argument("out")
    ap.add_argument("--skip", type=int, default=400); ap.add_argument("--batch", type=int, default=5)
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=6); ap.add_argument("--max-tokens", type=int, default=12000)
    ap.add_argument("--temperature", type=float, default=1.0); ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.mode == "show":
        show(args)
    elif args.mode == "aliases":
        aliases(args)
    else:
        run(args)


if __name__ == "__main__":
    main()
