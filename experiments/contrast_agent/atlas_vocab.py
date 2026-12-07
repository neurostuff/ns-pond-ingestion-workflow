"""Qwen3.8 writes each paradigm's condition vocabulary and simple contrast types in the atlas's own atoms (H27).

    python -I atlas_vocab.py build OUT_DIR TASK [TASK ...]     # per-task material from the atlas build (CPU)
    python -I atlas_vocab.py run OUT_DIR TASK [TASK ...] --model M --url U
    python -I atlas_vocab.py apply OUT_DIR TASK [TASK ...]     # assign every atlas analysis of the task to a type (CPU)
    python -I atlas_vocab.py split OUT_DIR TASK [TASK ...]     # move or split task instances by their contrasts (CPU)

Order: tasks come from text matching (the atlas's current assignment), each task's vocabulary is built from its own
analyses, and the audit (`split`) then proposes moving task instances whose contrasts belong to another task, or
splitting them off into a new one, when enough papers report those contrasts.

A record lists each task's conditions; an analysis combines conditions with signs (its effect cells); the atlas
maps the cells to atoms (`axis:value`) on a positive and a negative side, with held atoms (what the comparison is
held within) and material atoms (implementation). For one paradigm, this collects every atom with its counts and
the paper phrases behind it (cell levels paired with the atoms on the same side), every identity (positive vs
negative atoms) with its counts, and examples of analyses with empty sides. Qwen writes:
- the condition vocabulary: axes, each with a role (`comparison`: varied to make the paradigm's contrasts;
  `context`: a comparison is held within it, e.g. phase, previous trial; `implementation`: stimuli, response,
  modality, which never change what a contrast means), values, and aliases folding synonymous atoms;
- the simple contrast types: positive vs negative atom sets over comparison axes, each with its inverse and
  whether its negative side is a baseline.
Checks: types use only vocabulary atoms after aliases; every identity reported by 3+ papers is a type or rejected
with a reason; an alias points at a vocabulary value; an inverse names a type that names it back. `apply` then
assigns each atlas analysis deterministically (aliases, then the type whose sides equal its comparison atoms),
leaving the held and implementation atoms as its facets.
"""
import argparse, collections, json, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402

B = Path("/data2/james/atlas-catalog-20261128/build-v4j")
V = lambda x: (x.get("value") if isinstance(x, dict) else x)
ROLES = ("comparison", "context", "implementation", "baseline")


def identities():
    notes = json.load(open(B / "neurostore-production" / "annotation.json"))["notes"]
    atlas = {n["analysis"] for n in notes if n["note"].get("constructs")}
    return [x for x in map(json.loads, open(B / "export" / "export.tsv.identities.jsonl")) if x["neurostore_analysis"] in atlas]


def art_map():
    import sqlite3
    cat = sqlite3.connect("file:/data/alejandro/projects/ns-pond/catalog/catalog.sqlite?mode=ro", uri=True)
    out = {}
    for art, s in cat.execute("select article_id, summary from artifacts where stage='sync'"):
        try:
            b = json.loads(s).get("base_study_id")
        except Exception:
            continue
        if b:
            out[b] = art
    return out


def side(x, k):
    return tuple(sorted((x.get("identity") or {}).get(k) or []))


def build(out, tasks):
    out.mkdir(parents=True, exist_ok=True)
    ids, arts = identities(), art_map()
    for task in tasks:
        xs = [x for x in ids if task in (x.get("tasks") or [])]
        atoms = collections.defaultdict(lambda: {"analyses": 0, "papers": set(), "roles": collections.Counter(), "phrases": collections.Counter()})
        pairs = collections.defaultdict(lambda: {"analyses": 0, "papers": set(), "held": collections.Counter(), "names": collections.Counter()})
        empty = []
        for x in xs:
            idn = x.get("identity") or {}
            for k in ("positive", "negative", "held", "material"):
                for a in idn.get(k) or []:
                    atoms[a]["analyses"] += 1; atoms[a]["papers"].add(x["paper"]); atoms[a]["roles"][k] += 1
            pos, neg = side(x, "positive"), side(x, "negative")
            if not pos and not neg:
                if len(empty) < 25:
                    empty.append({"neurostore_analysis": x["neurostore_analysis"], "kind": x.get("kind"), "frame": idn.get("frame"),
                                  "record_name": x.get("record_name")})
                continue
            p = pairs[(pos, neg, idn.get("frame"))]
            p["analyses"] += 1; p["papers"].add(x["paper"]); p["names"][str(x.get("record_name"))[:80]] += 1
            for h in idn.get("held") or []:
                p["held"][h] += 1
            art = arts.get(x["paper"])
            rec = P.record_of(art) if art else None
            ra = next((a for a in (rec or {}).get("analyses") or [] if a["local_id"] == x["record_analysis"]), None)
            for c in ((ra or {}).get("effect") or {}).get("cells") or []:
                d, lv = V(c.get("direction")), str(V(c.get("level")) or "")[:60]
                for a in (pos if d == "positive" else neg if d == "negative" else ()):
                    atoms[a]["phrases"][lv] += 1
        n_empty = sum(1 for x in xs if not side(x, "positive") and not side(x, "negative"))
        fam = A.INVENTORY.get(task, {}).get("family")
        mat = {"task": task, "name": A.INVENTORY.get(task, {}).get("name"),
               "related_tasks": {k: v.get("name") for k, v in A.INVENTORY.items() if v.get("family") == fam and k != task},
               "analyses": len(xs),
               "papers": len({x["paper"] for x in xs}), "empty_sides": n_empty, "empty_examples": empty,
               "atoms": {a: {"analyses": v["analyses"], "papers": len(v["papers"]), "as": dict(v["roles"]),
                             "phrases": [p for p, _ in v["phrases"].most_common(6)]}
                         for a, v in sorted(atoms.items(), key=lambda kv: -kv[1]["analyses"])},
               "identities": [{"positive": list(k[0]), "negative": list(k[1]), "frame": k[2], "analyses": v["analyses"],
                               "papers": len(v["papers"]), "held": [h for h, _ in v["held"].most_common(4)],
                               "names": [n for n, _ in v["names"].most_common(3)]}
                              for k, v in sorted(pairs.items(), key=lambda kv: -kv[1]["analyses"])]}
        (out / f"material-{task}.json").write_text(json.dumps(mat, indent=1, ensure_ascii=False))
        print(task, len(xs), "analyses,", len(mat["atoms"]), "atoms,", len(mat["identities"]), "identities,", n_empty, "empty")


SYSTEM = """You write one task paradigm's condition vocabulary for a brain atlas, from how papers' conditions were
mapped to atoms (`axis:value`). A task is a paradigm defined by its logic; its stimuli, response and modality are
implementation and never make another task or another contrast. Each analysis compares a positive set of
condition atoms with a negative set; held atoms say what the comparison was held within; material atoms are the
implementation. Using the material (atoms with counts and the paper phrases behind them; identities with counts;
analyses with empty sides), and the papers when needed (search_task_papers), write:
1. axes: every axis used, with its role -- `comparison` (papers compare its values directly to make this task's
   contrasts: congruency in Stroop, and previous-trial congruency too when papers contrast post-congruent with
   post-incongruent trials), `context` (only ever held: a comparison is computed within one of its values, e.g.
   a phase or a block type, and no paper compares its values directly), `implementation` (stimuli, response,
   modality, the judged dimension), or `baseline` (fixation, rest, implicit or low-level control conditions a
   condition is compared against) -- and its values. A value names one condition of its axis; a property of
   blocks or lists (proportion congruent, block type, session) is its own context axis, not a value of the
   trial axis (mostly-congruent blocks are `proportion_congruent:mostly_congruent`, not a congruency value). Values
   are plain words, never `key=value` strings: split such atoms into their axis and value;
2. aliases: atoms that mean the same thing folded onto one value (`"congruency:inc": "congruency:incongruent"`);
3. types: the simple contrasts this task's papers run, each a positive and a negative set of comparison atoms,
   with an `id`, a `label`, its `inverse` (a type id or null), `baseline` (true when the negative side is a
   baseline such as neutral trials, fixation or rest), and `deactivation` (true when the positive side is the
   baseline: fixation > 2-back maps task-related deactivation; it is a type, the inverse of its task > baseline
   type, and its constructs are linked with the opposite polarity);
4. rejected: identities reported by 3+ papers that are not this task's simple contrasts, each with why and, when
   the comparison shows the analysis belongs to another task, `task`: that task's id from `related_tasks`, or
   "new: <name>" for a task the inventory lacks. A task follows from what its analyses compare: valence
   comparisons (negative vs neutral words) in a Stroop task mean the emotional Stroop task, not a Stroop contrast;
5. notes: what the empty-sided analyses are, and anything a curator should fix.
Every identity reported by 3+ papers must be a type (after aliases, held and implementation atoms aside) or be
rejected. At most {max_calls} tool calls. Submit {{"axes": [{{"axis": "...", "role": "...", "values": ["..."]}}],
"aliases": {{"atom": "atom"}}, "types": [{{"id": "...", "label": "...", "positive": ["axis:value"],
"negative": ["axis:value"], "inverse": "... or null", "baseline": false, "deactivation": false}}],
"rejected": [{{"positive": [...], "negative": [...], "why": "...", "task": "<related task id, new: name, or null>"}}],
"notes": "..."}}"""


def canon(atoms, aliases):
    return tuple(sorted({aliases.get(a, a) for a in atoms}))


def problems(ans, mat):
    if not isinstance(ans, dict) or not isinstance(ans.get("types"), list) or not ans.get("axes"):
        return ["submit {axes, aliases, types, rejected, notes}"]
    p = []
    role = {}
    for ax in ans["axes"]:
        if not isinstance(ax, dict) or ax.get("role") not in ROLES:
            p.append(f"axis {ax!r}: role must be one of {', '.join(ROLES)}"); continue
        role[ax["axis"]] = ax["role"]
    vocab = {f"{ax['axis']}:{v}" for ax in ans["axes"] if isinstance(ax, dict) for v in ax.get("values") or []}
    al = ans.get("aliases") or {}
    p += [f"alias {a} -> {b}: {b} is not a vocabulary value" for a, b in al.items() if b not in vocab]
    p += [f"value {v!r} is a key=value string; split it into its axis and value" for v in vocab if "=" in v]
    p += [f"type {t.get('id')}: a baseline atom on the positive side makes a deactivation type; mark it deactivation: true"
          for t in ans["types"] if not t.get("deactivation")
          and any(role.get(al.get(a, a).split(":")[0]) == "baseline" for a in t.get("positive") or [])]
    comp = lambda atoms: tuple(sorted(a for a in canon(atoms, al) if role.get(a.split(":")[0]) in ("comparison", "baseline")))
    types = {}
    for t in ans["types"]:
        tid = t.get("id")
        for a in (t.get("positive") or []) + (t.get("negative") or []):
            if al.get(a, a) not in vocab:
                p.append(f"type {tid}: {a} is not a vocabulary value")
            elif role.get(al.get(a, a).split(":")[0]) not in ("comparison", "baseline"):
                p.append(f"type {tid}: {a} is on a {role.get(al.get(a, a).split(':')[0])} axis; types compare comparison "
                         "atoms (against a baseline atom at most)")
        types[(comp(t.get("positive") or []), comp(t.get("negative") or []))] = tid
    ids = {t.get("id"): t for t in ans["types"]}
    p += [f"type {t['id']}: inverse {t['inverse']} is not a type that names it back" for t in ans["types"]
          if t.get("inverse") and (ids.get(t["inverse"]) or {}).get("inverse") != t["id"]]
    rej = {(comp(r.get("positive") or []), comp(r.get("negative") or [])) for r in ans.get("rejected") or [] if isinstance(r, dict)}
    rel = set(mat.get("related_tasks") or {})
    for i in mat["identities"]:
        if i["papers"] < 3:
            continue
        raw = canon(i["positive"], al), canon(i["negative"], al)
        axes = {a.split(":")[0] for a in raw[0]} ^ {a.split(":")[0] for a in raw[1]} | {
            a.split(":")[0] for a in set(raw[0]) ^ set(raw[1])}
        held = [a for a in axes if role.get(a) in ("context", "implementation")]
        k = (comp(i["positive"]), comp(i["negative"]))
        rj = next((r for r in ans.get("rejected") or [] if isinstance(r, dict)
                   and (comp(r.get("positive") or []), comp(r.get("negative") or [])) == k), None)
        if held and not k[0] and not (rj and rj.get("task")):
            p.append(f"identity {i['positive']} > {i['negative']} ({i['papers']} papers) compares {held} directly: make "
                     "that axis `comparison` (it can still be held in other analyses), or reject it naming the task "
                     "this comparison belongs to")
    p += [f"rejected {r.get('positive')} > {r.get('negative')}: task {r['task']!r} is neither a related task id nor 'new: <name>'"
          for r in ans.get("rejected") or [] if isinstance(r, dict) and r.get("task")
          and r["task"] not in rel and not str(r["task"]).startswith("new:")]
    for i in mat["identities"]:
        if i["papers"] < 3:
            continue
        k = (comp(i["positive"]), comp(i["negative"]))
        if k not in types and k not in rej:
            p.append(f"identity {i['positive']} > {i['negative']} ({i['papers']} papers) is neither a type nor rejected; "
                     f"as a type it is {list(k[0])} > {list(k[1]) or '[] (an empty negative side is the implicit baseline)'}, "
                     "held and implementation atoms aside")
    return p


def item(out, task, args):
    mat = json.loads((out / f"material-{task}.json").read_text())
    must = [i for i in mat["identities"] if i["papers"] >= 3]
    show = {**mat, "identities": must + [i for i in mat["identities"] if i["papers"] == 2][:max(0, 80 - len(must))],
            "atoms": dict(list(mat["atoms"].items())[:120])}
    user = json.dumps(show, ensure_ascii=False)[:args.max_chars]
    tools = [A.TOOLS[[t["name"] for t in A.TOOLS].index("search_task_papers")],
             P.tool("submit", "Submit the vocabulary.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"search_task_papers": lambda a: A.search_task_papers(P.dbs(), "", a.get("task", task), a["query"], a.get("k", 8))}
    try:
        ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, lambda a: problems(a, mat),
                                   args, args.max_calls, fixes=3)
    except Exception as e:  # noqa: BLE001 - one task's request error must not end the others
        return {"task": task, "finish": f"error: {e}", "vocabulary": None, "trace": []}
    return {"task": task, "finish": finish, "vocabulary": ans, "trace": trace}


def consensus(out, tasks, runs):
    """Merge a task's independent runs: majority role per axis, aliases and types and rejections kept when most
    runs agree (types matched by their comparison atoms under the merged roles and aliases), inverses recomputed.
    Writes vocab-<task>.json and reports how stable the types were."""
    need = runs // 2 + 1
    for task in tasks:
        vs = [json.loads(f.read_text())["vocabulary"] for f in sorted(out.glob(f"vocab-{task}.r*.json"))]
        vs = [v for v in vs if isinstance(v, dict) and v.get("types")]
        if not vs:
            print(task, "no usable runs"); continue
        roles, values = collections.defaultdict(collections.Counter), collections.defaultdict(set)
        for v in vs:
            for ax in v.get("axes") or []:
                if isinstance(ax, dict) and ax.get("role") in ROLES:
                    roles[ax["axis"]][ax["role"]] += 1; values[ax["axis"]] |= set(ax.get("values") or [])
        role = {a: c.most_common(1)[0][0] for a, c in roles.items()}
        al_votes = collections.Counter((a, b) for v in vs for a, b in (v.get("aliases") or {}).items())
        al = {a: b for (a, b), n in al_votes.items() if n >= min(need, len(vs))}
        key = lambda atoms: tuple(sorted(a for a in canon(atoms, al) if role.get(a.split(":")[0]) in ("comparison", "baseline")))
        tv, first = collections.Counter(), {}
        for v in vs:
            seen = set()
            for t in v.get("types") or []:
                k = (key(t.get("positive") or []), key(t.get("negative") or []))
                if k[0] and k not in seen:
                    seen.add(k); tv[k] += 1; first.setdefault(k, t)
        rv, rfirst = collections.Counter(), {}
        for v in vs:
            for r in v.get("rejected") or []:
                if isinstance(r, dict):
                    k = (key(r.get("positive") or []), key(r.get("negative") or []))
                    rv[k] += 1; rfirst.setdefault(k, r)
        keep = [k for k, n in tv.items() if n >= min(need, len(vs))]
        types = []
        for k in keep:
            t = dict(first[k]); t["positive"], t["negative"] = list(k[0]), list(k[1]); t["runs"] = tv[k]
            types.append(t)
        ids = {(tuple(t["positive"]), tuple(t["negative"])): t["id"] for t in types}
        for t in types:
            t["inverse"] = ids.get((tuple(t["negative"]), tuple(t["positive"])))
        rejected = [dict(rfirst[k], runs=n) for k, n in rv.items() if n >= min(need, len(vs)) and k not in set(keep)]
        merged = {"axes": [{"axis": a, "role": role[a], "values": sorted(values[a])} for a in role], "aliases": al,
                  "types": types, "rejected": rejected, "notes": f"consensus of {len(vs)} runs"}
        mat = json.loads((out / f"material-{task}.json").read_text())
        probs = problems(merged, mat)
        (out / f"vocab-{task}.json").write_text(json.dumps({"task": task, "finish": "consensus", "runs": len(vs),
                                                             "problems": probs, "vocabulary": merged}, indent=1, ensure_ascii=False))
        all_runs = sum(1 for k in keep if tv[k] == len(vs))
        print(f"{task}: {len(vs)} runs, {len(tv)} distinct types, {len(keep)} kept ({all_runs} in every run), "
              f"{len(rejected)} rejected, {len(probs)} problems")


def apply(out, tasks):
    ids = identities()
    for task in tasks:
        v = json.loads((out / f"vocab-{task}.json").read_text())["vocabulary"] or {}
        al = v.get("aliases") or {}
        role = {ax["axis"]: ax["role"] for ax in v.get("axes") or [] if isinstance(ax, dict)}
        comp = lambda atoms: tuple(sorted(a for a in canon(atoms, al) if role.get(a.split(":")[0]) in ("comparison", "baseline")))
        types = {(comp(t.get("positive") or []), comp(t.get("negative") or [])): t["id"] for t in v.get("types") or []}
        c, rows = collections.Counter(), []
        for x in (x for x in ids if task in (x.get("tasks") or [])):
            idn = x.get("identity") or {}
            k = (comp(idn.get("positive") or []), comp(idn.get("negative") or []))
            tid = types.get(k)
            facets = sorted(set(canon((idn.get("held") or []) + (idn.get("material") or []), al))
                            | {a for a in canon((idn.get("positive") or []) + (idn.get("negative") or []), al)
                               if role.get(a.split(":")[0]) not in ("comparison", "baseline")})
            raw = (idn.get("positive") or []) + (idn.get("negative") or [])
            c["typed" if tid else "empty sides" if not raw else "compares only context or implementation atoms"
              if not k[0] and not k[1] else "untyped"] += 1
            rows.append({"neurostore_analysis": x["neurostore_analysis"], "type": tid, "facets": facets})
        (out / f"assigned-{task}.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
        print(task, dict(c), "| types used:", len({r["type"] for r in rows if r["type"]}), "of", len(types))


def split(out, tasks, min_papers=3):
    """Proposals to move task instances, or split them off into a task of their own, from the contrasts they report.

    Tasks come first from text matching (the atlas's current assignment); each task's vocabulary is built from its
    own analyses; then a task instance (one paper's task, as the record lists it) whose analyses report a comparison
    the vocabulary rejected toward another task (or `new: <name>`) points there. Instances reporting only such
    comparisons are proposed to move; instances that also report the task's own types are `mixed` (a paper may run
    both tasks, or one design analysed both ways) and left for review. A proposal needs `min_papers` papers."""
    vocab = {t: json.loads((out / f"vocab-{t}.json").read_text())["vocabulary"] or {} for t in tasks
             if (out / f"vocab-{t}.json").exists()}
    arts = art_map()
    props = collections.defaultdict(lambda: {"papers": set(), "move": [], "mixed": [], "contrasts": collections.Counter()})
    for t, v in vocab.items():
        al = v.get("aliases") or {}
        role = {ax["axis"]: ax["role"] for ax in v.get("axes") or [] if isinstance(ax, dict)}
        key = lambda atoms: tuple(sorted(a for a in canon(atoms, al) if role.get(a.split(":")[0]) in ("comparison", "baseline")))
        own = {(key(x.get("positive") or []), key(x.get("negative") or [])) for x in v.get("types") or []}
        away = {k: r["task"] for r in v.get("rejected") or [] if isinstance(r, dict) and r.get("task")
                for k in [(key(r.get("positive") or []), key(r.get("negative") or []))] if k[0]}   # empty sides match nothing
        inst = collections.defaultdict(lambda: {"own": 0, "away": collections.Counter(), "analyses": []})
        for x in identities():
            if t not in (x.get("tasks") or []):
                continue
            idn = x.get("identity") or {}
            k = (key(idn.get("positive") or []), key(idn.get("negative") or []))
            rec = P.record_of(arts.get(x["paper"])) if arts.get(x["paper"]) else None
            ra = next((a for a in (rec or {}).get("analyses") or [] if a["local_id"] == x["record_analysis"]), {})
            rt = ",".join(sorted(ra.get("tasks") or [])) or "?"
            i_ = inst[(x["paper"], rt)]
            i_["analyses"].append(x["neurostore_analysis"])
            if k in own:
                i_["own"] += 1
            elif k in away:
                i_["away"][away[k]] += 1
                props[(t, away[k])]["contrasts"][f"{' + '.join(k[0])} > {' + '.join(k[1]) or '-'}"] += 1
        for (paper, rt), i_ in inst.items():
            for dest, n in i_["away"].items():
                pr = props[(t, dest)]
                pr["papers"].add(paper)
                (pr["mixed"] if i_["own"] else pr["move"]).append({"paper": paper, "record_task": rt, "away": n,
                                                                    "own": i_["own"], "analyses": i_["analyses"]})
    rows = [{"from": a, "to": b, "papers": len(p_["papers"]), "move": p_["move"], "mixed": p_["mixed"],
             "contrasts": p_["contrasts"].most_common(6), "proposed": len(p_["papers"]) >= min_papers}
            for (a, b), p_ in sorted(props.items(), key=lambda kv: -len(kv[1]["papers"]))]
    (out / "split.json").write_text(json.dumps(rows, indent=1, ensure_ascii=False))
    for r in rows:
        print(f"{'PROPOSE' if r['proposed'] else 'below  '} {r['from']} -> {r['to']}: {r['papers']} papers "
              f"({len(r['move'])} instances move, {len(r['mixed'])} mixed) via {r['contrasts'][:3]}")


def render_type(t):
    return f"{' + '.join(t.get('positive') or [])} > {' + '.join(t.get('negative') or []) or 'implicit baseline'}"


def constructs(out, tasks, args, min_papers=3):
    """Construct links per consensus contrast type (S8): the type's member papers are the atlas analyses assigned to
    it; pool_agent.construct_item finds claims with polarity and design or result evidence. Types reported by fewer
    than `min_papers` papers are left out."""
    arts = art_map()
    ids = {x["neurostore_analysis"]: x for x in identities()}
    jobs = []
    for task in tasks:
        v = json.loads((out / f"vocab-{task}.json").read_text())["vocabulary"] or {}
        by = {t["id"]: t for t in v.get("types") or []}
        mem = collections.defaultdict(list)
        for r in map(json.loads, open(out / f"assigned-{task}.jsonl")):
            x = ids.get(r["neurostore_analysis"])
            if r["type"] and x and arts.get(x["paper"]):
                mem[r["type"]].append((arts[x["paper"]], x["record_analysis"], x.get("record_name"), None))
        for tid, m in mem.items():
            if len({a for a, *_ in m}) >= min_papers and tid in by:
                t = by[tid]
                ty = {"id": tid, "canonical": render_type(t), "definition": t.get("label")}
                inv = by.get(t.get("inverse") or "")
                jobs.append((task, ty, m, render_type(inv) if inv else None))
    done = {(json.loads(l)["task"], json.loads(l)["type"]) for l in open(out / "constructs.jsonl")} \
        if (out / "constructs.jsonl").exists() else set()
    jobs = [j for j in jobs if (j[0], j[1]["id"]) not in done]
    print(len(jobs), "types", flush=True)
    with open(out / "constructs.jsonl", "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda j: P.construct_item(*j, args), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["task"], r["type"], r.get("finish"), [c.get("construct") for c in (r.get("answer") or {}).get("constructs") or []], flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "run", "consensus", "apply", "split", "constructs"]); ap.add_argument("out"); ap.add_argument("tasks", nargs="+")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-tokens", type=int, default=12000); ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4); ap.add_argument("--max-calls", type=int, default=6)
    ap.add_argument("--max-chars", type=int, default=60000, help="packet size; keep prompt + max-tokens under the context")
    ap.add_argument("--runs", type=int, default=3, help="independent runs per task, merged by consensus")
    args = ap.parse_args()
    out = Path(args.out)
    if args.mode == "build":
        build(out, args.tasks)
    elif args.mode == "run":     # independent runs, kept as vocab-<task>.r<k>.json; `consensus` merges them
        jobs = [(t, k) for t in args.tasks for k in range(args.runs) if not (out / f"vocab-{t}.r{k}.json").exists()]
        with ThreadPoolExecutor(args.workers) as pool:
            for (t, k), r in zip(jobs, pool.map(lambda j: item(out, j[0], args), jobs)):
                (out / f"vocab-{t}.r{k}.json").write_text(json.dumps(r, indent=1, ensure_ascii=False))
                print(t, k, r["finish"], len((r["vocabulary"] or {}).get("types") or []), "types", flush=True)
    elif args.mode == "consensus":
        consensus(out, args.tasks, args.runs)
    elif args.mode == "constructs":
        constructs(out, args.tasks, args)
    elif args.mode == "split":
        split(out, args.tasks)
    else:
        apply(out, args.tasks)


if __name__ == "__main__":
    main()
