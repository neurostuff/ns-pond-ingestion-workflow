"""Resolve each paper label of an analysis's sides to condition atoms, citing the sentence that defines it (PRD D12).

    python -I resolve_labels.py run IDS.txt OUT.jsonl      # IDS: lines "neurostore_analysis article"
    python -I resolve_labels.py show OUT.jsonl

One Qwen call per paper over the labels of its listed analyses. Code finds candidate sentences (the label as a
token, "(LABEL)", "LABEL =") and gives the record's own conditions with their current atoms and the shared factor
names. Qwen returns, per label, the atoms it stands for in this paper and the sentence ids that define it, or why it
cannot be resolved. A cited sentence must contain the label (or, for a label that is a phrase, its words): checked.
"""
import argparse, collections, json, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402
import atlas_vocab as AV  # noqa: E402

V = lambda x: x.get("value") if isinstance(x, dict) else x
CENSUS = Path("runs/factor-census.json")
QUALIFIERS = {k: v for k, v in json.loads((Path(__file__).resolve().parent / "qualifiers.json").read_text()).items() if not k.startswith("_")}

SYSTEM = """You resolve the condition labels of neuroimaging analyses to condition atoms, from the paper itself.
Each analysis compares conditions; its sides are written with the paper's own labels (codes such as "INC", "DPM",
"A", or phrases such as "hits", "no reward"). For each label, find the sentence(s) where this paper defines what
the label is (its trials, stimuli, instruction, or how trials were sorted) and give the atoms it stands for:
`factor:level`, using a factor name from the list given when one means the same thing, else `new:factor:level`.

Rules:
- Use a listed factor only when its definition, and the level's definition, say what this paper's label is.
  A factor whose name fits but whose definition does not is wrong: "DPM" (trials sorted by eye movements to the
  matching face) is not `match:match` if `match` means two stimuli correspond. Then use `new:factor:level`.
- The definition decides, not the label: "C" is `congruency:congruent` only if the paper's C trials are the
  congruent ones; if C is a neutral or control condition, say so. Two labels get the same atoms only if their
  definitions agree.
- One label may stand for several atoms (e.g. "HD" = human dynamic images: `stimulus:bodies` is wrong if they are
  photographs of people moving; give `content:human`, `motion:moving`). Give each level on the side it belongs to:
  "hits" are correct trials only.
- A label is one condition; its atoms hold together. Never give one factor two levels in a label unless they
  belong to two events of the condition: then use the specific factor if one exists (stimulus side vs response
  side, sample vs target modality) or name the event or channel, `emotion[target]:fear`, `emotion[distractor]:happy`;
  a movie whose spoken word is positive and whose face and voice are negative is `valence[verbal]:positive`,
  `valence[nonverbal]:negative`. Take the qualifier from `qualifiers`; if none fits, write your own and define it
  under `new_qualifiers` ({{"name": "definition"}}).
  A factor applied to one event is the plain factor with that event's phase (`valence:negative` and `phase:cue`).
- A label that pools several conditions (e.g. "NV resolution" = foe judgments of V+NV- movies and friend
  judgments of V-NV+ movies) gets `conditions`: one atom list per pooled condition, instead of `atoms`.
- Name each factor's level, not a compound ("past counterfactual" is `content:past` and `thought:counterfactual`).
  Never use the factor `level`.
- Evidence: sentence ids of this paper whose text contains the label (or its long form), where the paper defines
  it. If the paper never defines a label, give no atoms and say why in `unresolved`.
- `record_condition`: the id of the record condition this label is, if one matches, else null.
`factor_names` lists every shared factor; `factor_definitions` defines those this paper's record already uses;
look up any other with factor_lookup before using it. Tools: grep_paper (regex over the paper), read_paper (a
sentence with its neighbours), factor_lookup. At most {max_calls} calls.
Submit {{"new_qualifiers": {{}}, "labels": [{{"label": "...", "atoms": ["factor:level", ...] or omitted, "conditions": [["factor:level", ...], ...] or omitted, "evidence": ["sid", ...],
  "record_condition": "cond_..." or null, "unresolved": null}}]}}"""


DEFS = Path("runs/factor-defs.jsonl")


def factor_list(k=150):
    """Factor name -> its definition and levels with definitions (from S5b, one entry per sense), else example levels."""
    c = json.loads(CENSUS.read_text())
    top = sorted(c.items(), key=lambda kv: -kv[1]["n"])[:k]
    out = {f: {"levels": [l for l, _ in v["levels"][:8]]} for f, v in top if f != "level"}
    if DEFS.exists():
        for r in map(json.loads, open(DEFS)):
            for sense in ((r.get("answer") or {}).get("senses") or []):
                out[sense["factor"]] = {"definition": sense.get("definition"),
                                        "levels": {l.get("level"): l.get("definition") for l in sense.get("levels") or []}}
    return out


def analyses_of(ids):
    want = collections.defaultdict(set)
    for line in open(ids):
        if line.strip():
            ns, art = line.split()[:2]; want[art].add(ns)
    by, arts = collections.defaultdict(dict), AV.art_map()
    for x in AV.identities():
        art = arts.get(x["paper"])
        if art and x["neurostore_analysis"] in want.get(art, ()):
            by[art].setdefault(x["neurostore_analysis"], x)
    return by


def mentions(label, text):
    lab = label.strip()
    if len(lab) <= 6 and " " not in lab:
        return re.search(r"(?<![A-Za-z0-9])" + re.escape(lab) + r"(?![A-Za-z0-9])", text) is not None
    ws = [w for w in re.findall(r"[a-z0-9]+", lab.lower()) if len(w) > 2]
    return bool(ws) and sum(w in text.lower() for w in ws) >= max(1, (len(ws) + 1) // 2)


def item(art, xs, args, factors):
    paper = A.Paper(P.dbs()["records"], art)
    rec = P.record_of(art) or {}
    ra = {a["local_id"]: a for a in rec.get("analyses") or []}
    conds = [{"id": c.get("local_id"), "name": V(c.get("name")), "description": V(c.get("description")),
              "atoms": [n.get("vocabulary", "").replace("condition atom: ", "") + ":" + str(n.get("value"))
                        for n in (c.get("name") or {}).get("normalized") or [] if "condition atom" in str(n.get("vocabulary"))]}
             for t in rec.get("tasks") or [] for c in t.get("conditions") or []]
    labels = collections.OrderedDict(); items = []
    for ns, x in xs.items():
        a = ra.get(x["record_analysis"]) or {}
        cells = [{"level": str(V(c.get("level")) or "").strip(), "direction": V(c.get("direction"))} for c in (a.get("effect") or {}).get("cells") or []]
        items.append({"id": ns, "name": V(a.get("name")), "definition": V(a.get("definition")), "cells": cells})
        for c in cells:
            if c["level"]: labels.setdefault(c["level"], [])
    text = {s: t for s, _, t in paper.sents}
    for lab in labels:
        hits = [s for s, _, t in paper.sents if mentions(lab, t)]
        labels[lab] = [f"[{s}] {text[s][:400]}" for s in hits[:6]]
    used = {a.split(":")[0] for c in conds for a in c["atoms"]} | {a.split(":")[0] for x in xs.values()
            for slot in ("positive", "negative", "held", "material") for a in x["identity"].get(slot) or []}
    shown = {f: factors[f] for f in used if f in factors}
    user = json.dumps({"qualifiers": {k: v["definition"] for k, v in QUALIFIERS.items()}, "factor_names": sorted(factors), "factor_definitions": shown, "record_conditions": conds, "analyses": items,
                       "labels": [{"label": l, "candidate_sentences": c} for l, c in labels.items()]}, ensure_ascii=False)[:40000]
    def lookup(a):
        q = [w for w in re.findall(r"[a-z0-9]+", str(a.get("query", "")).lower()) if len(w) > 2]
        hit = {f: d for f, d in factors.items() if any(w in f or w in json.dumps(d).lower() for w in q)}
        return json.dumps(dict(sorted(hit.items(), key=lambda kv: -sum(w in kv[0] for w in q))[:8]), ensure_ascii=False)[:6000]
    tools = [A.TOOLS[0], A.TOOLS[1],
             P.tool("factor_lookup", "Definitions and levels of shared factors whose name or definition contains the words.",
                    {"query": {"type": "string"}}, ["query"]),
             P.tool("submit", "Submit the resolutions.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8)),
                "factor_lookup": lookup}
    want = set(labels)

    def check(ans):
        xs_ = (ans or {}).get("labels") if isinstance(ans, dict) else None
        if not isinstance(xs_, list):
            return ['submit {"labels": [...]} with one entry per label']
        got = [x.get("label") for x in xs_ if isinstance(x, dict)]
        errs = []
        if set(got) != want:
            errs.append(f"answer each label exactly once: missing {sorted(want - set(got))}, extra {sorted(set(got) - want)}")
        for x in xs_:
            conds = x.get("conditions") if isinstance(x.get("conditions"), list) and x.get("conditions") else [x.get("atoms") or []]
            at, ev = [a for c in conds for a in (c if isinstance(c, list) else [])], x.get("evidence") or []
            if not at and not x.get("unresolved"):
                errs.append(f"{x.get('label')}: give atoms (or conditions) or `unresolved`")
            newq = (ans or {}).get("new_qualifiers") or {}
            for cond in conds:
                fl = collections.defaultdict(set)
                for t in (cond if isinstance(cond, list) else []):
                    f0, _, v0 = str(t).replace("new:", "", 1).partition(":")
                    fl[f0].add(v0)
                    for q in re.findall(r"\[([^\]]+)\]", f0):
                        if q not in QUALIFIERS and not (isinstance(newq, dict) and newq.get(q)):
                            errs.append(f"{x.get('label')}: qualifier [{q}] is not listed; use a listed one or define it in new_qualifiers")
                for f0, vs in fl.items():
                    if len(vs) > 1 and "[" not in f0:
                        errs.append(f"{x.get('label')}: {f0} has two levels {sorted(vs)} in one condition; name each level's event or "
                                    f"channel ({f0}[target]:..., {f0}[verbal]:...) or use specific factors")
            for t in at:
                parts = re.sub(r"\[[^\]]+\]", "", str(t)).split(":")
                if parts[0] == "new" and len(parts) == 3:
                    continue
                if len(parts) != 2 or parts[0] not in factors and parts[0] != "kind":
                    errs.append(f"{x.get('label')}: atom {t!r} must be factor:level with a listed factor, or new:factor:level")
                elif parts[0] == "level":
                    errs.append(f"{x.get('label')}: never use the factor `level`")
            if at:
                bad = [e for e in ev if str(e) not in map(str, text)]
                if not ev or bad:
                    errs.append(f"{x.get('label')}: evidence must be sentence ids of this paper; bad {bad}")
                elif not any(mentions(x.get("label", ""), text.get(int(e), text.get(str(e), ""))) for e in ev if str(e).isdigit()):
                    errs.append(f"{x.get('label')}: no cited sentence contains the label; cite where the paper defines it, or set `unresolved`")
        return errs
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args, args.max_calls, fixes=3)
    out = {"article": art, "ids": sorted(xs), "labels": list(labels), "items": items, "finish": finish, "answer": ans}
    if isinstance(ans, dict) and isinstance(ans.get("labels"), list):
        out["sides"] = {it["id"]: sides(it, ans["labels"]) for it in items}
    return out


def run(args):
    factors = factor_list()
    by = analyses_of(args.ids)
    with open(args.out, "w") as f, ThreadPoolExecutor(args.workers) as pool:
        def safe(kv):
            try:
                return item(kv[0], kv[1], args, factors)
            except Exception as e:  # noqa: BLE001 - one paper's failure must not stop the run
                return {"article": kv[0], "ids": sorted(kv[1]), "finish": f"error: {e}", "answer": None}
        for r in pool.map(safe, by.items()):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["article"], len(r["ids"]), r["finish"], flush=True)


def sides(item, labels):
    """An analysis's sides as condition lists (PRD D11): one condition per cell label, carrying that label's atoms;
    held cells' atoms join every condition; unresolved labels stay as `label:` atoms."""
    conds = {x.get("label"): (x.get("conditions") if x.get("conditions") else [x.get("atoms") or [f"label:{x.get('label')}"]]) for x in labels}
    held = sorted({a for c in item["cells"] if c["direction"] not in ("positive", "negative") for cond in conds.get(c["level"], []) for a in cond})
    out = {}
    for d in ("positive", "negative"):
        out[d] = [sorted(set(cond) | set(held)) for c in item["cells"] if c["direction"] == d
                  for cond in conds.get(c["level"], [[f"label:{c['level']}"]])]
    out["held"] = held
    return out


def show(args):
    for r in map(json.loads, open(args.out)):
        print("=" * 70); print(r["article"], r["ids"], r["finish"])
        for x in ((r.get("answer") or {}).get("labels") or []):
            print(f"  {x.get('label')!r}: {x.get('atoms')} ev={x.get('evidence')} cond={x.get('record_condition')} unresolved={x.get('unresolved')}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["run", "show"]); ap.add_argument("paths", nargs="+")
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=10); ap.add_argument("--max-tokens", type=int, default=12000)
    ap.add_argument("--temperature", type=float, default=1.0); ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.mode == "run":
        args.ids, args.out = args.paths; run(args)
    else:
        args.out = args.paths[0]; show(args)


if __name__ == "__main__":
    main()
