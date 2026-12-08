"""S8a: link each atlas analysis to constructs from its own paper (PRD D8).

    python -I own_constructs.py build OUT.jsonl [--tasks t1,t2] [--papers N] [--articles a,b] [--seed S]
    python -I own_constructs.py run PACKETS.jsonl OUT.jsonl [--workers 4] [--max-calls 10]
    python -I own_constructs.py summary OUT.jsonl

build: one packet per paper with its atlas analyses (Neurostore id, record analysis, name, definition, cells,
contrast type if any). Analyses that compare groups get no constructs and are not sent (D5).
run: Qwen reads candidate sentences chosen by code (the paper's own condition codes next to claim verbs, sentences
naming the analysis, the abstract's opening and the discussion's opening), may grep and read the paper, and names
for each analysis the constructs its paper says that comparison measures, with polarity and the sentence ids, or
none with a reason. Papers with many analyses are sent in chunks.
"""
import argparse, collections, json, random, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402
import atlas_vocab as AV  # noqa: E402

V = lambda x: x.get("value") if isinstance(x, dict) else x
CLAIM = re.compile(r"reflect|\bindex|measur|thought to|isolat|\btap|assess|sensitive to|interpret|attribut|"
                   r"associated with|engag|recruit|involv|underl|suggest|indicat", re.I)
CHUNK = 10

SYSTEM = """You link neuroimaging analyses to the cognitive constructs that their own paper says they measure.
Each analysis is an ordered comparison: the positive side minus the negative side (or one condition against an
implicit baseline). Its construct is what the positive side engages beyond the negative side, as this paper
states it. You get the analyses of one paper with candidate sentences found by code; read the paper with
grep_paper and read_paper when the candidates do not settle an analysis (search the paper's own condition codes
and the words of its design, e.g. "load", "demand", "conflict"). Find constructs with construct_lookup.

Rules:
- Evidence is one or more sentences of this paper that, alone or read together (one may define the condition
  codes, another interpret the coded comparison), say what this comparison (or its conditions as contrasted here)
  reflects, measures, isolates or engages: `design` (the comparison was built to measure it, e.g. "the motor
  control component was measured as the difference between switch and repeat blocks") or `result` (the authors
  interpret this comparison's result as reflecting it). A sentence about the task as a whole, the literature in
  general, or another comparison is not evidence. The analysis's own name can be evidence when it names the
  construct (e.g. "reactive control").
- A construct is a mental process or representation. A brain region or network ("default mode network") is never
  one; nor is a property both sides share (the same stimuli or partner on both sides is a facet of the design).
- `more_on` names the side that has more of the construct: `positive` or `negative`. Decide it from the
  conditions, not from whether the paper says activity rose or fell: in low load > high load, rest > task or
  congruent > incongruent, the construct the paper names (load, task engagement, interference) is `negative`.
- Prefer the most specific construct the sentence supports; at most 3 per analysis. Use a `ca:` or `c:` id from
  construct_lookup, or "new: <name>" when nothing fits.
- If the paper never says what an analysis measures, give it no constructs and say so in `none_reason`. Do not
  carry a construct from another analysis of the paper unless the sentence covers that analysis too.
At most {max_calls} tool calls. Submit one entry per analysis id given:
{{"analyses": [{{"id": "...", "constructs": [{{"construct": "ca:...", "more_on": "positive|negative",
   "evidence": ["sid", ...], "evidence_kind": "design|result"}}], "none_reason": null}}]}}"""


def atlas_rows():
    """Atlas analyses with their paper's article id, record analysis and contrast type (if typed)."""
    arts = AV.art_map()
    typ, label = {}, {}
    for f in Path("runs/atlas-vocab").glob("assigned-*.jsonl"):
        task = f.stem[len("assigned-"):]
        v = json.loads((f.parent / f"vocab-{task}.json").read_text())["vocabulary"]
        label.update({(task, t["id"]): t["label"] for t in v.get("types") or []})
        for x in map(json.loads, open(f)):
            if x.get("type"):
                typ[x["neurostore_analysis"]] = (task, x["type"])
    out, seen = collections.defaultdict(list), set()
    for x in AV.identities():
        art = arts.get(x["paper"])
        if art and x["neurostore_analysis"] not in seen:
            seen.add(x["neurostore_analysis"])
            t = typ.get(x["neurostore_analysis"])
            out[art].append({"ns": x["neurostore_analysis"], "analysis": x["record_analysis"], "tasks": x.get("tasks") or [],
                             "type": f"{t[0]}:{t[1]}" if t else None, "type_label": label.get(t) if t else None})
    return out


def build(args):
    rows = atlas_rows()
    if args.articles:
        arts = args.articles.split(",")
    else:
        tasks = set(args.tasks.split(",")) if args.tasks else None
        pool = sorted(a for a, xs in rows.items() if not tasks or any(set(x["tasks"]) & tasks for x in xs))
        arts = random.Random(args.seed).sample(pool, min(args.papers, len(pool)))
    with open(args.out, "w") as f:
        for art in arts:
            rec = P.record_of(art) or {}
            ra = {a["local_id"]: a for a in rec.get("analyses") or []}
            items, skipped = [], []
            for x in rows.get(art, []):
                a = ra.get(x["analysis"])
                if not a:
                    skipped.append({"ns": x["ns"], "reason": "record analysis not found"}); continue
                why = P.between_reason(art, x["analysis"])
                if why and "not yet judged" not in why:
                    skipped.append({"ns": x["ns"], "reason": why}); continue
                items.append({**x, "name": V(a.get("name")), "definition": V(a.get("definition")),
                              "cells": [{"term": c.get("term"), "level": V(c.get("level")), "direction": V(c.get("direction"))}
                                        for c in (a.get("effect") or {}).get("cells") or []]})
            f.write(json.dumps({"article": art, "analyses": items, "skipped": skipped}, ensure_ascii=False) + "\n")
    print(f"wrote {len(arts)} papers to {args.out}")


STOP = frozenset("the and for with vs versus minus than condition conditions trials trial task block blocks contrast "
                 "effect main all both during each across greater compared group positive negative baseline".split())


def abbreviations(sents):
    """The paper's own "long form (ABBR)" definitions: {abbr lower: long form lower}."""
    out = {}
    for _, _, t in sents:
        for m in re.finditer(r"((?:[A-Za-z][\w\-]*\s+){1,4}?[A-Za-z][\w\-]*)\s*\(([A-Z][A-Za-z0-9]{1,7})s?\)", t):
            long, ab = m.group(1).lower(), m.group(2).lower()
            out.setdefault(ab, " ".join(long.split()[-len(ab):]) if len(long.split()) > len(ab) else long)
    return out


def candidates(paper, items):
    """Sentence ids worth reading. Per analysis: sentences ranked by how many of its keys they contain (words of its
    condition levels, name and definition, and the paper's long forms of any abbreviation among them), kept when
    they also carry a claim verb or name the analysis. Per paper: the abstract's and the discussion's openings."""
    sents = paper.sents
    low = [t.lower() for _, _, t in sents]
    ab = abbreviations(sents)
    df = collections.Counter(w for t in low for w in set(re.findall(r"[a-z][a-z0-9\-]+", t)))
    per = {}
    for it in items:
        text = " ".join([str(c["level"]) for c in it["cells"] if c.get("level")] + [it.get("name") or "", it.get("definition") or ""])
        words = {w.lower() for w in re.findall(r"[A-Za-z][A-Za-z0-9\-]+", text)}
        keys = {w for w in words if w not in STOP and len(w) >= 2}
        keys |= {ab[w] for w in list(keys) if w in ab}
        keys = {k for k in keys if any(k in t for t in low)}
        # rarer keys count more; a key in most sentences says nothing
        weight = {k: 1.0 / (1 + df.get(k.split()[0], 0)) ** 0.5 for k in keys if df.get(k.split()[0], 0) <= len(sents) * 0.2}
        name = (it.get("name") or "").lower()[:40]
        scored = []
        for (sid, sec, t), tl in zip(sents, low):
            if t.count("\t") >= 3:
                continue
            hit = [k for k in weight if re.search(rf"(?<![a-z0-9]){re.escape(k)}", tl)]
            named = len(name) > 12 and name in tl
            if (len(hit) >= 2 and CLAIM.search(t)) or named:
                scored.append((-(sum(weight[k] for k in hit) + (1 if named else 0)), sid))
        per[it["ns"]] = sorted(s for _, s in sorted(scored)[:10])
    secs = collections.OrderedDict()
    for sid, sec, _ in sents:
        secs.setdefault((sec or "").lower(), []).append(sid)
    abstract = next((v for k, v in secs.items() if "abstract" in k), [s for s, _, _ in sents[:8]])[:6]
    disc = next((v for k, v in secs.items() if "discussion" in k), [])[:5]
    return per, abstract + disc


def item(p, chunk, args):
    paper = A.Paper(P.dbs()["records"], p["article"])
    per, common = candidates(paper, chunk)
    text = {s: t for s, _, t in paper.sents}
    show = lambda ids: [f"[{s}] {text[s][:420]}" for s in ids if s in text]
    user = json.dumps({"paper_context": show(common),
                       "analyses": [{"id": it["ns"], "name": it["name"], "definition": it["definition"],
                                     "positive": [c["level"] for c in it["cells"] if c["direction"] == "positive"],
                                     "negative": [c["level"] for c in it["cells"] if c["direction"] == "negative"],
                                     "held": [c["level"] for c in it["cells"] if c["direction"] not in ("positive", "negative")],
                                     "contrast_type": it.get("type_label"), "candidate_sentences": show(per[it["ns"]])}
                                    for it in chunk]}, ensure_ascii=False)[:30000]
    tools = [A.TOOLS[0], A.TOOLS[1],
             P.tool("construct_lookup", "Cognitive Atlas concepts (ca:) and atlas nodes (c:) whose name or "
                    "definition matches the words.", {"query": {"type": "string"}}, ["query"]),
             P.tool("submit", "Submit the links.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 10)),
                "read_paper": lambda a: paper.read(a["sid"], a.get("before", 2), a.get("after", 8)),
                "construct_lookup": lambda a: P.construct_lookup(a["query"])}
    want = {it["ns"] for it in chunk}
    n = len(paper.sents)

    def check(ans):
        xs = (ans or {}).get("analyses") if isinstance(ans, dict) else None
        if not isinstance(xs, list):
            return ['submit {"analyses": [...]} with one entry per analysis id']
        got = [x.get("id") for x in xs if isinstance(x, dict)]
        errs = []
        if set(got) != want or len(got) != len(want):
            errs.append(f"answer each analysis id exactly once: missing {sorted(want - set(got))}, extra {sorted(set(got) - want)}")
        for x in xs:
            cs = x.get("constructs") or []
            if not cs and not x.get("none_reason"):
                errs.append(f"{x.get('id')}: give constructs or a none_reason")
            for c in cs:
                if c.get("more_on") not in ("positive", "negative"):
                    errs.append(f"{x.get('id')}: more_on must be positive or negative")
                if c.get("evidence_kind") not in ("design", "result"):
                    errs.append(f"{x.get('id')}: evidence_kind must be design or result")
                ev = c.get("evidence") or []
                bad = [e for e in ev if not str(e).isdigit() or int(e) >= n]
                if not ev or bad:
                    errs.append(f"{x.get('id')}: evidence must be sentence ids of this paper (0..{n - 1}); bad {bad}")
                if not str(c.get("construct") or "").startswith(("ca:", "c:", "new:")):
                    errs.append(f"{x.get('id')}: construct must be a ca: or c: id, or new: <name>")
            if len(cs) > 3:
                errs.append(f"{x.get('id')}: at most 3 constructs")
        return errs
    ans, finish, trace = P.run(SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args, args.max_calls, fixes=3)
    for x in ((ans or {}).get("analyses") or []) if isinstance(ans, dict) else []:
        for c in x.get("constructs") or []:
            c["polarity"] = "engages" if c.get("more_on") == "positive" else "decreases_with"
    return {"article": p["article"], "ids": sorted(want), "finish": finish, "answer": ans}


def run(args):
    packets = [json.loads(l) for l in open(args.packets)]
    done = set()
    if Path(args.out).exists():
        for r in map(json.loads, open(args.out)):
            done.update(r["ids"])
    jobs = []
    for p in packets:
        todo = [it for it in p["analyses"] if it["ns"] not in done]
        jobs += [(p, todo[i:i + CHUNK]) for i in range(0, len(todo), CHUNK)]
    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda j: _safe(j, args), jobs):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["article"], len(r["ids"]), r["finish"], flush=True)


def _safe(job, args):
    try:
        return item(job[0], job[1], args)
    except Exception as e:  # noqa: BLE001 - one paper's failure must not stop the run
        return {"article": job[0]["article"], "ids": [it["ns"] for it in job[1]], "finish": f"error: {e}", "answer": None}


def sides(it):
    """(positive levels, negative levels, held levels) of one analysis, as frozensets of lowercased levels."""
    get = lambda d: frozenset(str(c["level"]).strip().lower() for c in it["cells"] if (c["direction"] or "held") == d
                              or (d == "held" and c["direction"] not in ("positive", "negative")))
    return get("positive"), get("negative"), get("held")


def links(args):
    """Per-analysis links: Qwen's own, then mirrored from the paper's reverse comparison (sides swapped, the same
    held levels) for an analysis left without one, with the polarity flipped."""
    own = {}
    for r in map(json.loads, open(args.out)):
        for x in ((r.get("answer") or {}).get("analyses") or []):
            own[x["id"]] = x
    flip = {"engages": "decreases_with", "decreases_with": "engages"}
    n = mirrored = 0
    with open(args.links, "w") as f:
        for p in map(json.loads, open(args.packets)):
            S = {it["ns"]: sides(it) for it in p["analyses"]}
            for it in p["analyses"]:
                x = own.get(it["ns"]) or {}
                cs = [{**c, "tier": "own"} for c in x.get("constructs") or []]
                if not cs:
                    pos, neg, held = S[it["ns"]]
                    for other, (opos, oneg, oheld) in S.items():
                        ocs = (own.get(other) or {}).get("constructs") or []
                        if other != it["ns"] and pos and neg and (opos, oneg, oheld) == (neg, pos, held) and ocs:
                            cs = [{**c, "polarity": flip[c["polarity"]], "tier": "mirrored", "from": other} for c in ocs]
                            mirrored += 1
                            break
                n += 1
                f.write(json.dumps({"ns": it["ns"], "article": p["article"], "type": it.get("type"), "constructs": cs,
                                    "none_reason": None if cs else x.get("none_reason")}, ensure_ascii=False) + "\n")
    print(f"{n} analyses, {mirrored} mirrored from their reverse")


def summary(args):
    rows = [json.loads(l) for l in open(args.out)]
    fin = collections.Counter(r["finish"].split(":")[0] for r in rows)
    n = linked = 0; kinds = collections.Counter(); pol = collections.Counter(); cons = collections.Counter()
    for r in rows:
        for x in ((r.get("answer") or {}).get("analyses") or []):
            n += 1; cs = x.get("constructs") or []
            linked += bool(cs)
            for c in cs:
                kinds[c.get("evidence_kind")] += 1; pol[c.get("polarity")] += 1; cons[c.get("construct")] += 1
    print(f"{len(rows)} calls {dict(fin)}; {n} analyses answered, {linked} with constructs; evidence {dict(kinds)}; "
          f"polarity {dict(pol)}")
    print("top constructs:", cons.most_common(15))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "run", "links", "summary"])
    ap.add_argument("paths", nargs="+")
    ap.add_argument("--tasks"); ap.add_argument("--papers", type=int, default=30); ap.add_argument("--articles")
    ap.add_argument("--seed", type=int, default=20261207)
    ap.add_argument("--url", default="http://localhost:8460/v1"); ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=10); ap.add_argument("--max-tokens", type=int, default=12000)
    ap.add_argument("--temperature", type=float, default=1.0); ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.mode == "build":
        args.out = args.paths[0]; build(args)
    elif args.mode == "run":
        args.packets, args.out = args.paths; run(args)
    elif args.mode == "links":
        args.packets, args.out, args.links = args.paths; links(args)
    else:
        args.out = args.paths[0]; summary(args)


if __name__ == "__main__":
    main()
