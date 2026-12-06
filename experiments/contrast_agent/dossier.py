"""Qwen3.8 reads the primary literature on each task's contrasts and writes it down: notes, a vocabulary, links.

    python -I dossier.py read       OUT_DIR TASK ...  --model M --url U   # one cited note per comparison
    python -I dossier.py synthesize OUT_DIR TASK ...  --model M --url U   # the task's vocabulary and dossier
    python -I dossier.py connect    OUT_DIR           --model M --url U   # links between tasks' contrast types
    python -I dossier.py render     OUT_DIR                               # markdown of everything written

read: for each of a task's 20 most common comparison signatures (by papers) and 5 drawn from its tail, the agent
reads the papers that report it and submits a note: what the conditions are, the names papers give them,
whether it is another signature under a new name, whether papers report its inverse, what they claim it
measures, and label errors it saw. Every claim cites `article:sid` sentences that submit checks exist.
synthesize: from a task's notes (not the papers), the standard contrast types (members, inverse, aliases,
definition with citations) and a dossier in the agent's words.
connect: candidate pairs of types from different tasks that share a manipulated axis and value pattern, or sit
in one task family, each checked against the literature: same comparison, analogous, or unrelated.
"""
import argparse
import collections
import json
import random
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import agent as A  # noqa: E402
import pool_agent as P  # noqa: E402
from contrast_vocab import per_task, pooling_signature, render, signature  # noqa: E402

READ_SYSTEM = """You are reading the primary literature on one comparison that neuroimaging papers run in one
task, and writing down what you find. The comparison's label was assembled by an earlier model and may be
wrong or a rename of another label. Read what the papers themselves say: grep_member_papers over the papers
that report it (search the condition names, then the contrast, then claim words such as reflect, index,
isolate, measure), read_paper around useful hits, search_task_papers for how other papers on the task describe
it. Use at most {max_calls} tool calls, then submit one note:
{{"comparison": "the comparison in plain words, target > baseline",
  "conditions": "what each side is, as the papers describe it",
  "names_used": ["names papers give the sides or the contrast"],
  "same_as": ["other signature ids from the list that make the same comparison"],
  "differs_from": [{{"signature": "id", "why": "how it differs (phase, dimension, baseline...)"}}],
  "inverse_reported": "yes/no/unclear, and how papers use it",
  "claims": [{{"claim": "what papers say it measures or isolates", "refs": ["article:sid"]}}],
  "label_problems": "errors in the earlier labels you saw, or null",
  "refs": ["article:sid sentences that describe the conditions"]}}
Check three things the earlier labels often get wrong, and write them in label_problems:
- the papers run a different task than the label says (an emotional Stroop filed under colour-word Stroop):
  name the task they run;
- one label hides two comparisons (win vs miss on reward trials, and win vs neutral-trial feedback, both read
  as `outcome: gain > no_outcome`): describe both;
- an atom differs between the sides only because of the control condition (the neutral condition uses shapes,
  so `stimulus: words > shapes` rides along with `congruency: incongruent > neutral`): that is the same
  comparison as the label without it, so list that signature in same_as.
Every ref must be a sentence id the tools returned. Write in your own words; quote nothing longer than 15 words."""

SYN_SYSTEM = """You are writing a task's standard contrast vocabulary from reading notes (one note per comparison
label, written from the primary literature). Rules: a type is an ordered comparison (A > B and B > A are
different types, each naming the other as `inverse`); merge labels into one type only when the notes say they
make the same comparison (an atom that rides along with the control condition does not make a new one);
different trial phases, dimensions and baselines are different types; a member keeps its direction: never put
`a: low > high` in a type whose canonical is `a: high > low`; comparisons the notes say belong to another task
are not types of this one (list them under `rejected`, naming the task); name the axes that do not change
what a comparison means in this task and can be ignored when pooling (`ignored_axes`): the material or the
response, such as the stimulus class of a neutral Stroop condition, but never an axis that defines a
comparison or another task's (valence in an emotional Stroop); a "group difference in [X]" signature is an
interaction (X differs between groups): it is its own type, never a member of X's type, and its inverse is the
reversed group comparison; name each
type's canonical form `axis: a > b` with vocabulary axes where one fits (axis_values); a group type's canonical is
`group difference in [axis: a > b]`, copied from its members, with no group names inside; a contrast whose sides
differ on two axes at once keeps both (false alarm > hit: `accuracy: error > correct; response_demand: nogo > go`),
and a value both sides share is a qualifier (`phase: outcome`). Members are signature ids.
Then write the dossier: 150-400 words in your own words on how the field uses this task's contrasts, which are
standard, which are confused with each other, and what papers say they measure, citing refs from the notes.
Submit:
{{"types": [{{"id": "snake_case", "canonical": "axis: a > b", "definition": "...", "inverse": "id or null",
   "members": ["S1"], "refs": ["<article id>:<sentence id>"], "claims": ["..."]}}],
  "axis_aliases": {{"old": "new"}}, "ignored_axes": {{"axis": "why"}},
  "rejected": [{{"candidate": "...", "why": "..."}}], "dossier": "..."}}"""

CONNECT_SYSTEM = """Two contrast types from different neuroimaging tasks may make the same comparison, an
analogous one, or an unrelated one that shares words. Decide from the literature: search_literature and
search_task_papers for papers that run both tasks or relate their contrasts, and read the types' definitions
and claims. Relations:
- `same`: the same conditions compared, the same process isolated (incongruent > congruent in two conflict tasks).
- `analogous`: different conditions, but both are a high-demand > low-demand comparison of one named process
  (nogo > go and stop > go: response inhibition). Name that process in shared_process.
- `baseline_only`: both compare a task condition with a baseline (rest, fixation, implicit); they share only
  general task activation, not a specific process.
- `unrelated`: they share words or valence but not a process.
evidence is `direct` only when a paper says that these two contrasts (or these two tasks' versions of them)
measure the same or a related process; quote that sentence verbatim in direct_quote. A paper that merely runs
both tasks, or lists them side by side, is not direct evidence, and a paper that separates them (different
functions, different factors, dissociable networks) is evidence against the link: say so and weigh it. Otherwise
evidence is `inferred` (from the definitions and each task's own papers) and direct_quote is null. At most
{max_calls} tool calls. Submit:
{{"relation": "same|analogous|baseline_only|unrelated", "shared_process": "... or null",
"evidence": "direct|inferred", "direct_quote": "... or null", "against": "... or null", "why": "...",
"refs": ["<article id>:<sentence id>"]}}"""


def submit_tool():
    return P.tool("submit", "Submit your answer as one JSON object (see the system prompt).",
                  {"answer": {"type": "object"}}, ["answer"])


def ref_id(r):
    """`article:abc123:26` (the prompt's placeholder copied literally) is `abc123:26`."""
    return re.sub(r"^article:(?=\w+:\d+$)", "", str(r).strip())


def check_refs(refs, where):
    return [f"{where}: {r!r} is not a sentence id from the tools" for r in refs or [] if P.sentence(ref_id(r)) is None]


def choose(task, rng):
    """The task's comparison signatures to read: 20 most common by papers, 5 from the tail (3+ papers)."""
    db = P.dbs()["contrasts"]
    rows = db.execute("select canonical, article_id, name, definition from contrasts where task=? and canonical is not null",
                      (task,)).fetchall()
    by = collections.defaultdict(list)
    for canon, art, name, d in rows:
        s, group = pooling_signature(canon)      # a group x condition interaction is its own unit
        if s[0] != "kind" and not (s[0] == "group_x" and s[1][0] == "kind"):
            by[render(s)].append((art, f"{name} [groups: {group}]" if group else name, d))
    ranked = sorted(by, key=lambda s: -len({a for a, _, _ in by[s]}))
    head = ranked[:20]
    tail = [s for s in ranked[20:] if len({a for a, _, _ in by[s]}) >= 3]
    picked = head + rng.sample(tail, min(5, len(tail)))
    ids = {f"S{i}": s for i, s in enumerate(picked, 1)}
    return ids, by


def read_item(task, sid, ids, by, args):
    sig = ids[sid]
    members = by[sig]
    arts = list(dict.fromkeys(a for a, _, _ in members))
    others = "\n".join(f"{k}: {v}" for k, v in ids.items() if k != sid)
    examples = "\n".join(f"- [{a}] {n}: {(d or '')[:150]}" for a, n, d in members[:8])
    user = (f"Task: {task} -- {A.INVENTORY.get(task, {}).get('name')}\nThe comparison {sid}: {sig}\n"
            f"{len(members)} analyses in {len(arts)} papers, e.g.:\n{examples}\n"
            f"Member papers: {', '.join(arts[:40])}\n\nThe task's other signatures:\n{others}")
    tools = [P.tool("grep_member_papers", "Regex search over the sentences of the papers that report this comparison; "
                    "returns [article:sid] sentence.", {"pattern": {"type": "string"}}, ["pattern"]),
             P.tool("read_paper", "Sentences around a sentence id 'article:sid'.",
                    {"ref": {"type": "string"}, "before": {"type": "integer"}, "after": {"type": "integer"}}, ["ref"]),
             A.TOOLS[[t["name"] for t in A.TOOLS].index("search_task_papers")],
             A.TOOLS[[t["name"] for t in A.TOOLS].index("axis_values")], submit_tool()]
    handlers = {"grep_member_papers": lambda a: P.grep_papers(arts, a["pattern"]),
                "read_paper": lambda a: P.read_any(a["ref"], a.get("before", 1), a.get("after", 4)),
                "search_task_papers": lambda a: A.search_task_papers(P.dbs(), "", a.get("task", task), a["query"], a.get("k", 8)),
                "axis_values": lambda a: A.axis_values(a["query"])}

    def check(ans):
        if not isinstance(ans, dict) or not ans.get("comparison"):
            return ["submit the note object"]
        p = check_refs(ans.get("refs"), "refs")
        for c in ans.get("claims") or []:
            p += check_refs(c.get("refs"), "claim")
        p += [f"same_as {x!r} is not a signature id" for x in ans.get("same_as") or [] if x not in ids]
        return p
    ans, finish, trace = P.run(READ_SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args,
                               args.max_calls)
    return {"task": task, "sid": sid, "signature": sig, "n_analyses": len(members), "n_papers": len(arts),
            "finish": finish, "note": ans, "trace": trace}


def reversed_of(canonical, sig):
    """True when a one-axis signature runs the opposite way to the type's canonical form (`a: x > y` vs `a: y > x`)."""
    m1 = re.match(r"^\s*(\w+)\s*:\s*(.+?)\s*>\s*(.+?)\s*$", canonical or "")
    m2 = re.match(r"^\s*(\w+)\s*:\s*(.+?)\s*>\s*(.+?)\s*$", sig or "")
    return bool(m1 and m2 and m1.group(1) == m2.group(1) and ";" not in sig
                and (m1.group(2), m1.group(3)) == (m2.group(3), m2.group(2)))


BASELINE = re.compile(r"implicit|baseline|rest|fixation|low.?level|control|passive", re.I)
GROUP = re.compile(r"^\s*group difference in \[(.+)\]\s*$", re.I)


def split_canonical(c):
    """(is_group, axis, a, b) of the first comparison in `axis: a > b[; axis2: c > d]` or
    `group difference in [...]`; qualifiers joined by `;` (`phase: outcome`) are allowed. None if no comparison
    or a part that is neither."""
    g = GROUP.match(c or "")
    parts = [q.strip() for q in (g.group(1) if g else (c or "")).split(";")]
    rx = r"^([\w ]+?)\s*:\s*(.+?)\s*>\s*(.+?)$"
    if not parts or not all(re.match(rx, q) or re.match(r"^[\w ]+:\s*[^>]+$", q) for q in parts):
        return None
    ms = [re.match(rx, q) for q in parts if ">" in q]
    return (bool(g), ms[0].group(1), ms[0].group(2), ms[0].group(3)) if ms else None


def normalize_canonical(c):
    """Known spellings of a group interaction, rewritten to `group difference in [X]`."""
    marked = bool(re.search(r"\(group interaction\)", c or "", re.I))
    c = re.sub(r"\s*\(group interaction\)", "", (c or "").strip(), flags=re.I)
    m0 = GROUP.match(c)
    inner, g = (m0.group(1).strip() if m0 else c), bool(m0) or marked
    m = re.match(r"^group\s*x\s*\(?(.+?)\)?$", inner, re.I)
    if m:
        inner, g = m.group(1).strip(), True
    return f"group difference in [{inner}]" if g else c


def real_comparisons(c):
    """The `axis: a > b` parts of a canonical with two different, non-empty sides (`success > -` is a qualifier,
    `loss > loss` holds a value)."""
    g = GROUP.match(c or "")
    out = []
    for q in (g.group(1) if g else (c or "")).split(";"):
        m = re.match(r"^\s*([\w ]+?)\s*:\s*(.+?)\s*>\s*(.+?)\s*$", q)
        if m and m.group(2) != m.group(3) and "-" not in (m.group(2), m.group(3)):
            out.append(m.groups())
    return out


def against_baseline(c):
    """True when the comparison's lower side is a baseline (rest, fixation, implicit...), in either spelling."""
    g = GROUP.match(c or "")
    c = g.group(1) if g else (c or "")
    low = c.rsplit(">", 1)[-1] if ">" in c else ""
    return bool(BASELINE.search(low)) and ":" not in low


def is_group_type(t):
    """A between-group interaction type, by its canonical form or its id."""
    x = split_canonical(t.get("canonical"))
    return bool(x and x[0]) or bool(re.match(r"^group", t.get("id") or "", re.I))


def canonical_problems(t, ids):
    """A type's canonical must be `axis: a > b` (a group interaction wrapped as `group difference in [...]`),
    compare two different values, and keep a baseline its members compare against."""
    tid, c = t.get("id"), t.get("canonical")
    x = split_canonical(c)
    if not x:
        return [f"{tid}: canonical {c!r} is not one comparison `axis: a > b` (qualifiers `; axis: value` allowed), "
                f"or `group difference in [axis: a > b]`"]
    grp, axis, a, b = x
    if re.search(r"\bgroup\b", axis, re.I) and not grp:
        inner = re.sub(r"^\s*group\s*x\s*", "", c, flags=re.I)
        return [f"{tid}: {c!r} is a group interaction; write it `group difference in [{inner}]`"]
    p = [f"{tid}: canonical {c!r} compares {a!r} with itself"] if a.strip().lower() == b.strip().lower() else []
    if grp and re.search(r"\bgroup\b|\bx group\b|\bon \w+:", GROUP.match(c).group(1), re.I):
        p.append(f"{tid}: inside `group difference in [...]` write only the within-subject comparison "
                 f"(`group difference in [axis: a > b]`); the groups are not named there")
    sigs = [ids[m] for m in t.get("members") or [] if m in ids]
    if sigs and all(GROUP.match(s_) for s_ in sigs) and not grp:
        inner = re.sub(r"^\s*group\s*x\s*", "", c, flags=re.I)
        p.append(f"{tid}: its members are group interactions; write the canonical as `group difference in [{inner}]`")
    if grp and sigs and not any(GROUP.match(s_) for s_ in sigs):
        p.append(f"{tid}: canonical is a group interaction but no member is")
    for m, s_ in zip([m for m in t.get("members") or [] if m in ids], sigs):
        if len(real_comparisons(s_)) > max(1, len(real_comparisons(c))):
            p.append(f"{tid}: member {m} ({s_!r}) compares on more axes than {c!r}; give it its own type or reject it")
        if against_baseline(s_) and not against_baseline(c) and len(sigs) > 1:
            p.append(f"{tid}: member {m} ({s_!r}) compares against a baseline but {c!r} does not; "
                     "it belongs in a type against that baseline")
    mb = [split_canonical(s_) for s_ in sigs]
    if mb and all(y and BASELINE.search(y[3]) for y in mb) and not BASELINE.search(b):
        p.append(f"{tid}: its members compare against a baseline ({mb[0][3]!r}) but the canonical {c!r} does not")
    return p


def vocab_problems(ans, ids):
    """Every check a task vocabulary must pass (canonicals rewritten to the one group form in place)."""
    if not isinstance(ans, dict) or not ans.get("types"):
        return ["submit {types, axis_aliases, rejected, dossier}"]
    p, seen, tids = [], {}, {t.get("id") for t in ans["types"]}
    for t in ans["types"]:
        t["canonical"] = normalize_canonical(t.get("canonical"))
        if not t.get("members"):
            p.append(f"{t.get('id')}: has no members; a type is only what papers report (an unreported inverse "
                     "is `inverse: null`, not an empty type)")
        for m in t.get("members") or []:
            if m not in ids:
                p.append(f"{t.get('id')}: {m} is not a signature id")
            elif m in seen:
                p.append(f"{m} is in both {seen[m]} and {t.get('id')}")
            seen[m] = t.get("id")
        if t.get("inverse") and t["inverse"] not in tids:
            p.append(f"{t.get('id')}: inverse {t['inverse']} is not a type id")
        p += check_refs(t.get("refs"), t.get("id"))
        p += [f"{t.get('id')}: member {m} ({ids[m]}) points the other way from {t.get('canonical')!r}"
              for m in t.get("members") or [] if m in ids and reversed_of(t.get("canonical"), ids[m])]
        p += canonical_problems(t, ids)
    by_id = {t.get("id"): t for t in ans["types"]}
    p += [f"{t['id']}: inverse {t['inverse']} does not name {t['id']} as its inverse"
          for t in ans["types"] if t.get("inverse") in by_id and by_id[t["inverse"]].get("inverse") != t["id"]]
    return p


def synth_item(task, out, args):
    notes = [json.loads(l) for l in open(out / f"notes-{task}.jsonl")]
    ids = json.loads((out / f"ids-{task}.json").read_text())
    body = "\n\n".join(f"{n['sid']} | {n['signature']} | {n['n_papers']} papers\n"
                       + json.dumps(n["note"], ensure_ascii=False)[:2500] for n in notes if isinstance(n.get("note"), dict))
    user = f"Task: {task} -- {A.INVENTORY.get(task, {}).get('name')}\n\nReading notes:\n{body}"
    tools = [A.TOOLS[[t["name"] for t in A.TOOLS].index("axis_values")], submit_tool()]
    handlers = {"axis_values": lambda a: A.axis_values(a["query"])}

    check = lambda ans: (vocab_problems(ans, ids) if isinstance(ans, dict) and ans.get("dossier")
                         else ["submit {types, axis_aliases, rejected, dossier}"])
    ans, finish, trace = P.run(SYN_SYSTEM, user, tools, handlers, check, args, 4)
    return {"task": task, "finish": finish, "vocabulary": ans, "trace": trace}


REPAIR_SYSTEM = """A task's contrast vocabulary failed some checks. Fix only what the problems name, under the
same rules it was written with:

{rules}

You get the problems, the types they name (with their inverses), every type's id and canonical, and the reading
notes for the signatures involved. Submit {{"replace": [whole type objects: a fixed type keeps its id, a new type
gets a new id], "remove": ["ids of types to drop"], "rejected": [{{"candidate": "...", "why": "..."}}]}}. Every
signature of a removed type must go to another type or to `rejected`."""


def type_ids_in(problems, ids_known):
    return {q.split(":", 1)[0].strip() for q in problems} & ids_known


def apply_repair(voc, ans):
    """The vocabulary with the repair's types replaced, added and removed."""
    rep = {t.get("id"): t for t in ans.get("replace") or [] if isinstance(t, dict)}
    drop = set(ans.get("remove") or []) - set(rep)
    types = [rep.pop(t["id"], t) for t in voc["types"] if t["id"] not in drop] + list(rep.values())
    return {**voc, "types": types, "rejected": (voc.get("rejected") or []) + (ans.get("rejected") or [])}


def repair_item(task, out, args):
    v = json.loads((out / f"vocab-{task}.json").read_text())
    voc, ids = v.get("vocabulary"), json.loads((out / f"ids-{task}.json").read_text())
    probs = vocab_problems(voc, ids) if voc else ["no vocabulary"]
    if not voc or not probs:
        return {**v, "repair": {"finish": "clean" if voc else "no-vocabulary", "problems": probs}}
    by = {t["id"]: t for t in voc["types"]}
    bad = type_ids_in(probs, set(by))
    bad |= {by[b].get("inverse") for b in bad if by[b].get("inverse") in by}
    sids = {m for b in bad for m in by[b].get("members") or []}
    notes = [json.loads(l) for l in open(out / f"notes-{task}.jsonl")]
    user = (f"Task: {task}\n\nProblems:\n- " + "\n- ".join(probs)
            + "\n\nTypes named:\n" + json.dumps([by[b] for b in sorted(bad)], ensure_ascii=False)
            + "\n\nAll types:\n" + "\n".join(f"- {t['id']}: {t['canonical']}" for t in voc["types"])
            + "\n\nSignatures:\n" + "\n".join(f"- {k}: {x}" for k, x in ids.items())
            + "\n\nNotes:\n" + "\n\n".join(f"{n['sid']} | {n['signature']}\n" + json.dumps(n["note"], ensure_ascii=False)[:1500]
                                             for n in notes if n["sid"] in sids and isinstance(n.get("note"), dict)))
    rules = SYN_SYSTEM.split("Then write the dossier")[0]
    tools = [A.TOOLS[[t["name"] for t in A.TOOLS].index("axis_values")], submit_tool()]
    handlers = {"axis_values": lambda a: A.axis_values(a["query"])}

    def check(ans):
        if not isinstance(ans, dict) or not isinstance(ans.get("replace", []), list):
            return ["submit {replace: [...], remove: [...], rejected: [...]}"]
        merged = apply_repair(voc, ans)
        lost = {m for b in ans.get("remove") or [] if b in by for m in by[b].get("members") or []}
        kept = {m for t in merged["types"] for m in t.get("members") or []}
        p = vocab_problems(merged, ids)
        return p + [f"signature {m} of a removed type is in no type; place it or reject it" for m in lost - kept
                    if not any(m in json.dumps(r) for r in ans.get("rejected") or [])]
    ans, finish, trace = P.run(REPAIR_SYSTEM.format(rules=rules), user, tools, handlers, check, args, 2)
    if isinstance(ans, dict) and finish == "submit":
        v["vocabulary"] = apply_repair(voc, ans)
    return {**v, "repair": {"finish": finish, "problems": probs, "answer": ans, "trace": trace}}


def all_types(out):
    return [{**t, "task": json.loads(f.read_text())["task"]} for f in sorted(out.glob("vocab-*.json"))
            for t in (json.loads(f.read_text()).get("vocabulary") or {}).get("types") or []]


def candidates(out):
    """Pairs of types from different tasks sharing a manipulated axis and value pattern, or one family."""
    types = []
    for f in sorted(out.glob("vocab-*.json")):
        v = json.loads(f.read_text())
        for t in (v.get("vocabulary") or {}).get("types") or []:
            m = re.match(r"^\s*([\w]+)\s*:\s*(.+?)\s*>\s*(.+?)\s*$", t.get("canonical") or "")
            types.append({**t, "task": v["task"], "family": A.INVENTORY.get(v["task"], {}).get("family"),
                          "key": (m.group(1), m.group(2), m.group(3)) if m else None})
    pairs = []
    for a in types:
        for b in types:
            if a["task"] >= b["task"]:
                continue
            same_key = a["key"] and a["key"] == b["key"]
            same_family = a["family"] and a["family"] == b["family"] and a["key"] and b["key"] and a["key"][0] == b["key"][0]
            if same_key or same_family:
                pairs.append((a, b, "same axis and values" if same_key else "same family and axis"))
    return pairs


PROPOSE_SYSTEM = """You are given the standard contrast types of two neuroimaging tasks. List the pairs (one type
from each task) that might make the same comparison or an analogous one, isolating a related process, even when
their axes are named differently (Stroop `congruency: incongruent > congruent` and flanker `congruency:
incongruent > congruent` are the same; go/no-go `nogo > go` and stop-signal `stop > go` are analogous). A
between-group interaction pairs only with another between-group interaction of a matching comparison. Leave out
pairs that only share words. Submit {"pairs": [{"a": "type id from task A", "b": "type id from task B",
"guess": "same|analogous", "why": "one line"}]} (an empty list is fine)."""


def drop_inverse_pairs(pairs):
    """Keep one of each link and its inverse (a>b ~ c>d implies b>a ~ d>c): the inverse link is not checked again."""
    keep, seen = [], set()
    for a, b, why in pairs:
        k = ((a["task"], a["id"]), (b["task"], b["id"]))
        inv = ((a["task"], a.get("inverse")), (b["task"], b.get("inverse")))
        if k in seen:
            continue
        seen.add(k)
        if a.get("inverse") and b.get("inverse"):
            seen.add(inv)
        keep.append((a, b, why))
    return keep


def propose_item(ta, tb, types, args):
    """Qwen names candidate links between two tasks' vocabularies (no tools); the connect step checks each."""
    block = lambda t: "\n".join(f"- {x['id']} | {x['canonical']} | {(x.get('definition') or '')[:200]}"
                                 for x in types if x["task"] == t)
    user = f"Task A: {ta}\n{block(ta)}\n\nTask B: {tb}\n{block(tb)}"
    ida = {x["id"] for x in types if x["task"] == ta}
    idb = {x["id"] for x in types if x["task"] == tb}

    def check(ans):
        if not isinstance(ans, dict) or not isinstance(ans.get("pairs"), list):
            return ["submit {pairs: [...]}"]
        return [f"{q.get('a')} / {q.get('b')}: a must be a task A type id and b a task B type id"
                for q in ans["pairs"] if q.get("a") not in ida or q.get("b") not in idb]
    ans, finish, trace = P.run(PROPOSE_SYSTEM, user, [submit_tool()], {}, check, args, 1)
    return {"a": ta, "b": tb, "finish": finish, "pairs": (ans or {}).get("pairs") or [], "trace": trace}


def connect_item(a, b, why, args):
    user = (f"Candidate ({why}):\nA: {a['task']} | {a['canonical']} | {a.get('definition')} | claims: {a.get('claims')}\n"
            f"B: {b['task']} | {b['canonical']} | {b.get('definition')} | claims: {b.get('claims')}")
    tools = [A.TOOLS[[t["name"] for t in A.TOOLS].index("search_literature")],
             A.TOOLS[[t["name"] for t in A.TOOLS].index("search_task_papers")],
             P.tool("read_paper", "Sentences around a sentence id 'article:sid'.",
                    {"ref": {"type": "string"}, "before": {"type": "integer"}, "after": {"type": "integer"}}, ["ref"]),
             submit_tool()]
    handlers = {"search_literature": lambda x: A.search_literature(P.dbs(), "", x["query"], x.get("k", 8)),
                "search_task_papers": lambda x: A.search_task_papers(P.dbs(), "", x["task"], x["query"], x.get("k", 8)),
                "read_paper": lambda x: P.read_any(x["ref"], x.get("before", 1), x.get("after", 4))}

    def check(ans):
        if not isinstance(ans, dict) or ans.get("relation") not in ("same", "analogous", "baseline_only", "unrelated"):
            return ["relation must be same, analogous, baseline_only or unrelated"]
        if ans.get("evidence") not in ("direct", "inferred"):
            return ["evidence must be direct or inferred"]
        if ans["relation"] in ("same", "analogous") and not ans.get("shared_process"):
            return [f"name the shared process of a `{ans['relation']}` link in shared_process"]
        if ans["evidence"] == "direct":
            q = re.sub(r"\W+", " ", ans.get("direct_quote") or "").strip().lower()
            texts = [re.sub(r"\W+", " ", str(P.sentence(ref_id(r)) or "")).lower() for r in ans.get("refs") or []]
            if len(q) < 20 or not any(q[:100] in t for t in texts):
                return ["`direct` evidence needs direct_quote: a verbatim sentence from one of your refs that relates "
                        "the two contrasts (or use `inferred`)"]
        if ans["relation"] == "same" and is_group_type(a) != is_group_type(b):
            return ["one type is a between-group interaction and the other a within-subject contrast: they cannot be "
                    "`same` (at most `analogous`)"]
        return check_refs(ans.get("refs"), "refs")
    ans, finish, trace = P.run(CONNECT_SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args,
                               args.max_calls)
    return {"a": f"{a['task']}:{a['id']}", "b": f"{b['task']}:{b['id']}", "why": why, "finish": finish,
            "answer": ans, "trace": trace}


def render_md(out):
    """Everything the agent wrote, as one markdown file per task and one for the links."""
    for f in sorted(out.glob("vocab-*.json")):
        v = json.loads(f.read_text())
        task, voc = v["task"], v.get("vocabulary") or {}
        notes = [json.loads(l) for l in open(out / f"notes-{task}.jsonl")] if (out / f"notes-{task}.jsonl").exists() else []
        md = [f"# {task}: {A.INVENTORY.get(task, {}).get('name')}", "", "## Dossier (written by Qwen3.8)", "",
              voc.get("dossier") or "-", "", "## Standard contrast types", ""]
        for t in voc.get("types") or []:
            md.append(f"- **{t.get('canonical')}** (`{t.get('id')}`; inverse `{t.get('inverse')}`): {t.get('definition')} "
                      f"Members {', '.join(t.get('members') or [])}. Refs {', '.join(t.get('refs') or [])}")
        md += ["", "## Reading notes", ""]
        for n in notes:
            x = n.get("note") or {}
            md += [f"### {n['sid']}: {n['signature']} ({n['n_papers']} papers, {n['finish']})", "",
                   f"{x.get('comparison')}. Conditions: {x.get('conditions')}", "",
                   f"Names: {', '.join(x.get('names_used') or [])}. Same as: {', '.join(x.get('same_as') or []) or '-'}. "
                   f"Inverse: {x.get('inverse_reported')}", ""]
            for c in x.get("claims") or []:
                md.append(f"- claim: {c.get('claim')} ({', '.join(c.get('refs') or [])})")
            if x.get("label_problems"):
                md.append(f"- label problems: {x['label_problems']}")
            md.append("")
        (out / f"{task}.md").write_text("\n".join(md))
    if (out / "connections.jsonl").exists():
        rows = [json.loads(l) for l in open(out / "connections.jsonl")]
        md = ["# Links between tasks' contrast types (checked by Qwen3.8)", ""]
        for r in sorted(rows, key=lambda r: (r.get("answer") or {}).get("relation") or "z"):
            a = r.get("answer") or {}
            md.append(f"- **{a.get('relation')}** ({a.get('evidence')}): {r['a']} <-> {r['b']} ({r['why']}). {a.get('shared_process') or ''} "
                      f"{a.get('why') or ''} Refs {', '.join(a.get('refs') or [])}")
        (out / "connections.md").write_text("\n".join(md))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["read", "synthesize", "repair", "connect", "recheck", "render"])
    ap.add_argument("out")
    ap.add_argument("tasks", nargs="*")
    ap.add_argument("--url", default="http://localhost:8460/v1")
    ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=8)
    ap.add_argument("--max-tokens", type=int, default=8000)
    ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    if args.mode == "read":
        jobs = []
        for task in args.tasks:
            ids, by = choose(task, random.Random(f"{task}-20261206"))
            (out / f"ids-{task}.json").write_text(json.dumps(ids, indent=1))
            done = {json.loads(l)["sid"] for l in open(out / f"notes-{task}.jsonl")} if (out / f"notes-{task}.jsonl").exists() else set()
            jobs += [(task, sid, ids, by) for sid in ids if sid not in done]
        print(len(jobs), "notes to write", flush=True)
        with ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda j: read_item(*j, args), jobs):
                with open(out / f"notes-{r['task']}.jsonl", "a") as f:
                    f.write(json.dumps(r, ensure_ascii=False) + "\n")
                print(r["task"], r["sid"], r["finish"], flush=True)
    elif args.mode == "synthesize":
        with ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda t: synth_item(t, out, args), args.tasks):
                (out / f"vocab-{r['task']}.json").write_text(json.dumps(r, indent=1, ensure_ascii=False))
                print(r["task"], r["finish"], len((r["vocabulary"] or {}).get("types") or []), "types", flush=True)
    elif args.mode == "repair":
        with ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda t: repair_item(t, out, args), args.tasks):
                if r["repair"]["finish"] not in ("clean", "no-vocabulary"):
                    (out / f"vocab-{r['task']}.json").write_text(json.dumps(r, indent=1, ensure_ascii=False))
                print(r["task"], r["repair"]["finish"], len(r["repair"]["problems"]), "problems", flush=True)
    elif args.mode == "recheck":
        by = {(t["task"], t["id"]): t for t in all_types(out)}
        rows = [json.loads(l) for l in open(out / "connections.jsonl")]
        redo = [r for r in rows if (r.get("answer") or {}).get("evidence") == "direct"
                or (r.get("answer") or {}).get("relation") == "same"]
        pairs = [(by[tuple(r["a"].split(":", 1))], by[tuple(r["b"].split(":", 1))], r["why"]) for r in redo
                 if tuple(r["a"].split(":", 1)) in by and tuple(r["b"].split(":", 1)) in by]
        print(len(pairs), "links to recheck", flush=True)
        with open(out / "connections-recheck.jsonl", "w") as f, ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda p: connect_item(*p, args), pairs):
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                print(r["a"], r["b"], (r["answer"] or {}).get("relation"), (r["answer"] or {}).get("evidence"), flush=True)
    elif args.mode == "connect":
        pairs = candidates(out)
        types = all_types(out)
        tasks = sorted({t["task"] for t in types})
        tpairs = [(x, y) for i, x in enumerate(tasks) for y in tasks[i + 1:]]
        with open(out / "proposals.jsonl", "w") as f, ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda q: propose_item(*q, types, args), tpairs):
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                print("propose", r["a"], r["b"], r["finish"], len(r["pairs"]), flush=True)
                by = {(x["task"], x["id"]): x for x in types}
                have = {(p[0]["task"], p[0]["id"], p[1]["task"], p[1]["id"]) for p in pairs}
                for q in r["pairs"]:
                    ka, kb = (r["a"], q["a"]), (r["b"], q["b"])
                    if ka in by and kb in by and (*ka, *kb) not in have:
                        pairs.append((by[ka], by[kb], f"proposed by Qwen as {q.get('guess')}: {q.get('why')}"))
        pairs = drop_inverse_pairs(pairs)
        print(len(pairs), "candidate links", flush=True)
        with open(out / "connections.jsonl", "w") as f, ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda p: connect_item(*p, args), pairs):
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                print(r["a"], r["b"], (r["answer"] or {}).get("relation"), flush=True)
    else:
        render_md(out)
        print("rendered", len(list(out.glob("*.md"))), "files")


if __name__ == "__main__":
    main()
