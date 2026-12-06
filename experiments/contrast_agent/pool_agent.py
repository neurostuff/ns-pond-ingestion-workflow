"""Pool a task's contrasts into a standard contrast vocabulary, then find construct claims for each pooled type.

    python -I pool_agent.py vocab      OUT_DIR TASK ...   --model M --url U
    python -I pool_agent.py constructs OUT_DIR TASK ...   --model M --url U
    python -I pool_agent.py inverse    OUT_DIR TASK ...   --model M --url U
    python -I pool_agent.py apply      OUT_DIR TASK ...   (no model: coverage of the vocabulary)

vocab: one agent call per task. Input: the task's 40 most common comparison signatures in the catalog (counts,
papers, example names), its inverse pairs and rename candidates (contrast_vocab.py). Output: standard contrast
types, each with members (signature ids), an inverse, and the axis aliases accepted or rejected.

constructs: one agent call per standard type with 3+ papers (up to 10 per task). The agent reads the member
papers' own sentences, the task-targeted papers and the wider corpus, and names atlas construct nodes, each with
cited sentence ids that submit checks exist. It is not shown any earlier construct proposal.

inverse: for every type whose inverse type shares a construct, one call sees both directions' evidence and keeps
the construct for a direction only if that direction's own evidence supports it.
"""
import argparse
import gzip
import functools
import collections
import json
import re
import sqlite3
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import agent as A  # noqa: E402
from contrast_vocab import per_task, pooling_signature, render, signature  # noqa: E402

HIER = Path("/data2/james/atlas-catalog-20261128/build-v4j/corpus_hierarchy.json")
H = json.loads(HIER.read_text())
NODES = {k: v for k, v in H["labels"].items() if k.startswith("c:") or k in set(x for ps in H["parents"].values() for x in ps)}
FAMILIES = {t["family"] for t in A.INVENTORY.values()}
NODES = {k: v for k, v in NODES.items() if not re.match(r"^(hedtsk|tct)_", k) and k not in FAMILIES}
PARENTS = dict(H["parents"])
# Every Cognitive Atlas concept is a choice (James, 2026-12-06), as `ca:<name>`. An atlas node judged the same as a
# concept (cogat_normalize, relation "same") is replaced by it; atlas-only nodes stay as `c:<label>`.
CA_DIR = Path("/data2/james/atlas-catalog-20261128/cca-v4j")
CONCEPTS = json.loads((CA_DIR / "data/cognitive_atlas/concepts.json").read_text())
SAME = {}
for f in (CA_DIR.parent / "build-v4j/cogat_normalize.json", CA_DIR / "inputs/cogat_normalize_v4.json"):
    if f.exists():
        for k, x in json.loads(f.read_text()).items():
            if isinstance(x, dict) and x.get("relation") == "same" and x.get("concept"):
                SAME[k] = x["concept"]
ca_names = {c["name"] for c in CONCEPTS}
fold = lambda x: re.sub(r"[^a-z0-9]+", " ", (x or "").lower()).strip().removesuffix("s")
ca_folded = {fold(n) for n in ca_names}
NODES = {k: v for k, v in NODES.items() if fold(SAME.get(k)) not in ca_folded and fold(v) not in ca_folded}
for c in CONCEPTS:
    NODES[f"ca:{c['name']}"] = c["name"]
    PARENTS[f"ca:{c['name']}"] = ["ca:" + x["name"] for x in c.get("is_a") or [] if isinstance(x, dict) and x.get("name")]
CLAIM = r"(reflect|index|indic|measur|associat|involv|engag|recruit|underl|sensitive|thought to|interpreted|capture|tap)"

local = threading.local()


def dbs():
    if not hasattr(local, "dbs"):
        local.dbs = {"records": A.connect(A.INDEX, "", ""), "all": A.connect(A.ALL, "build_all.log", "done"),
                     "tasks": A.connect(A.TASKS, "build_tasks.log", "TASKS INDEX DONE"),
                     "contrasts": A.connect(A.CONTRASTS, "", "")}
    return local.dbs


def tool(name, description, props, required):
    return {"name": name, "description": description,
            "parameters": {"type": "object", "properties": props, "required": required}}


RAN_OUT = ("You used your whole token budget thinking and wrote nothing. Do not deliberate again: "
           "call submit now with your best answer; the check will tell you what to fix.")


def json_error(raw):
    """Where a submitted JSON string breaks, so the model can fix it (None if it parses)."""
    text = re.sub(r"<think>.*?</think>", "", raw, flags=re.S)
    i = text.find("{")
    if i < 0:
        return "answer is not a JSON object"
    j = text[i:]
    try:
        json.JSONDecoder(strict=False).raw_decode(j)
        return None
    except json.JSONDecodeError as e:
        return (f"answer is not valid JSON ({e.msg} at char {e.pos} of {len(j)}): "
                f"...{j[max(0, e.pos - 120):e.pos]}<<HERE>>{j[e.pos:e.pos + 60]}... "
                "Escape quotes inside strings, and submit the whole answer again.")


def evidence_context(db, article, spans, before=2, after=3):
    """Each evidence span located in the paper's indexed text (by its character offset, else by its words), with
    the sentences around it and their ids; a span found in neither (a table cell) is returned as `table text`."""
    rows = A.rows_of(db, article, "sid, start, text")
    norm = lambda x: re.sub(r"\W+", " ", x or "").strip().lower()
    out, used = [], set()
    for sp in spans:
        t, s0 = sp.get("text") or "", sp.get("start")
        key, at = norm(t)[:60], None
        if s0 is not None:
            prior = [i for i, (_, st, _) in enumerate(rows) if st is not None and int(st) <= int(s0)]
            if prior and key[:40] in norm(" ".join(x[2] for x in rows[prior[-1]:prior[-1] + 3])):
                at = prior[-1]
        if at is None and len(key) >= 20:
            at = next((i for i, x in enumerate(rows) if key[:40] in norm(x[2])), None)
        if at is None:
            out.append(f"(table text, not in the sentences) {t[:300]}")
            continue
        lo, hi = max(0, at - before), min(len(rows), at + after + 1)
        if (lo, hi) in used:
            continue
        used.add((lo, hi))
        out.append("\n".join(f"[{x[0]}] {x[2][:500]}" for x in rows[lo:hi]))
    return out


def run(system, user, tools, handlers, check, args, max_calls, fixes=2):
    """The agent loop: tool calls until a submit passes check (`fixes` fix rounds at most)."""
    msgs = [{"role": "system", "content": system}, {"role": "user", "content": user}]
    trace, calls, n_fixes, last = [], 0, 0, None
    for turn in range(max_calls + 6):
        offered = tools if calls < max_calls else [t for t in tools if t["name"] == "submit"]
        r = A.chat(args.url, args.model, msgs, offered, args.max_tokens, args.temperature)
        m = r["choices"][0]["message"]
        found = A.tool_calls_of(m)
        trace.append({"turn": turn, "usage": r.get("usage"), "calls": [(n, a) for n, a, _ in found]})
        msg = {"role": "assistant", "content": m.get("content") or ""}
        if m.get("tool_calls"):
            msg["tool_calls"] = m["tool_calls"]
        msgs.append(msg)
        if not found:
            ans = A.parse_label(m.get("content"))
            if ans is None:
                ran_out = r["choices"][0].get("finish_reason") == "length"
                msgs.append({"role": "user", "content": RAN_OUT if ran_out else "Call a tool, or call submit."})
                continue
            found = [("submit", {"answer": ans}, None)]
        for name, a, tcid in found:
            if name == "submit":
                ans = a.get("answer", a)
                bad = json_error(ans) if isinstance(ans, str) else None
                if isinstance(ans, str):
                    ans = A.parse_label(ans)
                last = ans if ans is not None else last
                problems = [bad] if bad and ans is None else check(ans)
                if not problems or n_fixes >= fixes:
                    return ans, "submit" if not problems else "submit-with-problems", trace
                n_fixes += 1
                out = "Problems; fix them and submit again:\n- " + "\n- ".join(problems)
            else:
                calls += 1
                try:
                    out = handlers[name](a)
                except KeyError as e:
                    out = f"unknown tool or missing argument: {e}"
                except Exception as e:  # noqa: BLE001 - reported to the model
                    out = f"tool error: {e}"
                if calls >= max_calls:
                    out += f"\n\n(You have used {calls} tool calls: submit now.)"
            trace[-1].setdefault("results", []).append(str(out)[:300])
            if tcid:
                msgs.append({"role": "tool", "content": str(out)[:6000], "tool_call_id": tcid})
            else:
                msgs.append({"role": "user", "content": f"<tool_response>\n{str(out)[:6000]}\n</tool_response>"})
    return last, "out-of-turns", trace


# ---------------------------------------------------------------- vocab

VOCAB_SYSTEM = """You are building a standard contrast vocabulary for one neuroimaging task, from how the
corpus's contrasts on that task were labelled. Each signature below is a comparison an earlier model assembled:
per manipulated axis, `axis: target values > baseline values`; `X > rest` style rows compare a condition with a
baseline; `kind` rows have no two condition sides. Labels are noisy: the same comparison can appear under
different axis names (renames), with values in a different order, or split by an irrelevant axis.

Produce the task's standard contrast types: the distinct comparisons a meta-analyst would pool. Rules:
- A type is an ordered comparison. A > B and B > A are different types; give each its `inverse`.
- Merge signatures into one type only when they make the same comparison: same direction, same manipulated
  dimension, the same or synonymous values. Different trial phases (anticipation vs outcome), different
  dimensions that share value words (magnitude high > low vs probability high > low) and different baselines
  (> rest vs > another condition) are different types.
- Name a type's canonical form with vocabulary axes where one fits (use axis_values), else the corpus's most
  common name for that dimension.
- Leave out `kind` rows (main effect, no contrast, conjunction, parametric) and group differences unless they
  are a recurring comparison of conditions.
- Every member is a signature id from the list. A signature may belong to at most one type; leave out ones
  that are noise or too rare to judge.
- `axis_aliases`: axis renames you accept for this task (`{{"response_change": "switch"}}`), and `rejected`:
  rename candidates you checked and refused, each with why.
Use similar_contrasts (with a query) and search_task_papers to read how papers describe a comparison before
merging or splitting. At most {max_calls} tool calls. Then submit:
{{"task": "...", "types": [{{"id": "snake_case_id", "canonical": "axis: a > b", "definition": "one sentence",
  "inverse": "id or null", "members": ["S1", "S7"], "notes": "..."}}],
  "axis_aliases": {{"old": "new"}}, "rejected": [{{"candidate": "...", "why": "..."}}]}}"""


def vocab_item(task, args):
    db = dbs()["contrasts"]
    x = per_task(db, task)
    lines, ids = [], {}
    for i, t in enumerate(x["top"], 1):
        ids[f"S{i}"] = t["signature"]
        lines.append(f"S{i} | n={t['n']} papers={t['papers']} | {t['form']} | {t['signature']} | e.g. "
                     + " / ".join(n[:60] for n in t["names"][:3] if n))
    inv = "\n".join(f"- {p['a']} (n={p['n_a']}) <-> {p['b']} (n={p['n_b']})" for p in x["inverse_pairs"][:15])
    ren = "\n".join(f"- {r['values']}: " + ", ".join(f"{a} ({n})" for a, n in r["axes"][:5])
                    + (" [same facet]" if r["same_facet"] else "") for r in x["rename_candidates"][:15])
    user = (f"Task: {task} -- {A.INVENTORY.get(task, {}).get('name')}: {A.INVENTORY.get(task, {}).get('definition', '')[:400]}\n"
            f"{x['analyses']} analyses, {x['signatures']} distinct signatures, the 40 most common:\n"
            + "\n".join(lines) + f"\n\nInverse pairs:\n{inv or '-'}\n\nRename candidates (same values, different axis):\n{ren or '-'}")
    tools = [A.TOOLS[[t["name"] for t in A.TOOLS].index("similar_contrasts")],
             A.TOOLS[[t["name"] for t in A.TOOLS].index("search_task_papers")],
             A.TOOLS[[t["name"] for t in A.TOOLS].index("axis_values")],
             tool("submit", "Submit the vocabulary as one JSON object (see the system prompt).",
                  {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"similar_contrasts": lambda a: A.similar_contrasts(dbs(), "", a.get("task", task), a.get("query", ""), a.get("k", 12)),
                "search_task_papers": lambda a: A.search_task_papers(dbs(), "", a.get("task", task), a["query"], a.get("k", 8)),
                "axis_values": lambda a: A.axis_values(a["query"])}

    def check(ans):
        p = []
        if not isinstance(ans, dict) or not isinstance(ans.get("types"), list) or not ans["types"]:
            return ["submit {task, types: [...], axis_aliases, rejected}"]
        tids = {t.get("id") for t in ans["types"]}
        seen = {}
        for t in ans["types"]:
            for m in t.get("members") or []:
                if m not in ids:
                    p.append(f"type {t.get('id')}: member {m} is not a signature id")
                elif m in seen:
                    p.append(f"{m} is in both {seen[m]} and {t.get('id')}")
                seen[m] = t.get("id")
            if t.get("inverse") and t["inverse"] not in tids:
                p.append(f"type {t.get('id')}: inverse {t['inverse']} is not a type id")
            if " > " not in (t.get("canonical") or ""):
                p.append(f"type {t.get('id')}: canonical must read 'a > b'")
        return p

    system = VOCAB_SYSTEM.format(max_calls=args.max_calls)
    ans, finish, trace = run(system, user, tools, handlers, check, args, args.max_calls)
    return {"task": task, "finish": finish, "answer": ans, "signature_ids": ids, "stats": {k: x[k] for k in
            ("analyses", "signatures", "covered_by_top_10", "singletons")}, "trace": trace}


# ---------------------------------------------------------------- constructs

CONSTRUCT_SYSTEM = """You link one pooled neuroimaging contrast to the cognitive constructs it isolates, from what
papers claim. The contrast is ordered: it is the target condition minus the comparison condition, and its
construct is what the target engages beyond the comparison. A reversed contrast (B > A) is not the same claim
and usually does not take the same construct; do not give it one without evidence about that direction.

Find claims: sentences saying what this comparison reflects, indexes or isolates (grep_member_papers over the
papers that report it, read_paper around a hit, search_task_papers and search_literature for how the field
describes it). Then choose constructs (construct_lookup): every Cognitive Atlas concept (`ca:`), plus atlas-only nodes (`c:`). Rules:
- Every construct needs at least one cited sentence, as "article:sid" ids from the tools, that claims it for
  this comparison or its direction; the task's general topic is not evidence. Say what kind of statement your
  best sentence is (`evidence_kind`): `design` (the comparison was built to isolate or measure the construct) or
  `result` (authors interpret this contrast's result as reflecting it). A sentence about the task as a whole, a
  general statement from the literature, or a claim about another comparison does not qualify.
- Prefer the most specific node the evidence supports; at most 4 constructs.
- If no sentence claims a construct, submit no constructs and say why.
- `direction_specific`: true when the evidence is about this direction (A > B) and would not hold for B > A.
- `polarity`: `engages` when the target engages the construct beyond the comparison (3-back > 1-back: working
  memory); `decreases_with` when the comparison is the condition that demands the construct and this contrast
  maps activity that falls as that demand rises (1-back > 3-back: "reduced activation to memory load"; task-
  related deactivation). A low-demand > high-demand contrast is `decreases_with`, never `engages`, for the
  construct the high-demand condition loads.
At most {max_calls} tool calls. Then submit:
{{"constructs": [{{"construct": "ca:...", "evidence": ["article:sid"], "evidence_kind": "design|result",
   "direction_specific": true, "polarity": "engages|decreases_with", "why": "..."}}],
  "no_construct_reason": null}}"""


ROI_CUE = re.compile(r"\bROIs?\b|regions? of interest|small[- ]volume|\bSVC\b|\bVOIs?\b|volumes? of interest|"
                     r"\d+ ?mm spheres?|a[- ]priori (region|mask)", re.I)
ROI_LOG = A.WORK / "runs" / "pool-excluded.jsonl"


def roi_reason(article, analysis, name=None, definition=None):
    """Why an analysis is an ROI analysis and stays out of pools (None if it is not, as far as the record shows):
    the record's spatial scope says ROI, small volume or partial volume, or its own name or definition does. The
    scope field misses some (ROI tables recorded as whole_brain), so the wording is checked too."""
    val = lambda x: x.get("value") if isinstance(x, dict) else x
    a = next((x for x in (record_of(article) or {}).get("analyses") or [] if x.get("local_id") == analysis), {})
    scope = str(val(a.get("spatial_scope")) or "")
    if scope == "roi" or re.search(r"\broi\b|region of interest|small volume|partial", scope, re.I):
        return f"record scope: {scope}"
    text = f"{name if name is not None else val(a.get('name'))} {definition if definition is not None else val(a.get('definition'))}"
    m = ROI_CUE.search(text)
    return f"name or definition says {m.group(0)!r}" if m else None


def members_of(task, vocab, keep_roi=True, keep_between=False):
    """type id -> its member analyses (article, analysis, name, definition). Between-group comparisons are left
    out one by one (logged with the reason): a within-subject type keeps its other members. ROI analyses stay
    unless keep_roi=False (roi_reason)."""
    ids = vocab["signature_ids"]
    want = {ids[m]: t["id"] for t in vocab["answer"]["types"] for m in t.get("members") or [] if m in ids}
    db = dbs()["contrasts"]
    out, dropped = collections.defaultdict(list), []
    for art, aid, name, definition, canon in db.execute(
            "select article_id, analysis, name, definition, canonical from contrasts where task=? and canonical is not null",
            (task,)):
        tid = want.get(render(pooling_signature(canon, frozenset((vocab["answer"].get("ignored_axes") or {})))[0]))
        if not tid:
            continue
        why = None if keep_roi else roi_reason(art, aid, name, definition)
        if not why and not keep_between:
            why = between_reason(art, aid)
        if why:
            dropped.append({"task": task, "type": tid, "article": art, "analysis": aid, "why": why})
        else:
            out[tid].append((art, aid, name, definition))
    if dropped:
        with open(ROI_LOG, "a") as f:
            f.write("".join(json.dumps(d) + "\n" for d in dropped))
    return out


def grep_papers(articles, pattern, max_hits=15):
    try:
        rx = re.compile(pattern, re.I)
    except re.error as e:
        return f"bad regex: {e}"
    db = dbs()["records"]
    hits = []
    for art in articles[:40]:
        for sid, text in A.rows_of(db, art, "sid, text"):
            if rx.search(text) and text.count("\t") < 4:
                hits.append(f"[{art}:{sid}] {text[:350]}")
                if len(hits) >= max_hits:
                    return "\n".join(hits) + "\n... more"
    return "\n".join(hits) or "no hits in the member papers"


def read_any(ref, before=1, after=4):
    art, sid = ref.rsplit(":", 1)
    sid = int(sid)
    for key in ("records", "tasks", "all"):
        db = dbs().get(key)
        if db is None:
            continue
        if not getattr(db, "has_spans", False):
            continue
        rows = [(s_, t) for s_, t in A.rows_of(db, art, "sid, text") if sid - int(before) <= int(s_) <= sid + int(after)]
        if rows:
            return "\n".join(f"[{art}:{s}] {t}" for s, t in rows)
    return "no such sentence"


def sentence(ref):
    try:
        art, sid = ref.rsplit(":", 1)
    except ValueError:
        return None
    for key in ("records", "tasks", "all"):
        db = dbs().get(key)
        if db is None:
            continue
        r = A.sentence_of(db, art, int(sid)) if sid.isdigit() else None
        if r:
            return r
    return None


def construct_lookup(query):
    words = [w for w in re.findall(r"[a-z]+", query.lower()) if len(w) > 2]
    scored = sorted(((-sum(w in v.lower() for w in words), k) for k, v in NODES.items()), key=lambda x: x)
    hits = [k for s, k in scored if s < 0][:12]
    return "\n".join(f"{k} | {NODES[k]} | parents: {', '.join(PARENTS.get(k, [])[:3]) or '-'}" for k in hits) \
        or "no construct node matches; try broader words"


GROUP_KINDS = ("group_difference", "group_by_condition")
CATALOG = "/data/alejandro/projects/ns-pond/catalog"
WORK = A.WORK


@functools.lru_cache(maxsize=4096)
def record_of(article):
    """The article's normalized extraction record (read-only catalog blob), or None."""
    cat = sqlite3.connect(f"file:{CATALOG}/catalog.sqlite?mode=ro", uri=True)
    h = cat.execute("select blob from artifacts where article_id=? and stage='normalize' and status='ok'", (article,)).fetchone()
    if not h:
        return None
    r = json.load(gzip.open(f"{CATALOG}/blobs/{h[0][:2]}/{h[0]}.json.gz"))
    return r.get("study", r) if "tasks" not in r else r


def between_group(article, analysis, kind):
    """True when the analysis compares two different participant groups, by the record: its effect cells put
    different groups on opposite sides (or name two as undirected, a group F-test), or it has a group kind and uses
    two or more groups. A contrast pooled over groups (every group on the same side) is not between-group. None when
    the record cannot tell: a group kind with one recorded group is a subgroup split (fast vs slow stoppers,
    medicated vs not) or a within-subject factor (drug vs placebo in the same people); the group judge decides."""
    val = lambda x: x.get("value") if isinstance(x, dict) else x
    norm = lambda x: re.sub(r"[^a-z0-9]+", "", str(x or "").lower())
    r = record_of(article)
    a = next((a for a in (r or {}).get("analyses") or [] if a.get("local_id") == analysis), None)
    if a is None:
        return kind in GROUP_KINDS
    initials = lambda x: "".join(w[0] for w in re.findall(r"[a-z0-9]+", str(x or "").lower()))
    names = {g.get("local_id"): {norm(val(g.get("name"))), norm(g.get("local_id")).removeprefix("grp")} - {""}
             for g in r.get("groups") or []}
    named = collections.defaultdict(set)            # direction -> groups its cells name
    for c in (a.get("effect") or {}).get("cells") or []:
        raw, d = val(c.get("level")), val(c.get("direction"))
        lv, ini = norm(raw), initials(raw)
        for g, ns in names.items():
            if lv and any(n == lv or n == ini or len(n) > 2 and (n in lv or lv in n) for n in ns):
                named[d].add(g)
    pos, neg, und = named.get("positive", set()), named.get("negative", set()), named.get("undirected", set())
    if pos and neg and pos != neg or len(und) >= 2:     # groups on opposite sides, or a group F-test
        return True
    used = {g.get("group") for g in a.get("groups") or []}
    if kind in GROUP_KINDS and len(used) < 2:
        return None     # one recorded group: a subgroup split (fast vs slow stoppers) or a within-subject factor
    return kind in GROUP_KINDS


def between_reason(article, analysis):
    """Why an analysis compares groups and stays out of pools (None if it does not): by the record, or, when the
    record cannot tell (one recorded group), by the group judge's reading of the paper; unjudged ones stay out."""
    db = dbs()["contrasts"]
    k = (db.execute("select kind from contrasts where article_id=? and analysis=?", (article, analysis)).fetchone() or [None])[0]
    x = between_group(article, analysis, k)
    if x is None:
        x = group_verdicts().get(f"{article}|{analysis}")
        if x is None:
            return "may compare subgroups (one recorded group; not yet judged)"
        return "compares groups (group judge)" if x else None
    return f"compares groups ({k})" if x else None


def no_construct_reason(ty, members):
    """Why a pooled type gets no construct for now (None if it may): a between-group type (its canonical is a group
    difference), or no member analyses at all. The evidence for a within-task type may come from any paper that
    ran it, whole-brain or ROI, with or without patient groups."""
    if (ty.get("canonical") or "").startswith("group difference"):
        return "between-group interaction"
    return None if members else "no member analyses"


GROUP_VERDICTS = WORK / "runs" / "group-judge.jsonl"


@functools.lru_cache(maxsize=1)
def group_verdicts():
    """`article|analysis` -> between-group (True) or not (False), from the group judge's reading of the paper."""
    out = {}
    if GROUP_VERDICTS.exists():
        for x in map(json.loads, open(GROUP_VERDICTS)):
            d = (x.get("answer") or {}).get("design")
            if d and d != "unclear":
                out[f"{x['article']}|{x['analysis']}"] = d in ("interaction", "group_at_condition", "group_main")
    return out


def construct_item(task, ty, members, inverse_canonical, args):
    arts = list(dict.fromkeys(a for a, *_ in members))
    examples = "\n".join(f"- [{a}] {n}: {(d or '')[:160]}" for a, _, n, d in members[:10])
    user = (f"Task: {task} -- {A.INVENTORY.get(task, {}).get('name')}\nContrast: {ty['canonical']}\n"
            f"Definition: {ty.get('definition')}\nInverse in the corpus: {inverse_canonical or 'none listed'}\n"
            f"{len(members)} analyses in {len(arts)} papers report it, e.g.:\n{examples}\n"
            f"Member papers (grep_member_papers searches these): {', '.join(arts[:40])}")
    tools = [tool("grep_member_papers", "Regex search over the sentences of the papers that report this contrast. "
                  "Returns [article:sid] sentence. Combine the contrast's words with claim words, e.g. "
                  "'incongruent.{0,80}(reflect|index)'.", {"pattern": {"type": "string"}}, ["pattern"]),
             tool("read_paper", "Read sentences around a cited sentence id 'article:sid'.",
                  {"ref": {"type": "string"}, "before": {"type": "integer"}, "after": {"type": "integer"}}, ["ref"]),
             A.TOOLS[[t["name"] for t in A.TOOLS].index("search_task_papers")],
             A.TOOLS[[t["name"] for t in A.TOOLS].index("search_literature")],
             tool("construct_lookup", "Cognitive Atlas concepts (ca:) and atlas-only nodes (c:) whose name shares words with the query, with parents.",
                  {"query": {"type": "string"}}, ["query"]),
             tool("submit", "Submit the constructs (see the system prompt).", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_member_papers": lambda a: grep_papers(arts, a["pattern"]),
                "read_paper": lambda a: read_any(a["ref"], a.get("before", 1), a.get("after", 4)),
                "search_task_papers": lambda a: A.search_task_papers(dbs(), "", a.get("task", task), a["query"], a.get("k", 8)),
                "search_literature": lambda a: A.search_literature(dbs(), "", a["query"], a.get("k", 8)),
                "construct_lookup": lambda a: construct_lookup(a["query"])}

    def check(ans):
        p = []
        if not isinstance(ans, dict):
            return ["submit {constructs: [...], no_construct_reason}"]
        cs = ans.get("constructs") or []
        if not cs and not ans.get("no_construct_reason"):
            p.append("give constructs, or no_construct_reason")
        for c in cs:
            if c.get("construct") not in NODES:
                p.append(f"{c.get('construct')!r} is not a construct id (construct_lookup gives them: 'ca:<Cognitive Atlas concept>' or 'c:<atlas node>')")
            if c.get("polarity") not in ("engages", "decreases_with"):
                p.append(f"{c.get('construct')}: polarity must be engages or decreases_with")
            if c.get("evidence_kind") not in ("design", "result"):
                p.append(f"{c.get('construct')}: evidence_kind must be design or result (a task-level or background "
                         "sentence does not support a construct for this comparison)")
            ev = c.get("evidence") or []
            if not ev:
                p.append(f"{c.get('construct')}: cite at least one sentence id")
            for ref in ev:
                if sentence(str(ref)) is None:
                    p.append(f"{c.get('construct')}: evidence {ref!r} is not a sentence id from the tools")
        return p

    ans, finish, trace = run(CONSTRUCT_SYSTEM.format(max_calls=args.max_calls), user, tools, handlers, check, args,
                             args.max_calls)
    if isinstance(ans, dict):
        for c in ans.get("constructs") or []:
            c["quotes"] = {str(r): (sentence(str(r)) or "")[:400] for r in c.get("evidence") or []}
    return {"task": task, "type": ty["id"], "canonical": ty["canonical"], "inverse": ty.get("inverse"),
            "n_analyses": len(members), "n_papers": len(arts), "finish": finish, "answer": ans, "trace": trace}


INVERSE_SYSTEM = """Two pooled contrasts are inverses of each other (A > B and B > A) and were both given the same
construct. That can be right (a symmetric comparison such as left > right vs right > left where the construct
names the shared process, or a construct each direction's papers claim for that direction) but it often is not:
the construct of A > B is what A engages beyond B, and B > A is a different claim. For each shared construct,
read both directions' evidence and decide: keep_both, keep_a, keep_b or drop_both, with a one-sentence reason.
Keep a direction only if its own cited sentences claim the construct for that direction. Each link has a polarity:
`engages` (the target engages the construct beyond the comparison) or `decreases_with` (activity that falls as the
construct's demand rises). Both directions may keep a construct with the same polarity only for a symmetric
comparison (left > right and right > left: lateralized motor control); otherwise keep_both means one direction
`engages` and the other `decreases_with`, and you give each direction's polarity. Submit:
{{"verdicts": [{{"construct": "c:...", "decision": "keep_both|keep_a|keep_b|drop_both",
   "polarity_a": "engages|decreases_with|null", "polarity_b": "engages|decreases_with|null", "why": "..."}}]}}"""


def inverse_item(a, b, shared, args):
    def block(x, tag):
        cs = [c for c in x["answer"].get("constructs") or [] if c["construct"] in shared]
        return f"{tag}: {x['canonical']} ({x['n_papers']} papers)\n" + "\n".join(
            f"  {c['construct']} ({c.get('polarity') or 'polarity not given'}): " + " | ".join(f"[{r}] {q[:300]}" for r, q in c.get("quotes", {}).items()) for c in cs)
    user = block(a, "A") + "\n\n" + block(b, "B") + f"\n\nShared constructs: {', '.join(shared)}"
    tools = [tool("submit", "Submit the verdicts.", {"answer": {"type": "object"}}, ["answer"])]

    def check(ans):
        got = {v.get("construct") for v in (ans or {}).get("verdicts") or []}
        return [] if set(shared) <= got else [f"give a verdict for each of {shared}"]
    ans, finish, trace = run(INVERSE_SYSTEM, user, tools, {}, check, args, 0)
    return {"a": a["type"], "b": b["type"], "task": a["task"], "shared": shared, "finish": finish, "answer": ans,
            "trace": trace}


# ---------------------------------------------------------------- main

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["vocab", "constructs", "inverse", "apply"])
    ap.add_argument("out")
    ap.add_argument("tasks", nargs="+")
    ap.add_argument("--url", default="http://localhost:8460/v1")
    ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=10)
    ap.add_argument("--max-tokens", type=int, default=8000)
    ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4)
    ap.add_argument("--types-per-task", type=int, default=10)
    args = ap.parse_args()
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    if args.mode == "vocab":
        with ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda t: vocab_item(t, args), args.tasks):
                (out / f"vocab-{r['task']}.json").write_text(json.dumps(r, indent=1, ensure_ascii=False))
                print(r["task"], r["finish"], len((r["answer"] or {}).get("types") or []), "types", flush=True)
    elif args.mode == "apply":
        rows = []
        for task in args.tasks:
            v = json.loads((out / f"vocab-{task}.json").read_text())
            db = dbs()["contrasts"]
            mem = {v["signature_ids"][m]: t["id"] for t in v["answer"]["types"] for m in t.get("members") or []}
            two = n = 0
            ignored = frozenset((v["answer"].get("ignored_axes") or {}))
            for (canon,) in db.execute("select canonical from contrasts where task=? and canonical is not null", (task,)):
                if signature(canon)[0] in ("cmp", "base", "base-reversed", "crossed"):
                    two += 1
                    n += render(pooling_signature(canon, ignored)[0]) in mem
            papers = members_of(task, v)
            rows.append({"task": task, "types": len(v["answer"]["types"]), "comparison analyses": two,
                         "pooled": n, "share": round(n / max(two, 1), 3),
                         "types with 3+ papers": sum(1 for t, m in papers.items() if len({a for a, *_ in m}) >= 3)})
        (out / "apply.json").write_text(json.dumps(rows, indent=1))
        print(json.dumps(rows, indent=1))
    elif args.mode == "constructs":
        jobs = []
        for task in args.tasks:
            v = json.loads((out / f"vocab-{task}.json").read_text())
            types = {t["id"]: t for t in v["answer"]["types"]}
            mem = members_of(task, v, keep_roi=True, keep_between=True)   # evidence for a within-task type's
            # constructs may come from any paper that ran the contrast: ROI analyses and group studies included
            why = {t: no_construct_reason(types[t], mem.get(t, [])) for t in types}
            with open(out / "no-construct.jsonl", "a") as f:
                for t, w in why.items():
                    if w:
                        f.write(json.dumps({"task": task, "type": t, "canonical": types[t]["canonical"], "why": w}) + "\n")
            ranked = sorted((t for t in types if len({a for a, *_ in mem.get(t, [])}) >= 3 and not why[t]),
                            key=lambda t: -len({a for a, *_ in mem[t]}))[:args.types_per_task]
            chosen = set(ranked) | {types[t]["inverse"] for t in ranked if types[t].get("inverse") in mem
                                    and not why.get(types[t]["inverse"])
                                    and len({a for a, *_ in mem[types[t]["inverse"]]}) >= 3}
            for t in chosen:
                inv = types.get(types[t].get("inverse") or "", {}).get("canonical")
                jobs.append((task, types[t], mem[t], inv))
        print(len(jobs), "types", flush=True)
        done = {json.loads(l)["type"] + "@" + json.loads(l)["task"] for l in open(out / "constructs.jsonl")} \
            if (out / "constructs.jsonl").exists() else set()
        jobs = [j for j in jobs if f"{j[1]['id']}@{j[0]}" not in done]
        with open(out / "constructs.jsonl", "a") as f, ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda j: construct_item(*j, args), jobs):
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                f.flush()
                print(r["task"], r["type"], r["finish"],
                      [c.get("construct") for c in (r["answer"] or {}).get("constructs") or []], flush=True)
    else:  # inverse
        res = [json.loads(l) for l in open(out / "constructs.jsonl")]
        by = {(r["task"], r["type"]): r for r in res if isinstance(r.get("answer"), dict)}
        pairs = []
        for (task, t), r in by.items():
            b = by.get((task, r.get("inverse")))
            if b and t < b["type"]:
                ca = {c["construct"] for c in r["answer"].get("constructs") or []}
                cb = {c["construct"] for c in b["answer"].get("constructs") or []}
                if ca & cb:
                    pairs.append((r, b, sorted(ca & cb)))
        print(len(pairs), "inverse pairs share a construct", flush=True)
        with open(out / "inverse.jsonl", "w") as f, ThreadPoolExecutor(args.workers) as pool:
            for r in pool.map(lambda p: inverse_item(*p, args), pairs):
                f.write(json.dumps(r, ensure_ascii=False) + "\n")
                print(r["task"], r["a"], r["b"], [(v.get("construct"), v.get("decision"))
                                                  for v in (r["answer"] or {}).get("verdicts") or []], flush=True)


if __name__ == "__main__":
    main()
