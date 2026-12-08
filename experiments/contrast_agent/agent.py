"""A tool-using agent that labels one task's conditions (guide c4, vocabulary v3.1) by reading the paper.

    python -I agent.py ITEMS.jsonl OUT.jsonl --url http://localhost:8460/v1 --model NAME [--no-tools] [--limit N]

Each input line is a gate packet (item, article, task, name, description, conditions, terms, analyses, excerpt).
Each output line is {"id": "<article>:<task>", "item", "finish", "pred": "<label json>", "trace": [...]}, which
gate scoring reads as pred.jsonl. The model reaches the paper and the literature only through the tools below;
`submit` validates the label against the vocabulary and the input, and returns problems for one more try.
"""
import argparse
import collections
import json, os
import re
import sqlite3
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).resolve().parent
WORK = Path("/data2/james/contrast-agent-20261205")  # indexes, logs and runs on beast
ROUND4 = Path("/data2/james/sensory-renorm-20261119/out/round4")
INDEX = WORK / "index" / "records.sqlite"   # the ~74k record papers (the gate's papers)
ALL = WORK / "index" / "all.sqlite"         # ~945k ns-pond articles with text (the "900K")
CONTRASTS = WORK / "index" / "contrasts.sqlite"  # every normalized analysis in the catalog (task-design-v4)
TASKS = WORK / "index" / "tasks.sqlite"     # ~293k task-targeted downloads (the "300K") + article_tasks


def finished(log, mark):
    try:
        lines = (WORK / "logs" / log).read_text().splitlines()
        return bool(lines) and lines[-1].startswith(mark)
    except OSError:
        return False


class Conn(sqlite3.Connection):
    """A connection that can carry its query start time (for the timeout handler)."""


def connect(path, mark_log, mark):
    if mark_log and not finished(mark_log, mark):
        return None
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True, factory=Conn)
    spans = Path(path).with_name(Path(path).stem + ".spans.sqlite")
    db.has_spans = spans.exists()      # each article's rowid range (build_spans.py): read a paper without a full scan
    if db.has_spans:
        db.execute(f"attach database 'file:{spans}?mode=ro' as sp")
    t0 = [0.0]
    db.set_progress_handler(lambda: int(time.time() - t0[0] > 20) if t0[0] else 0, 100000)
    db.t0 = t0
    return db


def rows_of(db, article, cols="sid, section, text"):
    """A paper's sentences in sid order: by its rowid range when the index has spans, else by a scan."""
    if getattr(db, "has_spans", False):
        span = db.execute("select lo, hi from sp.spans where article_id=?", (article,)).fetchone()
        if not span:
            return []
        return db.execute(f"select {cols} from sents where rowid between ? and ? order by rowid", span).fetchall()
    return db.execute(f"select {cols} from sents where article_id=? order by cast(sid as int)", (article,)).fetchall()


def sentence_of(db, article, sid):
    """One sentence by article and sid (rowid = lo + sid with spans); None when absent or the index has no spans."""
    if not getattr(db, "has_spans", False):
        return None
    span = db.execute("select lo, hi from sp.spans where article_id=?", (article,)).fetchone()
    if not span or not 0 <= sid <= span[1] - span[0]:
        return None
    r = db.execute("select text, sid from sents where rowid=?", (span[0] + sid,)).fetchone()
    return r[0] if r and int(r[1]) == sid else None


def timed(db, sql, params):
    """Run a query with a 20 s cap (the progress handler aborts it)."""
    db.t0[0] = time.time()
    try:
        return db.execute(sql, params).fetchall()
    except sqlite3.OperationalError as e:
        if "interrupt" in str(e):
            return None
        raise
    finally:
        db.t0[0] = 0.0

GUIDE = (ROUND4 / "task-guide-c4.md").read_text()
VOCAB = json.loads((ROUND4 / "condition_vocabulary_v3.json").read_text())
INVENTORY = {}
for line in (ROUND4 / "inventory_v2.tsv").read_text().splitlines()[1:]:
    tid, name, family, definition = (line.split("\t") + ["", "", ""])[:4]
    INVENTORY[tid] = {"name": name, "family": family, "definition": definition}
AXES, ALIASES = VOCAB["axes"], VOCAB.get("aliases", {})

TOOLS = [
    {"name": "grep_paper", "description": "Regex search (case-insensitive) over this paper's sentences. Returns up to "
     "max_hits as `[sid] (section) sentence`. Use it to find where the paper defines a condition, code or "
     "abbreviation, or describes the design.",
     "parameters": {"type": "object", "properties": {"pattern": {"type": "string"},
                                                     "max_hits": {"type": "integer", "default": 10}},
                    "required": ["pattern"]}},
    {"name": "read_paper", "description": "Read consecutive sentences of this paper around sentence `sid`.",
     "parameters": {"type": "object", "properties": {"sid": {"type": "integer"},
                                                     "before": {"type": "integer", "default": 2},
                                                     "after": {"type": "integer", "default": 8}},
                    "required": ["sid"]}},
    {"name": "paper_outline", "description": "This paper's section headings, each with its first sentence id.",
     "parameters": {"type": "object", "properties": {}}},
    {"name": "search_literature", "description": "BM25 search over sentences of ~945k other papers. "
     "Use it to see how other papers name and describe a paradigm or a condition (for the task id, or to name an "
     "axis the way other papers running the same paradigm would). Plain words, not regex.",
     "parameters": {"type": "object", "properties": {"query": {"type": "string"},
                                                     "k": {"type": "integer", "default": 8}},
                    "required": ["query"]}},
    {"name": "search_task_papers", "description": "Search only the ~293k papers that targeted literature searches "
     "found for one inventory task (by its id). Use it to check how papers running that paradigm describe its "
     "conditions, or whether this paper's design matches the task. Plain words; quote a phrase to keep it whole.",
     "parameters": {"type": "object", "properties": {"task": {"type": "string"}, "query": {"type": "string"},
                                                     "k": {"type": "integer", "default": 8}},
                    "required": ["task", "query"]}},
    {"name": "similar_contrasts", "description": "How other papers' contrasts on one inventory task were labelled "
     "in the corpus: the axis names used (with counts) and the most common contrasts, or with a query the "
     "contrasts whose name or definition match. Reuse an established axis name for the same dimension so "
     "contrasts pool across papers. These labels come from an earlier model and can be wrong.",
     "parameters": {"type": "object", "properties": {"task": {"type": "string"}, "query": {"type": "string", "default": ""},
                                                     "k": {"type": "integer", "default": 12}},
                    "required": ["task"]}},
    {"name": "task_details", "description": "Definitions and inclusion tests of inventory tasks, by id or by words "
     "in their name or definition.",
     "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}},
    {"name": "axis_values", "description": "A vocabulary axis's allowed values (closed or open), or the local axes "
     "already in use whose name or values match the query.",
     "parameters": {"type": "object", "properties": {"query": {"type": "string"}}, "required": ["query"]}},
    {"name": "submit", "description": "Submit the final label: one JSON object in the guide's output format. It is "
     "checked against the vocabulary and the input; if problems are returned, fix them and submit again.",
     "parameters": {"type": "object", "properties": {"label": {"type": "object"}}, "required": ["label"]}},
]


class Paper:
    def __init__(self, db, article):
        self.db, self.article = db, article
        self.sents = rows_of(db, article) if db else []

    def grep(self, pattern, max_hits=10):
        try:
            rx = re.compile(pattern, re.I)
        except re.error as e:
            return f"bad regex: {e}"
        hits = [f"[{s}] ({sec}) {t[:400]}" for s, sec, t in self.sents if rx.search(t)]
        more = f"\n... {len(hits) - max_hits} more hits" if len(hits) > max_hits else ""
        return ("\n".join(hits[:max_hits]) + more) if hits else "no hits"

    def read(self, sid, before=2, after=8):
        sid = int(sid)
        lo, hi = max(0, sid - int(before)), min(len(self.sents), sid + int(after) + 1)
        return "\n".join(f"[{s}] {t}" for s, _, t in self.sents[lo:hi]) or "no such sentence"

    def outline(self):
        seen, out = set(), []
        for s, sec, _ in self.sents:
            if sec not in seen:
                seen.add(sec)
                out.append(f"[{s}] {sec}")
        return "\n".join(out[:80]) or "no text indexed for this paper"


STOP = set("a an and are as at be by for from in is of on or that the to with vs versus during task condition".split())


def fts_terms(query):
    phrases = re.findall(r'"([^"]+)"', query)
    rest = re.sub(r'"[^"]+"', " ", query)
    words = [w for w in re.findall(r"[A-Za-z0-9]+", rest) if w.lower() not in STOP]
    terms = [" ".join(re.findall(r"[A-Za-z0-9]+", p)) for p in phrases] + words
    return [t for t in terms if t]


def show(rows, k):
    out, per = [], {}
    for aid, sid, text, title, year in rows or []:  # at most two sentences per paper; skip table rows
        if text.count("\t") >= 4 or text.count("|") >= 4:
            continue
        if per.get(aid, 0) < 2:
            per[aid] = per.get(aid, 0) + 1
            out.append(f"- [{aid}:{sid}] {text[:350]}  [{(title or '')[:80]}, {year or ''}]")
    return out[:k]


SQL = ("select s.article_id, s.sid, s.text, d.title, d.year from sents s join docs d using(article_id) "
       "where sents match ? and s.article_id != ? {extra} order by rank limit ?")


def search_literature(dbs, article, query, k=8):
    terms, k = fts_terms(query), int(k)
    if not terms:
        return "empty query"
    big = dbs.get("all") or dbs["records"]
    rows = timed(big, SQL.format(extra=""), (" ".join(f'"{t}"' for t in terms), article, k * 6))
    out = show(rows, k)
    if len(out) < k and len(terms) > 1:  # too few papers have every term: rank by how many they have
        more = timed(dbs["records"], SQL.format(extra=""), (" OR ".join(f'"{t}"' for t in terms), article, k * 6))
        out += [x for x in show(more, k) if x not in out][:k - len(out)]
    return "\n".join(out) or ("query timed out; use fewer or rarer words" if rows is None else "no hits")


def search_task_papers(dbs, article, task, query, k=8):
    db = dbs.get("tasks")
    if db is None:
        return "the task-targeted corpus is not available"
    terms, k = fts_terms(query), int(k)
    if not terms:
        return "empty query"
    rows = timed(db, SQL.format(extra="and s.article_id in (select article_id from article_tasks where task = ?)"),
                 (" ".join(f'"{t}"' for t in terms), article, task, k * 6))
    if rows is not None and len(rows) < k and len(terms) > 1:
        rows += timed(db, SQL.format(extra="and s.article_id in (select article_id from article_tasks where task = ?)"),
                      (" OR ".join(f'"{t}"' for t in terms), article, task, k * 6)) or []
    return "\n".join(show(rows, k)) or ("query timed out" if rows is None else f"no hits among papers found for {task}")


def similar_contrasts(dbs, article, task, query="", k=12):
    """How the catalog's other papers' analyses on one inventory task were normalized (task-design-v4, noisy)."""
    db = dbs.get("contrasts")
    if db is None:
        return "the contrast table is not available"
    k = int(k)
    n = db.execute("select count(*), count(distinct article_id) from contrasts where task=? and article_id!=?", (task, article)).fetchone()
    if not n[0]:
        return f"no other analyses are normalized to {task}"
    axes = collections.Counter()
    for (m,) in db.execute("select manipulated from contrasts where task=? and article_id!=? and manipulated!=''", (task, article)):
        axes.update(m.split("|"))
    head = (f"{n[0]} analyses in {n[1]} other papers. Manipulated axes used: "
            + ", ".join(f"{a} ({c})" for a, c in axes.most_common(15)))
    if query.strip():
        terms = fts_terms(query)
        rows = timed(db, "select c.canonical, c.name, c.definition from contrasts_fts f join contrasts c on c.rowid=f.rowid "
                         "where contrasts_fts match ? and c.task=? and c.article_id!=? order by rank limit ?",
                     (" OR ".join(f'"{t}"' for t in terms), task, article, k)) if terms else []
        body = [f"- {c}  <- '{nm}': {(d or '')[:160]}" for c, nm, d in rows or []]
    else:
        body = [f"- {cnt} x {c}" for c, cnt in db.execute(
            "select canonical, count(*) n from contrasts where task=? and article_id!=? and canonical like '%>%' "
            "group by canonical order by n desc limit ?", (task, article, k))]
    return head + "\n" + ("\n".join(body) or "no matching analyses")


def task_details(query):
    q = query.strip()
    if q in INVENTORY:
        hits = [q]
    else:
        words = [w.lower() for w in re.findall(r"[A-Za-z0-9]+", q)]
        scored = []
        for tid, t in INVENTORY.items():
            blob = f"{tid} {t['name']} {t['definition']}".lower()
            score = sum(w in blob for w in words)
            if score:
                scored.append((-score, tid))
        hits = [tid for _, tid in sorted(scored)[:6]]
    return "\n".join(f"{tid} | {INVENTORY[tid]['name']} | family {INVENTORY[tid]['family']} | "
                     f"{INVENTORY[tid]['definition'][:500]}" for tid in hits) or "no inventory task matches"


LOCAL = json.loads((ROUND4 / "local_axes.json").read_text())


def axis_values(query):
    """A vocabulary axis's values, or the vocabulary and local axes whose name, values or definition share words
    with the query, best first: the model asks with the dimension's words, not the axis name."""
    q = query.strip().lower()
    q = ALIASES.get(q, q)
    if q in AXES:
        a = AXES[q]
        kind = "open" if a.get("open") else "closed"
        return f"{q} ({kind}): {', '.join(a.get('values') or []) or 'any well-formed value'}"
    words = {w for w in re.findall(r"[a-z0-9]+", q.replace("_", " ")) if len(w) > 2}
    scored = []
    for name, a in AXES.items():
        text = " ".join([name.replace("_", " "), " ".join(a.get("values") or []), a.get("definition", "")]).lower()
        n = sum(w in text for w in words)
        if n:
            kind = "open" if a.get("open") else "closed"
            scored.append((-n, 0, f"vocabulary {name} ({kind}): {', '.join(a.get('values') or []) or 'any value'}"
                                  + (f" -- {a['definition'][:120]}" if a.get("definition") else "")))
    for name, v in LOCAL.items():
        text = (name.replace("_", " ") + " " + " ".join(v.get("values", {}))).lower()
        n = sum(w in text for w in words)
        if n:
            scored.append((-n, 1, f"local {name}: {', '.join(list(v.get('values', {}))[:10])} "
                                  f"(tasks: {', '.join(list(v.get('tasks', {}))[:3])})"))
    hits = [x[2] for x in sorted(scored)[:10]]
    return "\n".join(hits) or f"no vocabulary or local axis shares a word with {query!r}"


def check(label, item):
    """Problems with a submitted label, as short sentences; empty when it can be accepted."""
    p = []
    if not isinstance(label, dict):
        return ["the label must be a JSON object"]
    for k in ("task", "family", "task_confidence", "factors", "context", "conditions"):
        if k not in label:
            p.append(f"missing field `{k}`")
    task = label.get("task")
    if task is not None and task not in INVENTORY:
        p.append(f"task {task!r} is not an inventory id (use task_details, or null)")
    elif task and label.get("family") not in (None, INVENTORY[task]["family"]):
        p.append(f"family of {task} is {INVENTORY[task]['family']}, not {label.get('family')!r}")
    want = [c["id"] for c in item.get("conditions") or []]
    got = [c.get("id") for c in label.get("conditions") or [] if isinstance(c, dict)]
    if sorted(want) != sorted(got):
        p.append(f"conditions must be exactly the input ids {want}; got {got}")
    factor_axes = {f.get("axis") for f in label.get("factors") or [] if isinstance(f, dict)}
    factor_axes |= {a.get("axis") for a in label.get("context") or [] if isinstance(a, dict)}
    local = {a.get("axis") for a in label.get("local_axes") or [] if isinstance(a, dict)}
    for f in label.get("factors") or []:
        if isinstance(f, dict) and not isinstance(f.get("levels"), dict):
            p.append(f"factor {f.get('axis')!r}: `levels` must map each level to one value")

    def value_ok(axis, value, where):
        if axis in ALIASES:
            p.append(f"{where}: axis {axis!r} is an alias; use {ALIASES[axis]!r}")
            return
        if axis not in AXES:
            if axis not in local:
                p.append(f"{where}: axis {axis!r} is not in the vocabulary; reuse a vocabulary or local axis, "
                         "or list it in `local_axes`")
            return
        a = AXES[axis]
        if not a.get("open") and value not in (a.get("values") or []) and not re.fullmatch(r"[0-9_]+[a-z_]*", str(value)):
            p.append(f"{where}: {value!r} is not a value of closed axis {axis!r} ({', '.join(a['values'])})")

    for f in label.get("factors") or []:
        if isinstance(f, dict) and isinstance(f.get("levels"), dict):
            for lev, v in f["levels"].items():
                value_ok(f.get("axis"), v, f"factor {f.get('axis')} level {lev!r}")
    sigs = {}
    for c in label.get("conditions") or []:
        if not isinstance(c, dict):
            continue
        seen = set()
        for a in c.get("atoms") or []:
            ax = a.get("axis") if isinstance(a, dict) else None
            if ax not in factor_axes and ax != "stimulus":
                p.append(f"condition {c.get('id')}: atom axis {ax!r} is not among the factors")
            if ax in seen and ax != "stimulus":
                p.append(f"condition {c.get('id')}: two values on axis {ax!r}")
            seen.add(ax)
        sig = (c.get("kind"), frozenset((a.get("axis"), str(a.get("value"))) for a in c.get("atoms") or [] if isinstance(a, dict)))
        if sig[1] and sig in sigs:
            p.append(f"conditions {sigs[sig]} and {c.get('id')} have the same kind and atoms; name the axis that tells them apart")
        sigs.setdefault(sig, c.get("id"))
        if c.get("kind") not in ("task_state", "rest", "fixation", "control_state", "implicit_baseline"):
            p.append(f"condition {c.get('id')}: bad kind {c.get('kind')!r}")
    return p


def chat(url, model, messages, tools, max_tokens, temperature):
    body = {"model": model, "messages": messages, "max_tokens": max_tokens, "temperature": temperature,
            "top_p": 0.95, "top_k": 20, "reasoning_effort": "medium",
            "chat_template_kwargs": {"enable_thinking": True}}  # the bake-off's Qwen3.8 recipe
    if tools:
        body["tools"] = [{"type": "function", "function": t} for t in tools]
    headers = {"Content-Type": "application/json"}
    if os.environ.get("QWEN_API_KEY_FILE"):  # a remote server (LS6) started with --api-key
        headers["Authorization"] = "Bearer " + Path(os.environ["QWEN_API_KEY_FILE"]).expanduser().read_text().strip()
    req = urllib.request.Request(f"{url}/chat/completions", data=json.dumps(body).encode(), headers=headers)
    with urllib.request.urlopen(req, timeout=900) as r:
        return json.load(r)


TOOL_RX = re.compile(r"<tool_call>\s*(\{.*?\})\s*</tool_call>", re.S)
XML_RX = re.compile(r"<function=([\w-]+)>(.*?)</function>", re.S)
PARAM_RX = re.compile(r"<parameter=([\w-]+)>\s*(.*?)\s*</parameter>", re.S)


def tool_calls_of(msg):
    """(name, args) pairs: the server's parsed tool_calls, else <tool_call> JSON or <function=> XML in the text."""
    calls = []
    for tc in msg.get("tool_calls") or []:
        try:
            calls.append((tc["function"]["name"], json.loads(tc["function"]["arguments"] or "{}"), tc.get("id")))
        except json.JSONDecodeError:
            calls.append((tc["function"]["name"], {"_bad": tc["function"]["arguments"]}, tc.get("id")))
    text = re.sub(r"<think>.*?(</think>|$)", "", msg.get("content") or "", flags=re.S)
    if not calls:
        for m in TOOL_RX.finditer(text):
            try:
                d = json.loads(m.group(1))
                calls.append((d.get("name"), d.get("arguments") or {}, None))
            except json.JSONDecodeError:
                calls.append(("_bad", {"_bad": m.group(1)[:200]}, None))
        for name, inner in XML_RX.findall(text):
            args = {}
            for k, v in PARAM_RX.findall(inner):
                try:
                    args[k] = json.loads(v)
                except json.JSONDecodeError:
                    args[k] = v
            calls.append((name, args, None))
    return calls


def packet_text(item):
    keep = {k: item.get(k) for k in ("item", "name", "paradigm", "description", "current_label", "conditions",
                                     "terms", "analyses", "excerpt")}
    return json.dumps(keep, ensure_ascii=False)


SYSTEM_TOOLS = """You are labelling one task from a neuroimaging paper, following the guide below. Unlike the
guide's batch setting, you get ONE task and you can read the paper and search the literature with tools.

How to work:
1. Read the packet. Note every condition whose name is a code, abbreviation or vague word, and what you would need
   to know to decide the task id, the factors and each condition's kind.
2. Use grep_paper / read_paper to find where the paper defines the conditions and the design. The excerpt is short
   and often misses the definitions. Use task_details to check candidate inventory tasks against their inclusion
   tests, and axis_values before inventing an axis. search_literature shows how other papers describe a paradigm.
3. search_task_papers searches only the papers found for one task; similar_contrasts shows the axis names other
   papers on the same task use: reuse one when it is the same dimension.
4. Make at most {max_calls} tool calls, then call submit with the label as one JSON object (no "item" or "guide"
   needed), plus "evidence": {{"<condition id>": [sentence ids from grep_paper/read_paper that define it]}}
   (an empty list when only the packet defines it). Fix any problems submit reports and submit again.

Inventory task ids (use task_details for definitions):
{inventory}

===== GUIDE =====
{guide}"""

SYSTEM_PLAIN = """You are labelling one task from a neuroimaging paper, following the guide below. Answer with the
label as one JSON object and nothing else.

Inventory task ids:
{inventory}

===== GUIDE =====
{guide}"""


def inventory_list():
    return "\n".join(f"{tid}: {t['name']}" for tid, t in INVENTORY.items())


def parse_label(text):
    text = re.sub(r"<think>.*?</think>", "", text or "", flags=re.S)
    i = text.find("{")
    if i < 0:
        return None
    try:
        return json.JSONDecoder(strict=False).raw_decode(text[i:])[0]  # first whole object; tabs in strings allowed
    except json.JSONDecodeError:
        return None


def run_item(item, args, dbs):
    paper = Paper(dbs["records"], item["article"])
    inv = inventory_list()
    trace = []
    if args.no_tools:
        msgs = [{"role": "system", "content": SYSTEM_PLAIN.format(inventory=inv, guide=GUIDE)},
                {"role": "user", "content": packet_text(item)}]
        r = chat(args.url, args.model, msgs, None, args.max_tokens, args.temperature)
        m = r["choices"][0]["message"]
        label = parse_label(m.get("content"))
        return label, r["choices"][0].get("finish_reason"), [{"usage": r.get("usage")}]
    msgs = [{"role": "system", "content": SYSTEM_TOOLS.format(max_calls=args.max_calls, inventory=inv, guide=GUIDE)},
            {"role": "user", "content": packet_text(item)}]
    calls, fixes, last_label = 0, 0, None
    for turn in range(args.max_calls + 6):
        tools = TOOLS if calls < args.max_calls else [t for t in TOOLS if t["name"] == "submit"]
        r = chat(args.url, args.model, msgs, tools, args.max_tokens, args.temperature)
        m = r["choices"][0]["message"]
        found = tool_calls_of(m)
        trace.append({"turn": turn, "usage": r.get("usage"), "calls": [(n, a) for n, a, _ in found],
                      "text": (m.get("content") or "")[-600:]})
        assistant = {"role": "assistant", "content": m.get("content") or ""}
        if m.get("tool_calls"):
            assistant["tool_calls"] = m["tool_calls"]
        msgs.append(assistant)
        if not found:
            label = parse_label(m.get("content"))
            if label is not None:  # answered in prose: treat as a submit
                found = [("submit", {"label": label}, None)]
            else:
                msgs.append({"role": "user", "content": "Call a tool, or call submit with the label."})
                continue
        for name, a, tcid in found:
            if name == "submit":
                label = a.get("label", a)
                if isinstance(label, str):
                    label = parse_label(label)
                last_label = label
                problems = check(label, item)
                if not problems or fixes >= 2:
                    return label, "submit" if not problems else "submit-with-problems", trace
                fixes += 1
                out = "Problems; fix them and submit again:\n- " + "\n- ".join(problems)
            else:
                calls += 1
                try:
                    out = {"grep_paper": lambda: paper.grep(a["pattern"], a.get("max_hits", 10)),
                           "read_paper": lambda: paper.read(a["sid"], a.get("before", 2), a.get("after", 8)),
                           "paper_outline": paper.outline,
                           "search_literature": lambda: search_literature(dbs, item["article"], a["query"], a.get("k", 8)),
                           "similar_contrasts": lambda: similar_contrasts(dbs, item["article"], a["task"], a.get("query", ""), a.get("k", 12)),
                           "search_task_papers": lambda: search_task_papers(dbs, item["article"], a["task"], a["query"], a.get("k", 8)),
                           "task_details": lambda: task_details(a["query"]),
                           "axis_values": lambda: axis_values(a["query"])}[name]()
                except KeyError as e:
                    out = f"unknown tool or missing argument: {e}"
                except Exception as e:  # noqa: BLE001 - report to the model, keep going
                    out = f"tool error: {e}"
                if calls >= args.max_calls:
                    out += f"\n\n(You have used {calls} tool calls: submit now.)"
            trace[-1].setdefault("results", []).append(out[:300])
            if tcid:
                msgs.append({"role": "tool", "content": out[:6000], "tool_call_id": tcid})
            else:  # the server did not parse the call: answer in the chat template's own wrapper
                msgs.append({"role": "user", "content": f"<tool_response>\n{out[:6000]}\n</tool_response>"})
    return last_label, "out-of-turns", trace


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("items")
    ap.add_argument("out")
    ap.add_argument("--url", default="http://localhost:8460/v1")
    ap.add_argument("--model", required=True)
    ap.add_argument("--no-tools", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--max-calls", type=int, default=10)
    ap.add_argument("--max-tokens", type=int, default=6000)
    ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    local = threading.local()

    def get_db():  # one read-only connection per worker thread
        if not hasattr(local, "dbs"):
            local.dbs = {"records": connect(INDEX, "", ""),
                         "all": connect(ALL, "build_all.log", "done"),
                         "tasks": connect(TASKS, "build_tasks.log", "TASKS INDEX DONE"),
                         "contrasts": connect(CONTRASTS, "", "")}
        return local.dbs

    items =[json.loads(line) for line in open(args.items) if line.strip()]
    items = items[:args.limit] if args.limit else items
    done = set()
    if Path(args.out).exists():
        done = {json.loads(line)["item"] for line in open(args.out)}
    todo = [it for it in items if it["item"] not in done]

    def one(item):
        t0 = time.time()
        try:
            label, finish, trace = run_item(item, args, get_db())
        except Exception as e:  # noqa: BLE001 - one item's failure does not stop the run
            label, finish, trace = None, f"error: {e}", []
        return item, label, finish, trace, time.time() - t0

    with open(args.out, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for item, label, finish, trace, secs in pool.map(one, todo):
            f.write(json.dumps({"id": f"{item['article']}:{item['task']}", "item": item["item"], "finish": finish,
                                "pred": json.dumps(label, ensure_ascii=False) if label else "",
                                "seconds": round(secs, 1), "trace": trace}, ensure_ascii=False) + "\n")
            f.flush()
            print(item["item"], finish, f"{secs:.0f}s", flush=True)


if __name__ == "__main__":
    main()
