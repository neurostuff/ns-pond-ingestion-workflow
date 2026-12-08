"""Qwen3.8 adjudicates between the table model's grouping and the record's regrouping (H15).

    python -I adjudicate.py build OUT_CASES.jsonl                 # the 88 judged cases of PR #286, blind A/B
    python -I adjudicate.py run CASES.jsonl OUT.jsonl --model M --url U
    python -I adjudicate.py score CASES.jsonl OUT.jsonl

Each case is one results table from record-regrouping-20261204: the table, its caption, two groupings of the rows
involved (the table model's and the record's, in random order) and the paper text the judges read. Qwen reads the
paper with grep and read tools, applies FIX_BRIEF's table rules, and answers A, B or neither (with its own grouping).
Gold: the Claude judges' verdicts (design: table_model_right_by_rules / proposal_right_by_rules; validation: A_right /
B_right). Baseline: PR #286's trust rules alone (take the record's fix when select_trusted passes it, else the table
model's grouping).
"""
import argparse, json, random, re, sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
import pool_agent as P  # noqa: E402

RG = Path("/data2/james/record-regrouping-20261204")
RULES = Path("/data2/james/coordinate-fixes-20261117/v23build/FIX_BRIEF.md")


def rules_text():
    s = RULES.read_text()
    i = s.index("## Rules")
    j = s.find("\n## ", i + 5)
    return s[i:j if j > 0 else None].strip()


def set_lines(md):
    """Table-model sets listed in a design packet: {key: (name, rows)}."""
    out = {}
    for k, name, rows in re.findall(r'^- `(analysis#[0-9a-f]+)` "(.*)": rows \[([0-9, ]*)\]', md, re.M):
        out[k] = (name, [int(x) for x in rows.split(",") if x.strip()])
    return out


def build(out_path):
    rng = random.Random(20261206)
    trusted = {(r["article_id"], r["table_id"]) for r in map(json.loads, open(RG / "candidates/trusted.jsonl"))}
    cases = []
    for c in json.load(open(RG / "out/packets/index.json")):
        name = c["case"]
        md = (RG / f"out/packets/{name}.md").read_text()
        pk = json.load(open(RG / f"out/packets/{name}.json"))
        gold = json.load(open(RG / f"out/judged-design/{name}.json"))
        cl = pk["classified"]
        keys = cl.get("keys") or [cl["key"]]
        sets = set_lines(md)
        table_model = [{"name": sets[k][0], "rows": sets[k][1]} for k in keys if k in sets]
        record = pk["proposal"]
        head = md.split("Coordinate sets the table model made")[0].rstrip()
        sides = [("table_model", table_model), ("record", record)]
        rng.shuffle(sides)
        body = head + "\n\n" + "\n\n".join(
            f"## Answer {lab}\n\n" + "\n".join(f'- "{g["name"]}": rows {g["rows"]}' for g in grp)
            for lab, (_, grp) in zip("AB", sides))
        right = {"table_model": gold["table_model_right_by_rules"], "record": gold["proposal_right_by_rules"]}
        cases.append({"case": name, "set": "design", "stratum": c["stratum"], "article": c["article_id"],
                      "packet": body, "txt": str(RG / f"out/packets/{name}.txt"),
                      "answers": {lab: src for lab, (src, _) in zip("AB", sides)}, "right": right,
                      "rules_grouping": gold["rules_grouping"], "pattern": gold["pattern"],
                      "trusted": (c["article_id"], cl.get("table_id")) in trusted})
    for c in json.load(open(RG / "out/valpackets/index.json")):
        name = c["case"]
        md = (RG / f"out/valpackets/{name}.md").read_text()
        pk = json.load(open(RG / f"out/valpackets/{name}.json"))
        gold = json.load(open(RG / f"out/judged-validation/{name}.json"))
        ans = eval(pk["answers"]) if isinstance(pk["answers"], str) else pk["answers"]  # noqa: S307 - our own file
        src = {lab: ("record" if v == "correction" else "table_model") for lab, v in ans.items()}
        right = {src[lab]: gold[f"{lab}_right"] for lab in "AB"}
        body = md.replace("see FIX_BRIEF.md for", "notation:")
        cases.append({"case": name, "set": "validation", "stratum": pk["stratum"], "article": c["article_id"],
                      "packet": body, "txt": str(RG / f"out/valpackets/{name}.txt"), "answers": src, "right": right,
                      "rules_grouping": None, "pattern": None, "trusted": True})
    with open(out_path, "w") as f:
        for c in cases:
            f.write(json.dumps(c, ensure_ascii=False) + "\n")
    print(len(cases), "cases;", sum(c["trusted"] for c in cases), "pass the trust rules")


SYSTEM = """You settle how the coordinate rows of one neuroimaging results table group into analyses. Two automated
readers disagree: Answer A and Answer B group the rows differently. One read the table alone, the other the whole
paper; either can be wrong, and both can be.

What an analysis is: one statistical result the authors computed and report as its own finding -- one contrast,
group comparison, seed map, test or direction, usually one thresholded statistical map. Its peaks are all the
coordinate rows that map produced, however the table lays them out. Why it matters: each analysis becomes one
contrast in a meta-analysis database. Splitting one result into several turns one experiment into several fake
ones with a few peaks each; merging two results mixes different effects under one name. Both are errors of the
same size.

How to decide. First, from the caption, footer, methods and results text, work out which results this table
reports: what statistical maps were computed, and which of them these rows come from. Then group the rows to
match those results. Table layout is evidence, not the definition: row groups, spanned cells and columns whose
value changes often mark separate results (a "Contrast", "Group", "Seed" or "Direction" column), but they also
sort the peaks of one result (cluster numbers, lobes, regions, hemispheres, peak vs subpeak, threshold tiers).
For every split you make, ask whether the authors computed these as separate tests; for every merge, whether
they are one test. The rules below are the project's guidance for the usual cases; apply them with that question
in mind, not as a mechanical trigger.

{rules}

Notation in the table: `|` separates cells; `#` marks header rows, `<N:` a row group spanning N rows, `^N:` a cell
spanning N rows, `~` a continued cell.

Answer "A" or "B" when that grouping matches the results the paper reports for the rows involved (names may be
worded differently; judge which rows go together and how many analyses). Answer "neither" when both are wrong,
and give the right grouping. At most {max_calls} tool calls. Submit
{{"results": [{{"result": "<the result, in the paper's words>", "quote": "<exact text that defines or reports
it>"}}], "choice": "A" | "B" | "neither", "grouping": [{{"name": "<printed words>", "rows": [<row numbers>]}}] (only
for neither), "why": "<one or two sentences>", "quotes": ["<exact text from the table, caption or paper>", ...]}}.
`results` lists the distinct results these rows belong to, one entry per analysis in your answer. Quotes are
checked verbatim against the packet and the paper text."""


def answer_counts(packet):
    """How many analyses each answer in a packet lists."""
    out = {}
    for lab in "AB":
        m = re.search(rf"^## Answer {lab}\n(.*?)(?=^## |\Z)", packet, re.M | re.S)
        out[lab] = len(re.findall(r"^- ", m.group(1), re.M)) if m else None
    return out


class TextPaper:
    """The paper text the judges read, one line per entry."""
    def __init__(self, path):
        self.lines = [l for l in Path(path).read_text(errors="replace").splitlines()]

    def grep(self, pattern, max_hits=12):
        try:
            rx = re.compile(pattern, re.I)
        except re.error as e:
            return f"bad regex: {e}"
        hits = [f"[{i}] {l[:500]}" for i, l in enumerate(self.lines) if rx.search(l)]
        more = f"\n... {len(hits) - max_hits} more hits" if len(hits) > max_hits else ""
        return ("\n".join(hits[:max_hits]) + more) if hits else "no hits"

    def read(self, line, before=3, after=12):
        i = int(line)
        lo, hi = max(0, i - int(before)), min(len(self.lines), i + int(after) + 1)
        return "\n".join(f"[{j}] {self.lines[j][:1500]}" for j in range(lo, hi)) or "no such line"


def norm(s):
    return re.sub(r"\s+", " ", str(s)).strip().lower()


def item(c, args):
    paper = TextPaper(c["txt"])
    hay = norm(c["packet"] + "\n" + "\n".join(paper.lines))
    counts = answer_counts(c["packet"])
    tools = [P.tool("grep_paper", "Regex search (case-insensitive) over the paper text; returns [line] text.",
                    {"pattern": {"type": "string"}, "max_hits": {"type": "integer"}}, ["pattern"]),
             P.tool("read_paper", "Read the paper text around a line number.",
                    {"line": {"type": "integer"}, "before": {"type": "integer"}, "after": {"type": "integer"}},
                    ["line"]),
             P.tool("submit", "Submit the decision.", {"answer": {"type": "object"}}, ["answer"])]
    handlers = {"grep_paper": lambda a: paper.grep(a["pattern"], a.get("max_hits", 12)),
                "read_paper": lambda a: paper.read(a["line"], a.get("before", 3), a.get("after", 12))}

    def check(ans):
        if not isinstance(ans, dict) or ans.get("choice") not in ("A", "B", "neither"):
            return ['submit {"choice": "A" | "B" | "neither", "grouping", "why", "quotes"}']
        probs = []
        if ans["choice"] == "neither" and not ans.get("grouping"):
            probs.append("choice neither needs the grouping the rules require")
        res = ans.get("results")
        if not isinstance(res, list) or not res:
            probs.append("list the distinct results these rows belong to in `results`, each with a quote")
            return probs
        quotes = list(ans.get("quotes") or []) + [r.get("quote") for r in res if isinstance(r, dict) and r.get("quote")]
        bad = [q for q in quotes if norm(q) not in hay]
        if bad:
            probs.append(f"these quotes are not verbatim in the packet or paper: {bad[:3]}")
        n = len(ans.get("grouping") or []) if ans["choice"] == "neither" else counts.get(ans["choice"])
        if n is not None and n != len(res):
            probs.append(f"you list {len(res)} results but your answer has {n} analyses; one analysis per result: "
                         "reconcile them (change the results or the choice)")
        return probs
    system = SYSTEM.format(rules=rules_text(), max_calls=args.max_calls)
    ans, finish, trace = P.run(system, c["packet"][:30000], tools, handlers, check, args, args.max_calls)
    return {"case": c["case"], "finish": finish, "answer": ans, "trace": trace}


def partition(groups):
    return sorted(tuple(sorted(set(g["rows"]))) for g in groups or [])


def score(cases_path, out_path):
    cases = {c["case"]: c for c in map(json.loads, open(cases_path))}
    got = {r["case"]: r.get("answer") or {} for r in map(json.loads, open(out_path))}
    tally = {}
    rows = []
    for name, c in cases.items():
        if name not in got:
            continue
        right = {k: v == "yes" for k, v in c["right"].items()}
        best = {"table_model", "record"} & {k for k, v in right.items() if v} or {"neither"}
        ch = got[name].get("choice")
        pick = c["answers"].get(ch, "neither") if ch in ("A", "B") else "neither"
        rule = "record" if c["trusted"] else "table_model"
        ok_q = pick in best
        loose = {k for k, v in c["right"].items() if v in ("yes", "partly")} or {"neither"}
        if pick == "neither" and c["rules_grouping"] and got[name].get("grouping"):
            ok_g = partition(got[name]["grouping"]) == partition(c["rules_grouping"])
        else:
            ok_g = None
        for key in (c["set"], "all"):
            t = tally.setdefault(key, {"n": 0, "qwen": 0, "rules": 0, "both_wrong_gold": 0, "qwen_neither": 0,
                                       "neither_grouping_exact": 0, "qwen_lenient": 0, "rules_lenient": 0})
            t["qwen_lenient"] += pick in loose; t["rules_lenient"] += rule in loose
            t["n"] += 1; t["qwen"] += ok_q; t["rules"] += rule in best
            t["both_wrong_gold"] += best == {"neither"}; t["qwen_neither"] += pick == "neither"
            t["neither_grouping_exact"] += bool(ok_g)
        rows.append((name, sorted(best), pick, rule))
    for k, t in tally.items():
        print(k, t)
    for r in rows:
        if r[2] not in r[1]:
            print("  qwen wrong:", r)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("mode", choices=["build", "run", "score"])
    ap.add_argument("a")
    ap.add_argument("b", nargs="?")
    ap.add_argument("--url", default="http://localhost:8460/v1")
    ap.add_argument("--model", default="qwen38-27b-agent")
    ap.add_argument("--max-calls", type=int, default=8)
    ap.add_argument("--max-tokens", type=int, default=8000)
    ap.add_argument("--temperature", type=float, default=1.0)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    if args.mode == "build":
        return build(args.a)
    if args.mode == "score":
        return score(args.a, args.b)
    cases = [json.loads(l) for l in open(args.a)]
    done = {json.loads(l)["case"] for l in open(args.b)} if Path(args.b).exists() else set()
    todo = [c for c in cases if c["case"] not in done]
    with open(args.b, "a") as f, ThreadPoolExecutor(args.workers) as pool:
        for r in pool.map(lambda c: item(c, args), todo):
            f.write(json.dumps(r, ensure_ascii=False) + "\n"); f.flush()
            print(r["case"], (r["answer"] or {}).get("choice"), r["finish"], flush=True)


if __name__ == "__main__":
    main()
