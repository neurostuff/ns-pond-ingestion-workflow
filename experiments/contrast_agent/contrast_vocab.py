"""Per task, the comparisons the catalog's contrasts make: the raw material for a standard contrast vocabulary.

    python -I contrast_vocab.py CONTRASTS.sqlite OUT.json [TASK ...]

Each analysis's canonical text (identity.canonical_of) is parsed into a signature: per manipulated axis, the
target and baseline values, or the baseline type when one side is a bare baseline. Per task: signature counts,
inverse pairs (axis A > B against B > A), and rename candidates (the same value split under different axis names;
same_facet when facet_test puts both axes in one facet).
"""
import collections
import json
import re
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from facet_test import facet  # noqa: E402

SIDE = re.compile(r"^(.*?) > (.*)$")


def side_atoms(text):
    """'a=x+y; b=z' -> {a: (x, y), b: (z,)}; a bare word (task, rest, implicit...) -> None."""
    if "=" not in text:
        return None
    out = {}
    for part in text.split("; "):
        if "=" in part:
            a, v = part.split("=", 1)
            out[a.strip()] = tuple(sorted(v.split("+")))
    return out


def signature(canonical):
    """A hashable comparison: ('cmp', ((axis, target, baseline), ...)) or ('base', target atoms, baseline word),
    or ('kind', the said text) for kinds without two condition sides."""
    said = canonical.split(": ", 1)[1] if ": " in canonical else canonical
    said = re.sub(r" \[[^\]]*\]$", "", said)
    if " x (" in said or said.startswith("("):
        parts = re.findall(r"\(([^()]*)\)", said)
        return ("crossed", tuple(parts))
    m = SIDE.match(said)
    if not m:
        return ("kind", said)
    t, b = side_atoms(m.group(1)), side_atoms(m.group(2))
    if t is None and b is None:
        return ("kind", said)
    if b is None:
        return ("base", tuple(sorted(t.items())), m.group(2))
    if t is None:
        return ("base-reversed", m.group(1), tuple(sorted(b.items())))
    axes = sorted(set(t) | set(b))
    return ("cmp", tuple((a, t.get(a, ()), b.get(a, ())) for a in axes))


def pooling_signature(canonical, ignored=frozenset()):
    """(signature, group): the comparison pooling matches on. A group x condition contrast is an interaction (the
    contrast differs between groups), not the contrast itself, so it pools as its own unit, "group difference in
    [the condition comparison]", with the group pair returned as an attribute. Axes the task's vocabulary
    ignores (material, response) are dropped from a comparison that keeps another axis."""
    def drop(sig):
        if sig[0] == "cmp" and ignored:
            keep = tuple(x for x in sig[1] if x[0] not in ignored)
            return ("cmp", keep) if keep else sig
        return sig
    s, group = signature(canonical), None
    if s[0] == "crossed" and len(s[1]) == 2 and "=" not in s[1][0] and ("=" in s[1][1] or s[1][1].startswith("task")):
        label = canonical.split(": ", 1)[0]
        return ("group_x", drop(signature(f"{label}: {s[1][1]}"))), s[1][0]
    return drop(s), group


def render(sig):
    if sig[0] == "group_x":
        return f"group difference in [{render(sig[1])}]"
    if sig[0] == "cmp":
        return "; ".join(f"{a}: {'+'.join(t) or '-'} > {'+'.join(b) or '-'}" for a, t, b in sig[1])
    if sig[0] == "base":
        return "; ".join(f"{a}={'+'.join(v)}" for a, v in sig[1]) + f" > {sig[2]}"
    if sig[0] == "base-reversed":
        return f"{sig[1]} > " + "; ".join(f"{a}={'+'.join(v)}" for a, v in sig[2])
    return " x ".join(sig[1]) if sig[0] == "crossed" else sig[1]


def inverse(sig):
    return ("cmp", tuple((a, b, t) for a, t, b in sig[1])) if sig[0] == "cmp" else None


def per_task(db, task):
    rows = db.execute("select canonical, name, article_id from contrasts where task=? and canonical is not null", (task,)).fetchall()
    sigs, names, papers = collections.Counter(), collections.defaultdict(list), collections.defaultdict(set)
    for canon, name, art in rows:
        s = signature(canon)
        sigs[s] += 1
        papers[s].add(art)
        if len(names[s]) < 5:
            names[s].append(name)
    cmp = [s for s in sigs if s[0] == "cmp" and len(s[1]) == 1]
    inv = []
    for s in cmp:
        r = inverse(s)
        if r in sigs and render(s) < render(r):
            inv.append({"a": render(s), "n_a": sigs[s], "b": render(r), "n_b": sigs[r]})
    by_values = collections.defaultdict(list)   # one-axis comparisons by their value pattern
    for s in cmp:
        a, t, b = s[1][0]
        by_values[(t, b)].append((a, sigs[s]))
    renames = []
    for (t, b), axes in by_values.items():
        if len({a for a, _ in axes}) > 1:
            facets = {facet(a, True) for a, _ in axes}
            renames.append({"values": f"{'+'.join(t)} > {'+'.join(b)}", "axes": sorted(axes, key=lambda x: -x[1]),
                            "same_facet": len(facets) == 1})
    top = [{"signature": render(s), "form": s[0], "n": n, "papers": len(papers[s]), "names": names[s]}
           for s, n in sigs.most_common(40)]
    return {"task": task, "analyses": len(rows), "signatures": len(sigs),
            "covered_by_top_10": round(sum(n for _, n in sigs.most_common(10)) / max(len(rows), 1), 3),
            "singletons": sum(1 for n in sigs.values() if n == 1), "top": top,
            "inverse_pairs": sorted(inv, key=lambda x: -(x["n_a"] + x["n_b"]))[:20],
            "rename_candidates": sorted(renames, key=lambda x: -sum(n for _, n in x["axes"]))[:20]}


def main():
    db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
    tasks = sys.argv[3:] or [t for (t,) in db.execute(
        "select task from contrasts where task is not null group by task order by count(*) desc")]
    out = [per_task(db, t) for t in tasks]
    json.dump(out, open(sys.argv[2], "w"), indent=1, ensure_ascii=False)
    for x in out[:12]:
        print(f"{x['task']}: {x['analyses']} analyses, {x['signatures']} signatures, "
              f"top 10 cover {x['covered_by_top_10']:.0%}, {x['singletons']} singletons, "
              f"{len(x['inverse_pairs'])} inverse pairs, {len(x['rename_candidates'])} rename candidates")


if __name__ == "__main__":
    main()
