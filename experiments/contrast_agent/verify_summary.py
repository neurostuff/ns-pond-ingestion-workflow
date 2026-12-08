"""Summarize a verifier run: verdicts, why wrong (by keyword), and how wrong verdicts fall in the atlas type."""
import json, collections, re, sys, random
sys.path.insert(0, "src")
import atlas_vocab as AV
out, task = sys.argv[1], sys.argv[2]
rows = [json.loads(l) for l in open(out)]
arts = AV.art_map()
key = {(arts.get(x["paper"]), x["record_analysis"]): x["neurostore_analysis"] for x in AV.identities()}
typ = {x["neurostore_analysis"]: x.get("type") for x in map(json.loads, open(f"runs/atlas-vocab/assigned-{task}.jsonl"))}
V = collections.Counter(); why = collections.Counter(); field = collections.Counter(); ex = collections.defaultdict(list)
CATS = [("other task", None),
        ("connectivity", r"PPI|connectiv|Granger|DCM|psychophysiolog"),
        ("group difference", r"between-group|group difference|independent-sample|two-sample|patients? (vs|versus|>|<)|controls? (vs|versus|>|<)"),
        ("time or treatment", r"session|pre-?treatment|post-?treatment|week|longitudinal|follow-up|pre >|post >|over time"),
        ("correlation with a measure", r"regress|covari|correlat|parametric|modulat"),
        ("against baseline or rest", r"baseline|fixation|rest\b|implicit"),
        ("other phase or condition", r"phase|outcome|anticipat|feedback|cue|encoding|retrieval"),
        ("interaction or mask", r"interaction|mask|conjunction|difference of|x ")]
for r in rows:
    a = r.get("answer") or {}
    v = a.get("verdict"); V[v] += 1
    for k in ("task", "sides", "direction", "coordinates", "scope"):
        x = str(a.get(k) or "")
        if x.lower().startswith("no") and x != "no_coordinates":
            field[k] += 1
    if v != "wrong":
        continue
    w = f"{a.get('sides')} {a.get('direction')} {a.get('why')}"
    k = "other task" if not str(a.get("task")).startswith("yes") else \
        next((c for c, p in CATS[1:] if re.search(p, w, re.I)), "other")
    why[k] += 1; ex[k].append(str(a.get("sides") if str(a.get("sides")).startswith("no") else a.get("why"))[:220])
cross = collections.Counter()
for r in rows:
    ns = key.get((r["article"], r["analysis"]))
    cross[((r.get("answer") or {}).get("verdict"), "in atlas" if ns else "not in atlas")] += 1
print(out, len(rows), "analyses", len({r["article"] for r in rows}), "papers")
print(" verdicts", dict(V)); print(" fields answered no", dict(field)); print(" wrong by reason", dict(why.most_common()))
print(" by atlas", dict(cross))
random.seed(7)
for k, xs in why.most_common():
    for e in random.sample(ex[k], min(2, len(ex[k]))):
        print(f"   [{k}] {e}")
