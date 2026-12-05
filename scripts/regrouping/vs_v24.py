"""Overlap of the record-regroup candidates with the v24build rows and v24_to_fix list."""
import json, itertools, collections
V="/data2/james/coordinate-fixes-20261117/v24build/"
mine=[json.loads(l) for l in open("candidate-set/record_regroup.jsonl")]
held=[json.loads(l) for l in open("candidate-set/held_out.jsonl")]
def groups(t):
    out=collections.defaultdict(set)
    for i,a in enumerate(json.loads(t)["analyses"]):
        for p in a["points"]: out[tuple(round(float(v)) for v in p[:3])].add(i)
    return out
def pairs(g,keys):
    return {(a,b) for a,b in itertools.combinations(sorted(keys),2) if g[a]&g[b]}
by_ser={r["table_serialised"]:r for r in mine}
by_key={(r["article_id"],r["table_id"]):r for r in mine}
for f in ["column_groups_real","synth_group_pairs","most_likely_judged"]:
    try: ids=[json.loads(l) for l in open(V+f+".ids.jsonl")]
    except FileNotFoundError: ids=None
    rows=[json.loads(l) for l in open(V+f+".jsonl")]
    hit=[]
    for i,r in enumerate(rows):
        k=(ids[i]["base_study"],ids[i]["table_id"]) if ids and "base_study" in ids[i] else (r["article_id"],r["table_id"])
        m=by_key.get(k) or by_ser.get(r["table_serialised"])
        if m: hit.append((r,m))
    agree=0
    for r,m in hit:
        gr,gm=groups(r["target_json"]),groups(m["target_json"]); keys=set(gr)&set(gm)
        agree+= pairs(gr,keys)==pairs(gm,keys)
    print(f, len(rows), "overlap", len(hit), "same grouping", agree)
    for r,m in hit[:3]:
        print("   ", m["article_id"], m["table_id"], r.get("origin"), [a["name"][:40] for a in json.loads(r["target_json"])["analyses"]][:4], "| mine", [a["name"][:40] for a in json.loads(m["target_json"])["analyses"]][:4])
fix=[json.loads(l) for l in open("/data2/james/table-misreads-20261124/v24_to_fix.jsonl")]
ids={x.get("id") or f"{x.get('article_id')}/{x.get('table_id')}" for x in fix}
print("v24_to_fix", len(fix), "overlap", sum(f"{r['article_id']}/{r['table_id']}" in ids for r in mine))
import sys
if len(sys.argv) > 1:
    ids=[json.loads(l) for l in open(V+"column_groups_real.ids.jsonl")]
    rows=[json.loads(l) for l in open(V+"column_groups_real.jsonl")]
    with open("out/v24_conflicts.jsonl","w") as f:
        for i,r in enumerate(rows):
            m=by_key.get((ids[i]["base_study"],ids[i]["table_id"])) or by_ser.get(r["table_serialised"])
            if m: f.write(json.dumps({"article_id":m["article_id"],"table_id":m["table_id"],"v24_origin":r["origin"],"v24_target":r["target_json"],"record_target":m["target_json"],"table_serialised":m["table_serialised"],"caption":m["caption"]})+"\n")
