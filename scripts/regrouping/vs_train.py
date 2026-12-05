"""Grouping agreement of v23's answer and the record's correction with v23's own curated training label."""
import json, itertools, collections, sys
D="/data2/james/hf-release-v23/dataset/"
train={}
for f in ["curated.jsonl","real_positive.jsonl"]:
    for l in open(D+f):
        r=json.loads(l); train[(r["article_id"], r["table_id"])]=r["target_json"]
trusted={(json.loads(l)["article_id"],json.loads(l)["table_id"]) for l in open("candidates/trusted.jsonl")}
def groups(t):
    t=json.loads(t); out=collections.defaultdict(set)
    for i,a in enumerate(t["analyses"]):
        for p in a["points"]: out[tuple(round(float(v)) for v in p[:3])].add(i)
    return out
def pairs(g, keys):
    s=set()
    for a,b in itertools.combinations(sorted(keys),2):
        if g[a]&g[b]: s.add((a,b))
    return s
def f1(pred, gold):
    if not pred and not gold: return 1.0
    tp=len(pred&gold); 
    if tp==0: return 0.0
    p=tp/len(pred); r=tp/len(gold); return 2*p*r/(p+r)
res=collections.defaultdict(list)
for f in ["split","merge","both"]:
    for l in open(f"candidates/{f}.jsonl"):
        r=json.loads(l); k=(r["article_id"],r["table_id"])
        if k not in train: continue
        gt=groups(train[k]); gb=groups(r["regroup"]["before_json"]); gc=groups(r["target_json"])
        keys=set(gt)&set(gb)&set(gc)
        if len(keys)<2: continue
        P=pairs(gt,keys); fb=f1(pairs(gb,keys),P); fc=f1(pairs(gc,keys),P)
        for tag in [f, f+(" trusted" if k in trusted else " untrusted")]:
            res[tag].append((fb,fc))
for tag,v in sorted(res.items()):
    n=len(v); better=sum(c>b+1e-9 for b,c in v); worse=sum(c<b-1e-9 for b,c in v)
    print(f"{tag:20s} n={n:4d} v23 pairF1={sum(b for b,_ in v)/n:.3f} record={sum(c for _,c in v)/n:.3f}  record better {better} worse {worse} same {n-better-worse}")
