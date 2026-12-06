"""Print the sentences a dossier note's claims cite, for spot checks.

usage: show_refs.py NOTES.jsonl N [seed]
"""
import json, random, sys
sys.path.insert(0, "src")
import agent as A
from agent import connect, sentence_of

notes = [json.loads(l) for l in open(sys.argv[1])]
n = int(sys.argv[2]); seed = int(sys.argv[3]) if len(sys.argv) > 3 else 20261206
claims = [(d["sid"], d["signature"], c) for d in notes if d.get("note") for c in d["note"].get("claims", [])]
random.Random(seed).shuffle(claims)
dbs = [connect(A.INDEX, "", ""), connect(A.ALL, "", "")]
for sid, sig, c in claims[:n]:
    print(f"=== {sid} {sig}\nCLAIM: {c['claim']}")
    for r in c["refs"][:4]:
        a, _, s = r.partition(":")
        try:
            t = next((x for x in (sentence_of(d, a, int(s)) for d in dbs) if x), None)
        except Exception as e:
            t = f"<{e}>"
        print(f"  [{r}] {(t or '<missing>')[:400]}")
    print()
