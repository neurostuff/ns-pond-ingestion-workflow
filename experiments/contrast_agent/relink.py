"""Re-link record analyses whose coordinate sets are not in the paper's current parse (H14).

    python -I relink.py PACKETS.jsonl OUT.jsonl

A record that read an older parse names set keys the current parse no longer has. Its evidence still quotes the
rows it read, coordinates included. Every three consecutive numbers in a quote are a candidate point (as the atlas's
peak_owners reads them); each current-parse set is scored by how many of its points the analysis's quotes contain.
A set is proposed when the quotes cover at least half its points and no other set ties it.
"""
import gzip, json, re, sqlite3, sys
from pathlib import Path

C = "/data/alejandro/projects/ns-pond/catalog"
DATA = Path("/data/alejandro/projects/ns-pond/data")
NUM = re.compile(r"[-−–]?\d+(?:\.\d+)?")


def triples(text):
    xs = [float(x.replace("−", "-").replace("–", "-")) for x in NUM.findall(text or "")]
    return {tuple(xs[i:i + 3]) for i in range(len(xs) - 2)}


def spans(obj):
    """Every evidence span text under obj."""
    if isinstance(obj, dict):
        if isinstance(obj.get("text"), str) and "start_char" in obj:
            yield obj["text"]
        for v in obj.values():
            yield from spans(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from spans(v)


def record_of(cat, art):
    h = cat.execute("select blob from artifacts where article_id=? and stage='normalize' and status='ok'", (art,)).fetchone()
    r = json.load(gzip.open(f"{C}/blobs/{h[0][:2]}/{h[0]}.json.gz"))
    return r.get("study", r) if "tasks" not in r else r


def main(packets, out):
    cat = sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)
    stale = [p for p in map(json.loads, open(packets))
             if p["coordinate_sets"] and not any(c.get("in_current_parse") for c in p["coordinate_sets"])]
    n_ok = 0
    with open(out, "w") as f:
        for p in stale:
            r = record_of(cat, p["article"])
            pf = DATA / str(p["base_study_id"]) / "parse" / "coordinate_parse.json"
            parse = json.loads(pf.read_text()).get("analyses") or [] if pf.exists() else []
            mine = [c for c in r.get("coordinate_sets") or [] if c.get("analysis") == p["analysis"]]
            a = next((x for x in r.get("analyses") or [] if x["local_id"] == p["analysis"]), {})
            quoted = set().union(*(triples(t) for t in spans(mine)), set()) | set().union(*(triples(t) for t in spans(a)), set())
            scored = []
            for s in parse:
                pts = {tuple(float(v) for v in (q.get("coordinates") or [])) for q in s.get("points") or []}
                if pts:
                    hit = len(pts & quoted)
                    scored.append((hit / len(pts), hit, len(pts), s.get("key"), s.get("name"), s.get("table_id")))
            scored.sort(reverse=True)
            best = scored[0] if scored else None
            tie = len(scored) > 1 and scored[1][:2] == scored[0][:2]
            ok = bool(best and best[0] >= 0.5 and best[1] >= 1 and not tie)
            n_ok += ok
            row = {"article": p["article"], "analysis": p["analysis"], "name": p["name"],
                   "old_keys": [c["key"] for c in p["coordinate_sets"]], "quoted_points": len(quoted),
                   "proposal": {"key": best[3], "name": best[4], "table_id": best[5], "covered": f"{best[1]}/{best[2]}"}
                   if ok else None,
                   "top": [{"key": s[3], "name": s[4], "covered": f"{s[1]}/{s[2]}"} for s in scored[:3]]}
            f.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"{len(stale)} stale analyses; {n_ok} re-linked to one current set")


if __name__ == "__main__":
    main(*sys.argv[1:3])
