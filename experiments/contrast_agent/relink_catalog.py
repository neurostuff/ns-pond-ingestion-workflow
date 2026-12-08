"""Catalog-wide stale-link census and re-link (H14): every normalized record, every analysis whose coordinate sets
are all missing from the paper's current parse, re-linked by quoted coordinates as relink.py does.

    nice python -I relink_catalog.py OUT.jsonl
"""
import collections, gzip, json, sqlite3, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from relink import C, DATA, triples, spans  # noqa: E402


def main(out):
    cat = sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)
    base = {a: json.loads(s).get("base_study_id") for a, s in
            cat.execute("select article_id, summary from artifacts where stage='sync' and status='ok'")}
    t = collections.Counter()
    with open(out, "w") as f:
        for art, h in cat.execute("select article_id, blob from artifacts where stage='normalize' and status='ok'").fetchall():
            t["papers"] += 1
            try:
                r = json.load(gzip.open(f"{C}/blobs/{h[:2]}/{h}.json.gz"))
            except Exception:
                t["unreadable"] += 1
                continue
            r = r.get("study", r) if "tasks" not in r else r
            pf = DATA / str(base.get(art)) / "parse" / "coordinate_parse.json"
            if not pf.exists():
                t["no parse"] += 1
                continue
            parse = json.loads(pf.read_text()).get("analyses") or []
            keys = {s.get("key") for s in parse}
            sets = r.get("coordinate_sets") or []
            by = collections.defaultdict(list)
            for c in sets:
                by[c.get("analysis")].append(c)
            pts = [(s, {tuple(float(v) for v in (q.get("coordinates") or [])) for q in s.get("points") or []}) for s in parse]
            stale_paper = False
            for a in r.get("analyses") or []:
                mine = by.get(a["local_id"]) or []
                if not mine:
                    continue
                t["analyses with sets"] += 1
                if any(c.get("local_id") in keys for c in mine):
                    continue
                stale_paper = True
                t["stale analyses"] += 1
                quoted = set().union(set(), *(triples(x) for x in spans(mine)))
                scored = sorted(((len(p & quoted) / len(p), len(p & quoted), len(p), s.get("key"), s.get("name"))
                                 for s, p in pts if p), reverse=True)
                best = scored[0] if scored else None
                tie = len(scored) > 1 and scored[1][:2] == scored[0][:2]
                ok = bool(best and best[0] >= 0.5 and best[1] >= 1 and not tie)
                t["re-linked"] += ok
                f.write(json.dumps({"article": art, "analysis": a["local_id"], "name": a.get("name"),
                                    "quoted_points": len(quoted),
                                    "proposal": {"key": best[3], "name": best[4], "covered": f"{best[1]}/{best[2]}"} if ok else None},
                                   ensure_ascii=False) + "\n")
            t["stale papers"] += stale_paper
            if t["papers"] % 5000 == 0:
                print(dict(t), flush=True)
    print("DONE", dict(t), flush=True)


if __name__ == "__main__":
    main(sys.argv[1])
