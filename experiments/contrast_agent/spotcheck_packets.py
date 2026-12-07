"""Packets for a hand check of a pooled contrast: one analysis per paper, with what the paper says about it.

    python -I spotcheck_packets.py TASK "CANONICAL" N OUT.jsonl
    python -I spotcheck_packets.py --atlas TASK TYPE N OUT.jsonl WORDS

The second form pools by the atlas vocabulary's type (runs/atlas-vocab/assigned-TASK.jsonl) instead of the
catalog canonical, and WORDS is the regular expression that picks the paper's sentences about the task.

Samples N papers (seed 20261206) among those with an analysis in the pooled type that is whole-brain, has no
patient group (a mapped MONDO condition with a medical role) and comes from an fMRI or PET paper, then one such
analysis per paper. Each packet holds the record's analysis (name, definition, cells and their evidence), its task,
the coordinate sets it owns (the parse's block name, point count, first points), its tables (caption, footer,
cells as text) and the paper's own sentences about the task and its conditions. Read-only throughout.
"""
import gzip, json, random, re, sqlite3, sys, collections
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent))
from contrast_vocab import pooling_signature, render  # noqa: E402

C = "/data/alejandro/projects/ns-pond/catalog"
DATA = Path("/data/alejandro/projects/ns-pond/data")
IGN = frozenset({"stimulus", "modality", "side", "effector", "articulation", "timing", "rate", "visual_field", "intensity", "word_class", "language"})
V = lambda x: x.get("value") if isinstance(x, dict) else x


def spans(x):
    ev = (x or {}).get("evidence") or {} if isinstance(x, dict) else {}
    return [s.get("text", "") for st in ev.get("sets") or [] for s in st.get("spans") or []][:4]


def patient(g):
    mc = g.get("medical_condition") or {}
    if mc.get("extraction_status") != "extracted":
        return False
    n = mc.get("normalized") or []
    roles = [x.get("value") for x in n if x.get("vocabulary") == "astra medical role"]
    return any(r not in ("none", None) for r in roles) if roles else any(x.get("vocabulary") == "MONDO" and x.get("value") for x in n)


def table_text(path, limit=2500):
    try:
        raw = Path(path).read_text(errors="replace")
    except OSError:
        return None
    raw = re.sub(r"<(/?)(tr|row)[^>]*>", "\n", raw)
    raw = re.sub(r"<[^>]+>", " | ", raw)
    raw = re.sub(r"[ \t|]*\|[ \t|]*", " | ", raw)
    return re.sub(r"\n\s*\n+", "\n", raw).strip()[:limit]


def main():
    atlas = sys.argv[1] == "--atlas"
    argv = sys.argv[2:] if atlas else sys.argv[1:]
    task, key, n, out = argv[0], argv[1], int(argv[2]), argv[3]
    words = re.compile(argv[4] if atlas else r"stroop|incongruen|congruen", re.I)
    cat = sqlite3.connect(f"file:{C}/catalog.sqlite?mode=ro", uri=True)
    import agent as A
    sents = A.connect(A.INDEX, "", "")      # sentence rows by the index's per-article rowid spans, not a scan
    by = collections.defaultdict(set)
    if atlas:
        import atlas_vocab as AV
        typed = {x["neurostore_analysis"] for x in map(json.loads, open(f"runs/atlas-vocab/assigned-{task}.jsonl"))
                 if x.get("type") == key}
        arts = AV.art_map()
        for x in AV.identities():
            if x["neurostore_analysis"] in typed and arts.get(x["paper"]):
                by[arts[x["paper"]]].add(x["record_analysis"])
    else:
        con = sqlite3.connect("file:/data2/james/contrast-agent-20261205/index/contrasts.sqlite?mode=ro", uri=True)
        for a, aid, c in con.execute("select article_id, analysis, canonical from contrasts where task=? and canonical is not null", (task,)):
            if render(pooling_signature(c, IGN)[0]) == key:
                by[a].add(aid)
    strict = n > 0          # N = 0: every paper and every pooled analysis, no scope filter
    eligible = []
    for art, aids in sorted(by.items()):
        tr = cat.execute("select summary from artifacts where article_id=? and stage='triage'", (art,)).fetchone()
        if tr and json.loads(tr[0]).get("is_meta_analysis"):
            continue
        m = cat.execute("select summary from artifacts where article_id=? and stage='modality' and status='ok'", (art,)).fetchone()
        if strict and not (set(json.loads(m[0]).get("modalities") or []) & {"fMRI", "PET"} if m else False):
            continue
        h = cat.execute("select blob from artifacts where article_id=? and stage='normalize' and status='ok'", (art,)).fetchone()
        r = json.load(gzip.open(f"{C}/blobs/{h[0][:2]}/{h[0]}.json.gz"))
        r = r.get("study", r) if "tasks" not in r else r
        gp = {g.get("local_id"): patient(g) for g in r.get("groups") or []}
        ok = [a for a in r.get("analyses") or [] if a["local_id"] in aids and (not strict or (
              V(a.get("spatial_scope")) == "whole_brain" and not any(gp.get(x.get("group"), False) for x in a.get("groups") or [])))]
        if ok:
            eligible.append((art, r, ok))
    rng = random.Random(20261206)
    picked = rng.sample(eligible, min(n, len(eligible))) if strict else eligible
    with open(out, "w") as f:
        for art, r, ok in picked:
          for a in ([rng.choice(ok)] if strict else ok):
              sync = cat.execute("select summary from artifacts where article_id=? and stage='sync'", (art,)).fetchone()
              base = json.loads(sync[0]).get("base_study_id") if sync else None
              parse = {}
              pf = DATA / str(base) / "parse" / "coordinate_parse.json"
              if base and pf.exists():
                  parse = {x.get("key"): x for x in json.loads(pf.read_text()).get("analyses") or []}
              src = V(a.get("source_table_analysis"))
              set_keys = [c["local_id"] for c in r.get("coordinate_sets") or [] if c.get("analysis") == a["local_id"]] or ([src] if src else [])
              sets = []
              for k in set_keys:
                  x = parse.get(k)
                  sets.append({"key": k, "in_current_parse": x is not None, "origin": (x or {}).get("origin"),
                               "table_id": (x or {}).get("table_id"), "block_name": (x or {}).get("name"),
                               "statistic": (x or {}).get("statistic"), "points": len((x or {}).get("points") or []),
                               "first_points": [p.get("coordinates") for p in ((x or {}).get("points") or [])[:4]]})
              want = {x["table_id"] for x in sets if x.get("table_id")} | set(a.get("tables") or [])
              tables = []
              ext = cat.execute("select blob from artifacts where article_id=? and stage='extract' and status='ok'", (art,)).fetchall()
              for (eh,) in ext:
                  d = json.load(gzip.open(f"{C}/blobs/{eh[:2]}/{eh}.json.gz"))
                  for t in d.get("tables") or []:
                      if t.get("table_id") in want:
                          tables.append({"table_id": t["table_id"], "caption": t.get("caption"), "footer": t.get("footer"),
                                         "cells": table_text(t.get("raw_content_path"))})
                  if tables:
                      break
              if any(x["origin"] == "text" for x in sets):   # coordinates read from prose: the sentences around them
                  tables.append({"table_id": "text", "caption": "coordinates reported in the text", "footer": None,
                                 "cells": "\n".join(f"[{sid}] {t[:400]}" for sid, t in A.rows_of(sents, art, "sid, text")
                                     if re.search(r"-?\d+\s*,\s*-?\d+\s*,\s*-?\d+", t))[:2500]})
              task_rec = next((t for t in r.get("tasks") or [] if t.get("local_id") in (a.get("tasks") or [])), {})
              hits = [f"[{s}] ({sec}) {t[:400]}" for s, sec, t in A.rows_of(sents, art)
                  if words.search(t) and t.count("\t") < 4][:18]
              meta = cat.execute("select summary from artifacts where article_id=? and stage='metadata'", (art,)).fetchone()
              md = json.loads(meta[0]) if meta else {}
              f.write(json.dumps({
                  "article": art, "base_study_id": base, "title": md.get("title"), "year": md.get("publication_year"),
                  "analysis": a["local_id"], "name": V(a.get("name")), "definition": V(a.get("definition")),
                  "name_evidence": spans(a.get("name")), "definition_evidence": spans(a.get("definition")),
                  "cells": [{"term": c.get("term"), "level": V(c.get("level")), "direction": V(c.get("direction"))}
                            for c in (a.get("effect") or {}).get("cells") or []],
                  "task": {"name": V(task_rec.get("name")), "description": V(task_rec.get("description")),
                           "conditions": [{"id": c.get("local_id"), "name": V(c.get("name")), "description": V(c.get("description"))}
                                          for c in task_rec.get("conditions") or []]},
                  "coordinate_sets": sets, "tables": tables, "paper_sentences": hits,
                  "full_text": None}, ensure_ascii=False) + "\n")
    print(f"{len(eligible)} eligible papers; wrote {len(picked)} packets to {out}")


if __name__ == "__main__":
    main()
