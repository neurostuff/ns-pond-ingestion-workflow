"""Check PR #287's recovered ACE captions against the paper's PMC XML, as pubget stored it.

usage: python -I caption_vs_jats.py CATALOG_SQLITE FILL_JSONL OUT_JSONL

FILL_JSONL is the caption session's `ace_fill.jsonl` or `ace_scan_fill.jsonl` (article_id, table_id,
caption_before, caption). For each table whose caption changed and whose paper has a PMCID with a pubget
download on beast (`source/mega-ni-dataset/pmc/*/articles/*/pmcid_<n>/tables/table_NNN_info.json`), the
pubget table holding the same coordinate triples (else the one with the same table number) is the answer
key, its caption being the JATS `<caption>` (label + caption). A recovered caption matches when, after normalising case, spacing and dashes, one
contains the other or they share at least 80% of their words. Prints the tallies; writes each compared table.
"""
import gzip, json, re, sqlite3, sys
from collections import Counter
from pathlib import Path

catalog, fill, out_path = sys.argv[1:4]
db = sqlite3.connect(f"file:{catalog}?mode=ro", uri=True)
blobs = Path(catalog).parent / "blobs"
PMC = Path("/data/alejandro/projects/ns-pond/source/mega-ni-dataset/pmc")
pmcid_of = {}
for kind, value, a in db.execute("SELECT kind, value, article_id FROM aliases WHERE kind='pmcid'"):
    pmcid_of.setdefault(a, value)
dirs = {}
for d in PMC.glob("pmcidList_*/articles/*/pmcid_*"):
    dirs.setdefault(d.name.split("_", 1)[1], d)
print(len(dirs), "pubget article dirs", file=sys.stderr)


def pubget_tables(article_id):
    p = str(pmcid_of.get(article_id) or "").upper().removeprefix("PMC")
    d = dirs.get(p)
    if not d:
        return None
    out = []
    for info in sorted((d / "tables").glob("table_*_info.json")):
        meta = json.loads(info.read_text())
        csv = info.with_name(info.name.replace("_info.json", ".csv"))
        text = csv.read_text(errors="replace") if csv.exists() else ""
        trip = set()
        for row in text.splitlines():
            n = [round(float(v)) for v in re.findall(r"[-−–]?\d+(?:\.\d+)?", row.replace("−", "-").replace("–", "-"))]
            trip.update(zip(n, n[1:], n[2:]))
        label = meta.get("table_label") or ""
        out.append({"caption": " ".join(x for x in (label, meta.get("table_caption") or "") if x),
                    "number": (re.findall(r"\d+", label) or [""])[0], "triples": trip})
    return out


def norm(s):
    s = (s or "").replace("−", "-").replace("–", "-").replace("—", "-").replace(" ", " ").lower()
    return re.sub(r"\s+", " ", re.sub(r"[^\w\s.-]", " ", s)).strip()


def words(s):
    return set(re.findall(r"[a-z0-9]+", norm(s)))


def strip_label(s):
    return re.sub(r"^\s*(table|tab\.?)\s*[a-z]?\d+[a-z]?[.:]?\s*", "", norm(s))


def same(a, b):
    a, b = strip_label(a), strip_label(b)
    if not a or not b:
        return a == b
    if a in b or b in a:
        return True
    wa, wb = words(a), words(b)
    return len(wa & wb) >= 0.8 * min(len(wa), len(wb))


def label_of(s):
    m = re.match(r"\s*(?:table|tab\.?)\s*([a-z]?\d+[a-z]?)", norm(s))
    return m.group(1) if m else None


def coords(t):
    try:
        cs = json.loads(t["coordinates"]) if isinstance(t.get("coordinates"), str) else t.get("coordinates") or []
    except ValueError:
        cs = []
    out = set()
    for c in cs:
        try:
            out.add((round(float(c["x"])), round(float(c["y"])), round(float(c["z"]))))
        except (KeyError, TypeError, ValueError):
            pass
    return out


def tables(article_id, source):
    row = db.execute("SELECT blob FROM artifacts WHERE stage='extract' AND article_id=? AND source=? "
                     "AND status='ok'", (article_id, source)).fetchone()
    if not row or not row[0]:
        return []
    return json.load(gzip.open(blobs / row[0][:2] / f"{row[0]}.json.gz")).get("tables") or []


C = Counter()
with open(out_path, "w") as out:
    for line in open(fill):
        f = json.loads(line)
        if norm(f.get("caption")) == norm(f.get("caption_before")):
            continue
        C["changed"] += 1
        ace = {t.get("table_id"): t for t in tables(f["article_id"], "ace")}
        mine = coords(ace.get(f["table_id"], {}))
        key, how = None, None
        cands = pubget_tables(f["article_id"])
        if cands:
            if mine:
                best = max(cands, key=lambda t: len(t["triples"] & mine))
                if len(best["triples"] & mine) >= max(2, len(mine) // 2):
                    key, how = best, "pubget: coordinates"
            if key is None:
                num = str(ace.get(f["table_id"], {}).get("table_number") or "")
                byn = [t for t in cands if num and t["number"] == num]
                if len(byn) == 1:
                    key, how = byn[0], "pubget: table number"
        if key is None:
            C["no publisher-XML table to compare"] += 1
            continue
        truth = key.get("caption") or ""
        if not norm(truth):
            C["key caption empty"] += 1
            continue
        ok = same(f["caption"], truth)
        was_ok = same(f.get("caption_before"), truth) if norm(f.get("caption_before")) else None
        lab_wrong = label_of(f["caption"]) and label_of(truth) and label_of(f["caption"]) != label_of(truth)
        C["compared"] += 1
        C[f"compared via {how.split(':')[1].strip()}"] += 1
        C["recovered caption matches"] += ok
        C["recovered caption differs"] += not ok
        C["recovered caption names another table's label"] += bool(lab_wrong)
        if was_ok is not None:
            C["had a caption before"] += 1
            C["before matched"] += was_ok
        out.write(json.dumps({"article_id": f["article_id"], "table_id": f["table_id"], "how": how, "match": ok,
                              "before": f.get("caption_before"), "recovered": f["caption"], "key": truth}) + "\n")
print(json.dumps(dict(C), indent=1))
