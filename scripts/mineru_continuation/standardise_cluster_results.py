"""One convention across the judges' "Cluster N" results, before cluster_rows.py checks them.

usage: python -I standardise_cluster_results.py PACKET_DIR

Reads results/<case>.json and writes results-std/<case>.json:
- space "OTHER" is null (training targets hold MNI, TAL or null);
- a name with a word (three letters or more; a "Seed: " prefix and a "— centre of mass" suffix aside) not
  printed in the caption, footer or table becomes the table's printed label ("Supplementary Table 3",
  "Table S2", "Supplementary file 1"): rule 2 names only from those, and the model never sees the abstract;
- "mm^3" set where the draft had another measure and neither caption, footer nor table prints a mm unit
  goes back to the draft's measure (a unit inferred, not printed);
- a point whose statistic is not printed, sign included, on the row holding its x, y, z is listed (the
  "(inverse)" halves of the analyses stage carry flipped values).
Prints every change and every case it cannot settle.
"""
import json
import re
import sys
from pathlib import Path

d = Path(sys.argv[1])
(d / "results-std").mkdir(exist_ok=True)
LABEL = re.compile(r"(supplementa\w*\s+table\s*s?\d+[a-z]?|table\s*s\d+[a-z]?|supplementary\s+file\s+\d+|"
                   r"(?<!\w)table\s*\d+[a-z]?)", re.I)
NUM = re.compile(r"[-−–]?\d+(?:\.\d+)?")
WORD = re.compile(r"[^\W\d_]{3,}")


def norm(s):
    s = (s or "").replace("−", "-").replace("–", "-").replace(" ", " ").replace(" ", " ")
    return re.sub(r"\s+", " ", s).strip().lower()


def label(caption):
    m = LABEL.search(caption or "")
    return re.sub(r"\s+", " ", m.group(1)).strip() if m else None


def rows_of(serialised):
    return [[float(v.replace("−", "-").replace("–", "-")) for v in NUM.findall(line)]
            for line in serialised.split("\n")]


def stat_printed(p, rows):
    x, y, z = (float(v) for v in p[:3])
    for nums in rows:
        for i in range(len(nums) - 2):
            if (abs(nums[i] - x), abs(nums[i + 1] - y), abs(nums[i + 2] - z)) < (0.01, 0.01, 0.01) and \
                    max(abs(nums[i] - x), abs(nums[i + 1] - y), abs(nums[i + 2] - z)) < 0.01:
                if any(abs(v - float(p[4])) < 1e-6 for v in nums):
                    return True
    return False


for res in sorted((d / "results").glob("*.json")):
    r = json.loads(res.read_text())
    p = json.loads((d / "packets" / f"{r['case']}.json").read_text())
    row = p["row"]
    notes = []
    try:
        target = json.loads(r["target_json"]) if isinstance(r["target_json"], str) else r["target_json"]
    except (ValueError, KeyError):
        print(r["case"], "UNSETTLED target does not parse")
        continue
    if target.get("space") == "OTHER":
        target["space"] = None
        notes.append("space OTHER -> null")
    printed = norm(" ".join([row["caption"], row["footer"], row["table_serialised"]]))
    printed_words = set(WORD.findall(printed))
    lab = label(row["caption"])
    draft_measure = {a["name"]: a["measure"] for a in p["draft"]["analyses"]}
    default_measure = next((m for m in draft_measure.values() if m), None)
    for a in target.get("analyses") or []:
        name = a.get("name") or ""
        prefix = "Seed: " if name.startswith("Seed: ") else ""
        suffix = " — centre of mass" if name.endswith(" — centre of mass") else ""
        base = name[len(prefix):len(name) - len(suffix)] if suffix else name[len(prefix):]
        words = set(WORD.findall(norm(base)))
        if not base.strip() or not words <= printed_words:
            if lab:
                a["name"] = f"{prefix}{lab}{suffix}"
                notes.append(f"name {name!r} -> {a['name']!r}")
            else:
                notes.append(f"UNSETTLED name {name!r} not printed and no table label")
        if a.get("measure") == "mm^3" and not re.search(r"mm\s*(?:\^?3|³)|mm3|μl|µl", printed) \
                and default_measure != "mm^3":
            a["measure"] = default_measure
            notes.append(f"measure mm^3 (not printed) -> {default_measure}")
    names = [a["name"] for a in target.get("analyses") or []]
    if len(set(names)) != len(names):
        notes.append(f"UNSETTLED duplicate names {names}")
    rows = rows_of(row["table_serialised"])
    off = [pt for a in target.get("analyses") or [] for pt in a["points"]
           if pt[4] is not None and not stat_printed(pt, rows)]
    if off:
        notes.append(f"CHECK {len(off)} statistics not printed on their row, e.g. {off[:2]}")
    r["target_json"] = json.dumps(target, ensure_ascii=False)
    r["standardised"] = notes
    (d / "results-std" / res.name).write_text(json.dumps(r, ensure_ascii=False))
    for n in notes:
        print(r["case"], n)
