"""The candidate rows whose every fix passes the trust rules.

usage: python -I select_trusted.py CANDIDATE_DIR

Reads CANDIDATE_DIR/{split,merge,both}.jsonl (build_candidates.py) and writes CANDIDATE_DIR/trusted.jsonl and
CANDIDATE_DIR/trusted_summary.json. The rules come from the 60-case judged sample (2026-12-04):

A table passes when the corrected answer keeps the table model's points and every point is printed on one
serialised line, and every fix on it passes:

- split: the record quotes each point of the set to one analysis at most (`partitioned`), each analysis's
  points are one run of rows, each analysis is named `<set name> (<qualifier>)` with the qualifier printed in
  the table, caption or footer, every analysis gets points, and no qualifier names a brain region or only a
  hemisphere or a threshold tier. Region qualifiers were where the record split one result by peak (3 of 4
  wrong in the sample); threshold tiers of one result are one analysis (rule 1).
- merge: the sets are adjacent in the answer and their names differ only by anatomy, hemisphere or a
  cluster/peak number (rule 1's section headers). Merges of the same peaks printed in two spaces, of
  centres of mass with peaks, and of different groups or modalities were wrong in the sample.
"""
from __future__ import annotations

import json
import re
import sys
from collections import Counter
from pathlib import Path

REGION = re.compile(
    r"\b(gyr\w*|cort\w*|lob\w*|sulc\w*|area|ba\s?\d+|nucle\w*|caudate|putamen|pallid\w*|thalam\w*|amygdal\w*|"
    r"hippocamp\w*|parahippocamp\w*|insul\w*|cerebell\w*|vermis|precuneus|cuneus|fusiform|lingual|calcarine|"
    r"operculum|pole|cingul\w*|frontal|temporal|parietal|occipital|prefrontal|orbitofrontal|striat\w*|"
    r"accumbens|brainstem|pons|midbrain|claustrum|uncus|angular|supramarginal|postcentral|precentral|"
    r"pcc|acc|mpfc|dlpfc|vmpfc|ofc|stg|mtg|itg|ifg|sfg|mfg|ipl|spl|tpj|sma|fef|ips|hipp|v1|v2|mt|"
    r"rolandic|heschl|crus|lobule|tha|cau|put|amy|ins)\b", re.I)
THRESHOLD = re.compile(r"(\bp\s*[<≤=]|\bfwe\b|\bfdr\b|uncorrected|corrected|threshold|\bsvc\b|small volume|"
                       r"voxel[- ]?level|cluster[- ]?level|peak[- ]?level|whole[- ]?brain|\broi\b)", re.I)
HEMI_ONLY = re.compile(r"^\s*(left|right|l|r|lh|rh|bilateral|left hemisphere|right hemisphere)\s*$", re.I)
SECTION = re.compile(
    r"^(left|right|l|r|bilateral|lh|rh|cluster|peak|sub-?peak|frontal|parietal|temporal|occipital|limbic|"
    r"subcortical|cortical|cerebell\w*|lobe|lobes|hemisphere|region|regions|insula|basal|ganglia|"
    r"brainstem|midline|\d+|[a-z]|and|the|of)$", re.I)


def words(name):
    return set(re.findall(r"\w+", (name or "").lower()))


def split_ok(c):
    if c.get("shape") != "partitioned" or not c.get("runs") or not c.get("qualifier_named"):
        return "split: not a clean partition"
    if not c.get("qualifier_printed"):
        return "split: qualifier not printed"
    if c.get("owners_with_points") != c.get("owners"):
        return "split: an analysis gets no points"
    if any(REGION.search(q) or HEMI_ONLY.match(q) for q in c.get("qualifiers") or []):
        return "split: region or hemisphere qualifier"
    if any(THRESHOLD.search(q) for q in c.get("qualifiers") or []):
        return "split: threshold-tier qualifier"
    return None


def merge_ok(fix):
    c, names = fix["checks"], fix["case"]["names"]
    if not c.get("contiguous"):
        return "merge: sets not adjacent"
    common = set.intersection(*(words(n) for n in names))
    differing = set().union(*(words(n) for n in names)) - common
    if not differing or not all(SECTION.match(w) or REGION.search(w) for w in differing):
        return "merge: names differ by more than a section header"
    if "seed" in common or ({w for w in differing if w.isdigit()} and not common & {"cluster", "peak"}):
        return "merge: numbered seeds or blocks, not clusters"
    return None


def main(d):
    d = Path(d)
    tally = Counter()
    with open(d / "trusted.jsonl", "w") as out:
        for name in ("split", "merge", "both"):
            for line in open(d / f"{name}.jsonl"):
                r = json.loads(line)
                tally[f"{name} rows"] += 1
                why = None
                if not all(r["regroup"]["checks"].values()):
                    why = "points lost or not printed"
                for fix in r["regroup"]["fixes"]:
                    why = why or (split_ok(fix["checks"]) if fix["kind"] == "split" else merge_ok(fix))
                if why:
                    tally[f"{name} dropped: {why}"] += 1
                    continue
                tally[f"{name} trusted"] += 1
                out.write(line)
    (d / "trusted_summary.json").write_text(json.dumps(dict(sorted(tally.items())), indent=1))
    print(json.dumps(dict(sorted(tally.items())), indent=1))


if __name__ == "__main__":
    main(sys.argv[1])
