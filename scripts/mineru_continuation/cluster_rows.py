"""Check the judged "Cluster N" tables and write v24 rows from them.

usage: python -I cluster_rows.py PACKET_DIR OUT_RAW_JSONL

PACKET_DIR holds packets/<case>.json (cluster_packets.py) and results-std/<case>.json (the judges',
through standardise_cluster_results.py; a case it left unsettled is refused). A result is
kept when its target parses with the training format, every point's x, y, z is printed in the table, every
quote is in the packet, and its verdict is merged, kept or other. "unsure" is left out. "not coordinates" is
kept with the empty target. Rows go to OUT_RAW_JSONL with n_tokens null (add_tokens.py fills it), origin
`cluster-label-rows-<verdict>`, and every refusal is printed.
"""
import collections
import json
import re
import sys
from pathlib import Path

d, out_path = Path(sys.argv[1]), sys.argv[2]
NUM = re.compile(r"[-−–]?\d+(?:\.\d+)?")
STATS = {"T", "Z", "F", "P", "R", "B", "D", None}


def norm(s):
    return re.sub(r"\s+", " ", (s or "").replace("−", "-").replace("–", "-")).strip().lower()


def printed_numbers(serialised):
    """Every number of each row. Span markers (`^2:`, `<3:`) are not numbers; a sign set apart from its
    digits ("-3 - 69 - 21", "[+ 02 - 66 + 28]"), a bare ".9" and a doubled point ("46..9668") read as printed."""
    rows = []
    for line in serialised.split("\n"):
        line = re.sub(r"(?:(?<=\|)|^)\s*[~^<]\d*:?", " ", line.replace("−", "-").replace("–", "-"))
        line = re.sub(r"([-+])\s+(?=\d)", r"\1", line).replace("..", ".")
        line = re.sub(r"(?<![\d.])\.(\d)", r"0.\1", line)
        rows.append([float(v) for v in NUM.findall(line)])
    return rows


def on_a_row(p, rows):
    """x, y and z all printed on one row: in order, or apart (two peaks interleaved per cell, columns
    printed z, y, x)."""
    x, y, z = (float(v) for v in p[:3])
    for nums in rows:
        if all(any(abs(n - v) < 0.01 for n in nums) for v in (x, y, z)):
            return True
    return False


def check(target, rows, verdict="merged", caption=""):
    if not isinstance(target, dict) or set(target) != {"space", "analyses"}:
        return "target keys"
    if target["space"] not in ("MNI", "TAL", None):
        return f"space {target['space']!r}"
    for a in target["analyses"]:
        if set(a) != {"name", "points", "measure"} or not isinstance(a["name"], str) or not a["name"].strip():
            return "analysis keys or empty name"
        if re.match(r"^\s*cluster\s*#?\s*\d+\s*$", a["name"], re.I) and verdict == "merged" \
                and norm(a["name"]) not in norm(caption):
            return "an analysis still named Cluster N"
        if a["measure"] not in ("voxels", "mm^3", None):
            return f"measure {a['measure']!r}"
        for p in a["points"]:
            if len(p) != 6 or p[3] not in STATS:
                return f"point shape {p}"
            if not on_a_row(p, rows):
                return f"point not printed {p[:3]}"
    return None


tally = collections.Counter()
with open(out_path, "w") as out:
    for res in sorted((d / "results-std").glob("*.json")):
        r = json.loads(res.read_text())
        if any(n.startswith("UNSETTLED") for n in r.get("standardised") or []):
            print(r["case"], "unsettled by standardise_cluster_results.py"); tally["refused"] += 1
            continue
        p = json.loads((d / "packets" / f"{r['case']}.json").read_text())
        verdict = r.get("verdict")
        tally[f"verdict {verdict}"] += 1
        if verdict not in ("merged", "kept", "other", "not coordinates"):
            continue
        try:
            target = json.loads(r["target_json"]) if isinstance(r["target_json"], str) else r["target_json"]
        except (ValueError, KeyError):
            print(r["case"], "target does not parse"); tally["refused"] += 1
            continue
        row = p["row"]
        # A seed the table names only by number ("kept", "other") is named so; a merge must name its result.
        why = check(target, printed_numbers(row["table_serialised"]), verdict, row["caption"])
        text = norm(" ".join([row["caption"], row["footer"], row["table_serialised"], row["title"] or ""]))
        bad = [q for q in r.get("quotes") or [] if norm(q) not in text]
        if not why and bad:
            why = f"quote not in packet: {bad[0][:60]!r}"
        if why:
            print(r["case"], why); tally["refused"] += 1
            continue
        out.write(json.dumps({**row, "coordinate_space": target["space"] or row["coordinate_space"],
                              "n_analyses": len(target["analyses"]),
                              "target_json": json.dumps(target, ensure_ascii=False, separators=(",", ":")),
                              "origin": f"cluster-label-rows-{verdict.replace(' ', '-')}", "kind": "coordinates",
                              "n_tokens": None, "pmid": p["pmid"], "doi": p["doi"], "base_study": p["base_study"],
                              "classes": [verdict]}, ensure_ascii=False) + "\n")
        tally["rows"] += 1
print(dict(tally))
