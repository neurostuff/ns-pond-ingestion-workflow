"""Write a copy of the catalog's current normalize records in the format the construct atlas reads.

The catalog is opened `mode=ro` and never written: the migrated records go to `--out`, in the
catalog's own blob layout (`blobs/<h[:2]>/<h>.json.gz`), with `index.jsonl` mapping each
article to its blob. One conversion, once; nothing reads both formats afterwards.

    python scripts/migrate_normalized_records.py <catalog root> --out <new directory> \\
        --phases <phases.jsonl>

For each paper whose current normalize record is a task-design-v4 one:

1. **Links.** The record's links move onto `CoordinateSet.analyses` and its sets are carried
   through the parse revisions uploaded since (`normalize_assign.relink`, the rule a normalize
   run applies).
2. **Names.** Every `Normalization.vocabulary` takes its name in study_schema's vocabulary
   manifest (`RENAMES`). `condition atom: <axis>` and `condition context: <axis>` become
   `condition_atom` with the value `<axis>:<value>`.
3. **Phase.** `--phases` lines are `{"key": "<article id>|<condition local_id>", "phase",
   "source"}`. Each condition with a phase other than `none` gets it as a `condition_atom`
   `phase:<phase>`, its `mapping_tool` naming the source, replacing any phase atom the
   normalize put on that condition. A condition without a label, or labelled `none`, keeps
   what it had.
4. **Task atoms.** The normalize wrote the atoms "true of every condition" on the task's name.
   An axis with one value on the task goes onto every condition of the task that has no atom
   of that axis; then the task's atoms are removed. An axis with several values cannot be true
   of every condition: it is removed and reported. A condition labelled `none` gets no phase
   from its task.
5. **Contrasts.** Each analysis's contrast identity is written again by the normalizer's own
   code (`structure.assemble`, `identity.identities`, `sidecars.write_contrasts`) from the
   record and the task designs its sidecars hold: the key is v3 and the entries include
   `contrast_direction`. A record's analyses are typed by the current rules, so a baseline
   above a task is no longer `condition_vs_condition`.

Nothing is dropped silently. `index.jsonl` has one row per article of the catalog's current
normalize records: the blob, a count per change, and the notes of links and task atoms that
could not be carried; or `blob: null` and `why`, for a record not migrated. `summary.json`
counts the rows, the changes, and the phase labels no migrated condition took.
"""

from __future__ import annotations

import argparse
import copy
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from ingestion_workflow.catalog import Artifact, Status  # noqa: E402
from ingestion_workflow.catalog.blobs import BlobStore  # noqa: E402
from ingestion_workflow.normalization import identity, sidecars, structure  # noqa: E402
from ingestion_workflow.services import normalize_assign as na  # noqa: E402
from pondie.normalization import _sidecar  # noqa: E402
from pondie.normalization._records import value_of  # noqa: E402

#: The model whose normalize records this migrates. The astra-norm backfill's records name
#: contrasts and atoms in a form the manifest has no name for.
MODEL = "task-design-v4"
#: Names `mapping_tool` for what this script writes.
MODULE = "scripts.migrate_normalized_records"

ATOM = "condition_atom"
PHASE = "phase"
#: A condition atom's former vocabulary: `<prefix><axis>`, on a condition or on its task.
ATOM_PREFIXES = ("condition atom: ", "condition context: ")

#: Each former `Normalization.vocabulary`, and its name in study_schema's vocabulary manifest.
RENAMES = {
    "astra canonical task": "canonical_task",
    "astra task family": "task_family",
    "ns-pond task confidence": "task_confidence",
    "ns-pond task factor": "condition_axis",
    "ns-pond contrast manipulated": "condition_axis",
    "ns-pond condition kind": "condition_kind",
    "ns-pond condition expansion": "condition_expansion",
    "astra medical role": "medical_role",
    "ns-pond contrast key v2": "contrast_identity",
    "ns-pond contrast kind": "contrast_kind",
    "ns-pond contrast measure": "contrast_measure",
    "ns-pond contrast baseline type": "contrast_baseline_type",
    "ns-pond conditions missing": "conditions_missing",
    "MONDO": "mondo",
    "ONVOC": "onvoc",
}


def _entries(node: Any) -> Iterator[Dict[str, Any]]:
    """Every normalizer entry in `node`."""
    if isinstance(node, dict):
        yield from node["normalized"] if isinstance(node.get("normalized"), list) else []
        for child in node.values():
            yield from _entries(child)
    elif isinstance(node, list):
        for child in node:
            yield from _entries(child)


def rename(record: Dict[str, Any]) -> Counter:
    """`record`'s vocabulary names made the manifest's, in place; the entries changed, by former name."""
    seen: Counter = Counter()
    for entry in _entries(record):
        former = entry["vocabulary"]
        if former in RENAMES:
            entry["vocabulary"] = RENAMES[former]
        elif former.startswith(ATOM_PREFIXES):
            entry["value"] = f"{former.split(': ', 1)[1]}:{entry['value']}"
            entry["vocabulary"] = ATOM
        else:
            continue
        seen[former] += 1
    return seen


def _axis(entry: Dict[str, Any]) -> Optional[str]:
    return entry["value"].split(":", 1)[0] if entry["vocabulary"] == ATOM else None


def _conditions(task: Dict[str, Any]) -> List[Dict[str, Any]]:
    return [c for c in task.get("conditions") or [] if isinstance(c, dict)]


def set_phases(record: Dict[str, Any], labels: Dict[str, Tuple[str, str]]) -> Counter:
    """Each labelled condition's phase as its `condition_atom`, in place. `labels`: condition
    local id -> (phase, source)."""
    seen: Counter = Counter()
    for task in record.get("tasks") or []:
        for condition in _conditions(task):
            label = labels.get(str(value_of(condition.get("local_id"))))
            if label is None:
                continue
            phase, source = label
            if phase == "none":
                seen["phase labels none, condition left as it was"] += 1
                continue
            name = condition["name"]
            before = name.get("normalized") or []
            kept = [e for e in before if _axis(e) != PHASE]
            seen["phase atoms replaced"] += len(before) - len(kept)
            name["normalized"] = kept + [_sidecar.entry(
                ATOM, _sidecar.MAPPED, f"{MODULE} {source}", value=f"{PHASE}:{phase}",
                method=f"phase label of the condition, {source}")]
            seen["phase atoms set"] += 1
    return seen


def move_task_atoms(record: Dict[str, Any], notes: List[str],
                    labels: Dict[str, Tuple[str, str]]) -> Counter:
    """The atoms on each task's name moved onto its conditions, in place (module docstring, 4);
    each one removed without a condition to go on is a line in `notes`. `labels` as in
    `set_phases`: a condition labelled `none` takes no phase."""
    seen: Counter = Counter()
    for task in record.get("tasks") or []:
        name = task.get("name")
        atoms = [e for e in name.get("normalized") or [] if e["vocabulary"] == ATOM] \
            if isinstance(name, dict) else []
        if not atoms:
            continue
        task_id = value_of(task.get("local_id"))
        by_axis: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
        for atom in atoms:
            by_axis[_axis(atom)].setdefault(atom["value"], atom)
        conditions = _conditions(task)
        for axis, of_axis in by_axis.items():
            if len(of_axis) > 1:
                notes.append(f"tasks[{task_id!r}]: {axis} has {sorted(of_axis)} on the task, "
                             "not true of every condition: removed")
                seen["task atoms removed, axis has several values"] += len(of_axis)
                continue
            (atom,) = of_axis.values()
            if not conditions:
                notes.append(f"tasks[{task_id!r}]: {atom['value']} has no condition to go on: removed")
                seen["task atoms removed, no condition"] += 1
                continue
            for condition in conditions:
                if axis in {_axis(e) for e in condition["name"].get("normalized") or []}:
                    continue
                if axis == PHASE and labels.get(str(value_of(condition.get("local_id"))), ("",))[0] == "none":
                    seen["task phase atoms not copied, condition labelled none"] += 1
                    continue
                moved = copy.deepcopy(atom)
                moved["method"] = f"{atom.get('method', MODEL)}; true of every condition of its task"
                condition["name"].setdefault("normalized", []).append(moved)
                seen["task atoms copied onto a condition"] += 1
        kept = [e for e in name["normalized"] if e["vocabulary"] != ATOM]
        if kept:
            name["normalized"] = kept
        else:
            del name["normalized"]
    return seen


def _mapped(wrapper: Dict[str, Any], vocabulary: str) -> List[str]:
    return [e["value"] for e in wrapper.get("normalized") or []
            if e["vocabulary"] == vocabulary and e.get("status") == "mapped"]


def _atoms(wrapper: Dict[str, Any]) -> List[Dict[str, str]]:
    return [dict(zip(("axis", "value"), v.split(":", 1))) for v in _mapped(wrapper, ATOM)]


def _designs(record: Dict[str, Any]) -> Dict[str, dict]:
    """Task id -> the design its sidecars hold, in the shape `design.read` gives, for each task the
    normalize read a design for (`write_tasks` wrote it a `task_family` entry): its task, family,
    confidence, context atoms, and each condition's kind and atoms."""
    out = {}
    for task in record.get("tasks") or []:
        name = task.get("name")
        if not isinstance(name, dict) or not any(
                e["vocabulary"] == "task_family" for e in name.get("normalized") or []):
            continue
        task_, family, confidence = (next(iter(_mapped(name, v)), None)
                                     for v in ("canonical_task", "task_family", "task_confidence"))
        out[str(value_of(task.get("local_id")))] = {
            "task": task_, "family": family, "task_confidence": confidence, "context": _atoms(name),
            "conditions": [{"id": c.get("local_id"), "kind": next(iter(_mapped(c["name"], "condition_kind")), None),
                            "atoms": _atoms(c["name"])}
                           for c in _conditions(task) if isinstance(c.get("name"), dict)
                           and any(e["vocabulary"] == "condition_kind" for e in c["name"].get("normalized") or [])]}
    return out


def _contrast_entries(record: Dict[str, Any]) -> Dict[str, Dict[str, str]]:
    """Analysis id -> its `contrast_*` entries' values, by vocabulary."""
    return {str(value_of(a.get("local_id"))): {e["vocabulary"]: e["value"] for e in a["name"].get("normalized") or []
                                               if e["vocabulary"].startswith("contrast_")}
            for a in record.get("analyses") or [] if isinstance(a.get("name"), dict)}


def write_contrasts(record: Dict[str, Any], parse: Optional[dict]) -> Counter:
    """Each analysis's contrast identity written again from the record and its task designs, in
    place (module docstring, 5): a count of each direction by kind, and of the analyses whose key,
    apart from its version and direction, or whose kind, changed."""
    designs = _designs(record)
    kinds = {c["id"]: c["kind"] for d in designs.values() for c in d["conditions"] if c["kind"]}
    found = identity.identities(record, structure.assemble(record, parse, kinds=kinds), designs)
    before = _contrast_entries(record)
    sidecars.write_contrasts(record, found, MODULE)
    seen: Counter = Counter()
    for aid, k in found.items():
        seen[f"direction {k['kind']} {k['direction']}"] += 1
        old = before.get(aid, {}).get("contrast_identity")
        seen["contrast keys v3"] += 1
        seen["contrast kinds changed"] += before.get(aid, {}).get("contrast_kind") != k["kind"]
        seen["contrast keys changed apart from version and direction"] += (
            old is None or old.split("|")[1:] != k["key"].split("|")[1:-1])
    return seen


def migrate(record: Dict[str, Any], labels: Dict[str, Tuple[str, str]], parse: Optional[dict],
            read_keys: List[str], key_map: Dict[str, List[str]]) -> Tuple[Counter, List[str]]:
    """`record` in the new format, in place; a count per change and the notes of what was left."""
    notes = na.relink(record, parse, read_keys, key_map)
    changes = Counter(f"renamed {former}" for former in rename(record).elements())
    changes.update(write_contrasts(record, parse))
    changes.update(set_phases(record, labels))
    changes.update(move_task_atoms(record, notes, labels))
    return changes, notes


def _row(job) -> Dict[str, Any]:
    """One article's index row; a migrated record is stored in `out`'s blobs."""
    (article_id, blob, model, read_summary, sync_summary, upload_status, upload_summary,
     labels, catalog, out) = job
    if model != MODEL:
        return {"article_id": article_id, "blob": None,
                "why": f"normalized by model {model!r}, not {MODEL}: its contrast and atom names have no manifest name"}
    if read_summary is None:
        return {"article_id": article_id, "blob": None,
                "why": "the record it was normalized from is not in the catalog: its set keys cannot be checked"}
    sync = json.loads(sync_summary or "{}")
    parse = na.parse_of(catalog, Artifact(article_id=article_id, stage="sync", status=Status.OK,
                                          summary=sync)) if sync.get("path") else None
    if parse is None:
        return {"article_id": article_id, "blob": None, "why": "no coordinate parse file"}
    upload = Artifact(article_id=article_id, stage="upload", status=Status(upload_status),
                      summary=json.loads(upload_summary)) if upload_status else None
    record = BlobStore(catalog / "blobs").get(blob)
    changes, notes = migrate(record, labels, na.load_parse(parse),
                             json.loads(read_summary).get("parse_keys") or [], na.revision_map(upload))
    return {"article_id": article_id, "blob": BlobStore(out / "blobs").put(record), "from": blob,
            "changes": dict(changes), "notes": notes}


#: Each article's current normalize record, the record it read, and its sync and upload rows.
QUERY = """
SELECT n.article_id, n.blob, json_extract(n.summary, '$.model'), r.summary, s.summary, u.status, u.summary
FROM artifacts n
LEFT JOIN artifacts r ON r.article_id = n.article_id AND r.stage = json_extract(n.summary, '$.read')
                         AND r.source = n.source
LEFT JOIN artifacts s ON s.article_id = n.article_id AND s.stage = 'sync'
LEFT JOIN artifacts u ON u.article_id = n.article_id AND u.stage = 'upload'
WHERE n.stage = 'normalize' AND n.source = 'ns-27b' AND n.status = 'ok'
ORDER BY n.article_id"""


def run(catalog: Path, out: Path, phases: Path, workers: int = 16) -> Counter:
    catalog, out = Path(catalog).resolve(), Path(out)
    if (out / "index.jsonl").exists():
        raise SystemExit(f"{out / 'index.jsonl'} exists: --out must be a new directory")
    labels: Dict[str, Dict[str, Tuple[str, str]]] = defaultdict(dict)
    for line in Path(phases).read_text().splitlines():
        label = json.loads(line)
        article_id, condition = label["key"].split("|", 1)
        labels[article_id][condition] = (label["phase"], label["source"])
    conn = sqlite3.connect(f"file:{catalog / 'catalog.sqlite'}?mode=ro", uri=True)
    rows = conn.execute(QUERY).fetchall()
    conn.close()
    out.mkdir(parents=True, exist_ok=True)
    jobs = [(*row, labels.get(row[0], {}), catalog, out) for row in rows]
    totals: Counter = Counter()
    with open(out / "index.jsonl", "w") as index, ProcessPoolExecutor(workers) as pool:
        for row in pool.map(_row, jobs, chunksize=16):
            index.write(json.dumps(row, separators=(",", ":")) + "\n")
            totals["articles"] += 1
            totals["migrated" if row["blob"] else "not migrated: " + row["why"]] += 1
            totals.update(row.get("changes", {}))
    totals["phase labels"] = sum(len(v) for v in labels.values())
    totals["phase labels no migrated condition took"] = (
        totals["phase labels"] - totals["phase atoms set"] - totals["phase labels none, condition left as it was"])
    (out / "summary.json").write_text(json.dumps(totals, indent=1, sort_keys=True))
    for key, n in sorted(totals.items()):
        print(f"{n:9d}  {key}")
    return totals


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("catalog", type=Path, help="catalog directory (holding catalog.sqlite), read-only")
    parser.add_argument("--out", type=Path, required=True, help="a new directory for the migrated records")
    parser.add_argument("--phases", type=Path, required=True, help="phases.jsonl")
    parser.add_argument("--workers", type=int, default=16)
    args = parser.parse_args(argv)
    run(args.catalog, args.out, args.phases, args.workers)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
