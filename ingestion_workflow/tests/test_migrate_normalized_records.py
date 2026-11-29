"""The one-off copy of the catalog's normalize records into the format the atlas reads, on six
real records (data/migrate_normalized_records/<article>.json). Each is a task-design-v4 normalize
record of the production catalog, less its evidence and every slot but `tasks`, `analyses`,
`coordinate_sets`, `groups` and `model_estimations` (the contrasts' sides), with what the migration reads of its catalog rows: the record it
was normalized from (`read_summary`), the parse's keys and roles, the upload's `revisions`, and
the phase labels of `phases.jsonl`. x34do2nztvnw is an astra-norm v1 record.

    afdnu4vlstaj  a video-game task: two analyses are an implicit baseline above the task
    aohy22lmmwf4  self-referential judgments: a task-level phase and a condition labelled none
    oeroqxciz36w  task switching: the cue's v4 phase atom is replaced by a label, the target's kept
                  (labelled none), a task atom reaches conditions that lack it; one set made for an
                  analysis that named its key only through `source_table_analysis`
    kvxgb3yamd6k  impression formation: a task with two stimulus values, one modality, six sets
    cb4dj3tqelzi  Stroop: a task atom some conditions already have on their own; one analysis on two sets
"""

from __future__ import annotations

import hashlib
import importlib.util
import json
import sys
from pathlib import Path

import pytest
from ingestion_workflow.catalog import Catalog, Outcome
from ingestion_workflow.catalog.blobs import BlobStore

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "migrate_normalized_records.py"
spec = importlib.util.spec_from_file_location("migrate_normalized_records", SCRIPT)
migrate = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = migrate
spec.loader.exec_module(migrate)

DATA = Path(__file__).parent / "data" / "migrate_normalized_records"
DESIGN = "ingestion_workflow.normalization.design design-f9ce6b6cab4a"
PHASE_TOOL = "scripts.migrate_normalized_records"
#: What no migrated record holds any more: the former names, by prefix.
FORMER = ("astra ", "ns-pond ", "condition atom: ", "condition context: ", "MONDO", "ONVOC")


def fixture(article_id):
    return json.loads((DATA / f"{article_id}.json").read_text())


def migrated(article_id):
    held = fixture(article_id)
    key_map = migrate.na.revision_map(migrate.Artifact(
        article_id=article_id, stage="upload", summary={"revisions": held["revisions"]}))
    labels = {c: tuple(v) for c, v in held["labels"].items()}
    changes, notes = migrate.migrate(held["record"], labels, held["parse"],
                                     held["read_summary"]["parse_keys"], key_map)
    return held["record"], changes, notes


def conditions(record):
    return {c["local_id"]: c for t in record["tasks"] for c in t["conditions"]}


def atoms(condition):
    """A condition's `condition_atom` entries, as (value, mapping_tool)."""
    return [(e["value"], e["mapping_tool"]) for e in condition["name"]["normalized"]
            if e["vocabulary"] == "condition_atom"]


def vocabularies(node):
    if isinstance(node, dict):
        yield from (e["vocabulary"] for e in node.get("normalized") or [])
        for child in node.values():
            yield from vocabularies(child)
    elif isinstance(node, list):
        for child in node:
            yield from vocabularies(child)


@pytest.mark.parametrize("article_id", ["oeroqxciz36w", "kvxgb3yamd6k", "cb4dj3tqelzi"])
def test_no_former_name_remains(article_id):
    record, _, _ = migrated(article_id)
    assert not [v for v in vocabularies(record) if v.startswith(FORMER)]


def test_names_take_the_manifests_and_an_atom_takes_its_axis():
    record, changes, _ = migrated("oeroqxciz36w")
    task = record["tasks"][0]
    assert [(e["vocabulary"], e["value"]) for e in task["name"]["normalized"]] == [
        ("canonical_task", "hedtsk_task_switching"), ("task_family", "executive_and_reasoning"),
        ("task_confidence", "high"), ("condition_axis", "phase")]
    assert changes["renamed ns-pond task factor"] == 1
    assert changes["renamed condition context: modality"] == 1
    assert changes["renamed condition atom: phase"] == 2
    kinds = [e["value"] for e in conditions(record)["cond_cue"]["name"]["normalized"]
             if e["vocabulary"] == "condition_kind"]
    assert kinds == ["task_state"]


def test_a_label_replaces_the_phase_a_condition_had_and_none_leaves_it():
    record, changes, _ = migrated("oeroqxciz36w")
    cond = conditions(record)
    # the cue held `phase:cue`: the classifier's label replaces it
    assert atoms(cond["cond_cue"])[0] == ("phase:anticipation", f"{PHASE_TOOL} classifier")
    assert [v for v, _ in atoms(cond["cond_cue"]) if v.startswith("phase:")] == ["phase:anticipation"]
    # the target held `phase:decision` and is labelled none: what it had stays
    assert atoms(cond["cond_target"])[0] == ("phase:decision", DESIGN)
    # the delay had no phase and no label
    assert not [v for v, _ in atoms(cond["cond_delay"]) if v.startswith("phase:")]
    assert (changes["phase atoms set"], changes["phase atoms replaced"],
            changes["phase labels none, condition left as it was"]) == (1, 1, 1)


def test_a_task_atom_goes_onto_every_condition_and_leaves_the_task():
    record, changes, notes = migrated("oeroqxciz36w")
    for condition in conditions(record).values():
        assert ("modality:visual", DESIGN) in atoms(condition)
    assert not [e for e in record["tasks"][0]["name"]["normalized"] if e["vocabulary"] == "condition_atom"]
    assert changes["task atoms copied onto a condition"] == 3
    assert [n for n in notes if n.startswith("tasks[")] == []


def test_an_axis_with_two_values_is_removed_and_reported_not_copied():
    record, changes, notes = migrated("kvxgb3yamd6k")
    assert [n for n in notes if n.startswith("tasks[")] == [
        "tasks['tsk_impression']: stimulus has ['stimulus:faces', 'stimulus:words'] on the task, "
        "not true of every condition: removed"]
    assert changes["task atoms removed, axis has several values"] == 2
    assert not any(v.startswith("stimulus:") for c in conditions(record).values() for v, _ in atoms(c))
    # modality has one value: every condition of the task, the fixation too, takes it
    assert [("modality:visual" in dict(atoms(c))) for c in conditions(record).values()] == [True] * 5
    assert ("phase:encoding", f"{PHASE_TOOL} classifier") in atoms(conditions(record)["cond_sequencing"])
    assert atoms(conditions(record)["cond_fixation"]) == [
        ("modality:visual", "ingestion_workflow.normalization.design design-193d4225b763")]


def test_a_condition_with_the_axis_does_not_take_the_tasks_atom():
    record, _, _ = migrated("cb4dj3tqelzi")
    got = {cid: [v for v, _ in atoms(c)] for cid, c in conditions(record).items()}
    assert got == {
        "cond_negative": ["content:negative", "stimulus:words", "modality:visual", "language_process:reading"],
        "cond_sleep": ["content:sleep", "stimulus:words", "modality:visual", "language_process:reading"],
        "cond_neutral": ["content:neutral", "stimulus:words", "modality:visual", "language_process:reading"],
        "cond_cross": ["stimulus:shapes", "modality:visual", "language_process:reading"],
        "cond_dot": ["stimulus:shapes", "modality:visual", "language_process:reading"]}


def test_a_condition_labelled_none_takes_no_phase_from_its_task():
    """tct_self_referential's task holds `phase:encoding`; `cond_other` is labelled none, `cond_self`
    has the label `decision`, and `cond_rest` has no label."""
    record, changes, _ = migrated("aohy22lmmwf4")
    cond = conditions(record)
    assert not [v for v, _ in atoms(cond["cond_other"]) if v.startswith("phase:")]
    assert [v for v, _ in atoms(cond["cond_self"]) if v.startswith("phase:")] == ["phase:decision"]
    assert [v for v, _ in atoms(cond["cond_rest"]) if v.startswith("phase:")] == ["phase:encoding"]
    assert changes["task phase atoms not copied, condition labelled none"] == 1


def contrasts(record):
    """Analysis id -> its contrast entries, as {vocabulary: value}."""
    return {a["local_id"]: {e["vocabulary"]: e["value"] for e in a["name"]["normalized"]
                            if e["vocabulary"].startswith("contrast_")} for a in record["analyses"]}


def test_a_baseline_above_a_task_is_retyped_and_every_key_is_v3_with_its_direction():
    """In the record as normalized, two analyses of this paper were `condition_vs_condition` against an
    `active_condition`: each is an implicit baseline above the task."""
    record, changes, _ = migrated("afdnu4vlstaj")
    assert contrasts(record) == {
        "a_analysis_cec9e36fbcda6cab": {
            "contrast_identity": "v3|condition_vs_baseline|activation|tct_bm_video_game|implicit|task>baseline",
            "contrast_kind": "condition_vs_baseline", "contrast_measure": "activation",
            "contrast_baseline_type": "implicit", "contrast_direction": "task>baseline"},
        "a_analysis_f0e313579a0d569f": {
            "contrast_identity": "v3|condition_vs_baseline|activation|tct_bm_video_game|implicit|baseline>task",
            "contrast_kind": "condition_vs_baseline", "contrast_measure": "activation",
            "contrast_baseline_type": "implicit", "contrast_direction": "baseline>task"},
        "a_analysis_509a62d88727c9ba": {
            "contrast_identity": "v3|condition_vs_baseline|activation|tct_bm_video_game|implicit|baseline>task",
            "contrast_kind": "condition_vs_baseline", "contrast_measure": "activation",
            "contrast_baseline_type": "implicit", "contrast_direction": "baseline>task"}}
    assert (changes["direction condition_vs_baseline task>baseline"],
            changes["direction condition_vs_baseline baseline>task"],
            changes["contrast kinds changed"], changes["contrast keys changed apart from version and direction"]
            ) == (1, 2, 2, 2)
    labels = {a["local_id"]: next(e["label"] for e in a["name"]["normalized"] if e["vocabulary"] == "contrast_identity")
              for a in record["analyses"]}
    assert labels["a_analysis_f0e313579a0d569f"] == "tct_bm_video_game: implicit > task"
    assert {e["mapping_tool"] for a in record["analyses"] for e in a["name"]["normalized"]
            if e["vocabulary"].startswith("contrast_")} == {
        f"ingestion_workflow.normalization.contrasts {PHASE_TOOL}"}


def test_a_group_contrast_takes_the_direction_of_its_groups():
    record, changes, _ = migrated("cb4dj3tqelzi")
    assert contrasts(record)["a_analysis_4e3a952864f3371c"]["contrast_identity"] == (
        "v3|group_by_condition|activation|hedtsk_stroop_color_word|low_level_control|controls>patients")
    assert changes["direction group_by_condition controls>patients"] == 1
    record, changes, _ = migrated("oeroqxciz36w")
    assert list(contrasts(record).values()) == [{
        "contrast_identity": "v3|condition_vs_condition|activation|hedtsk_task_switching|active_condition|none",
        "contrast_kind": "condition_vs_condition", "contrast_measure": "activation",
        "contrast_baseline_type": "active_condition", "contrast_direction": "none"}]


def sets_of(record):
    return {s["local_id"]: s["analyses"] for s in record["coordinate_sets"]}


def test_every_link_is_on_a_set_of_the_current_parse_and_the_old_fields_are_gone():
    """The two table analyses read analysis#0d02... and analysis#41d9..., which the uploaded
    revision edited to analysis#e092... and analysis#502a...; the other four are unchanged."""
    record, _, _ = migrated("kvxgb3yamd6k")
    assert sets_of(record) == {
        "analysis#bd561c9c8b3dacab": ["a_analysis_bd561c9c8b3dacab"],
        "analysis#bb097a04f2666cf4": ["a_analysis_bb097a04f2666cf4"],
        "analysis#1b8853bd8504d63c": ["a_analysis_1b8853bd8504d63c"],
        "analysis#b906ddd8c45510ff": ["a_analysis_b906ddd8c45510ff"],
        "analysis#e092a49151f5db88": ["a_table2_3"],
        "analysis#502a7532252e908d": ["a_table2_4"]}
    assert not any("analysis" in s for s in record["coordinate_sets"])
    assert not any("source_table_analysis" in a for a in record["analyses"])


def test_an_analysis_on_two_sets_stays_on_both():
    record, _, _ = migrated("cb4dj3tqelzi")
    assert sets_of(record) == {"analysis#4e3a952864f3371c": ["a_analysis_4e3a952864f3371c"],
                               "analysis#2151592501f7bbc5": ["a_analysis_4e3a952864f3371c"]}
    record, _, _ = migrated("oeroqxciz36w")
    assert sets_of(record) == {"analysis#8f3a1cb74129e16a": ["a_analysis_8f3a1cb74129e16a"]}


@pytest.fixture()
def catalog_root(tmp_path):
    """A catalog of the four records: three migrate; the v1 one is left; a fifth article, the
    first's record without its parse file, is left."""
    root = tmp_path / "cat"
    with Catalog.open(root) as catalog:
        for article_id in ("oeroqxciz36w", "kvxgb3yamd6k", "cb4dj3tqelzi", "x34do2nztvnw", "noparse0000"):
            catalog._conn.execute("INSERT INTO articles(id, created_at) VALUES(?, '2026-01-01')",
                                  (article_id,))
            held = fixture("oeroqxciz36w" if article_id == "noparse0000" else article_id)
            sync = tmp_path / "data" / article_id
            if article_id != "noparse0000":
                (sync / "parse").mkdir(parents=True)
                (sync / "parse" / "coordinate_parse.json").write_text(json.dumps(held["parse"]))
            outcomes = [
                Outcome(article_id, "normalize", "ns-27b", payload=held["record"],
                        summary=held["normalize_summary"]),
                Outcome(article_id, held["normalize_summary"]["read"], "ns-27b", summary=held["read_summary"]),
                Outcome(article_id, "sync", "", summary={"path": str(sync)})]
            if held["revisions"] is not None:
                outcomes.append(Outcome(article_id, "upload", "", summary={"revisions": held["revisions"]}))
            catalog.record(outcomes)
    return root


def test_run_writes_a_copy_and_an_index_and_leaves_the_catalog_as_it_was(catalog_root, tmp_path):
    digest = hashlib.sha256((catalog_root / "catalog.sqlite").read_bytes()).hexdigest()
    phases = tmp_path / "phases.jsonl"
    phases.write_text("".join(
        json.dumps({"key": f"{a}|{c}", "phase": p, "source": s}) + "\n"
        for a in ("oeroqxciz36w", "kvxgb3yamd6k") for c, (p, s) in fixture(a)["labels"].items()))
    out = tmp_path / "records-v4"

    totals = migrate.run(catalog_root, out, phases, workers=2)

    assert hashlib.sha256((catalog_root / "catalog.sqlite").read_bytes()).hexdigest() == digest
    index = {r["article_id"]: r for r in map(json.loads, (out / "index.jsonl").read_text().splitlines())}
    assert sorted(index) == ["cb4dj3tqelzi", "kvxgb3yamd6k", "noparse0000", "oeroqxciz36w", "x34do2nztvnw"]
    assert index["x34do2nztvnw"]["blob"] is None
    assert "model None" in index["x34do2nztvnw"]["why"]
    assert index["noparse0000"] == {"article_id": "noparse0000", "blob": None, "why": "no coordinate parse file"}
    stored = BlobStore(out / "blobs").get(index["oeroqxciz36w"]["blob"])
    assert atoms(conditions(stored)["cond_cue"])[0] == ("phase:anticipation", f"{PHASE_TOOL} classifier")
    assert (out / "blobs" / index["oeroqxciz36w"]["blob"][:2] / f"{index['oeroqxciz36w']['blob']}.json.gz").is_file()
    assert sorted(sets_of(BlobStore(out / "blobs").get(index["kvxgb3yamd6k"]["blob"]))) == [
        "analysis#1b8853bd8504d63c", "analysis#502a7532252e908d", "analysis#b906ddd8c45510ff",
        "analysis#bb097a04f2666cf4", "analysis#bd561c9c8b3dacab", "analysis#e092a49151f5db88"]
    assert [n for n in index["kvxgb3yamd6k"]["notes"] if n.startswith("tasks[")] == [
        "tasks['tsk_impression']: stimulus has ['stimulus:faces', 'stimulus:words'] on the task, "
        "not true of every condition: removed"]
    assert {k: totals[k] for k in (
        "articles", "migrated", "phase labels", "phase atoms set", "phase atoms replaced",
        "phase labels none, condition left as it was", "phase labels no migrated condition took",
        "task atoms copied onto a condition", "task atoms removed, axis has several values")} == {
        "articles": 5, "migrated": 3, "phase labels": 6, "phase atoms set": 2, "phase atoms replaced": 1,
        "phase labels none, condition left as it was": 4, "phase labels no migrated condition took": 0,
        "task atoms copied onto a condition": 21, "task atoms removed, axis has several values": 2}


def test_run_refuses_a_directory_already_migrated_into(catalog_root, tmp_path):
    (tmp_path / "taken").mkdir()
    (tmp_path / "taken" / "index.jsonl").write_text("")
    with pytest.raises(SystemExit):
        migrate.run(catalog_root, tmp_path / "taken", tmp_path / "phases.jsonl")
