"""A stage that cannot work on an article should never be planned for it."""

from __future__ import annotations

import json

import pytest
from ingestion_workflow.catalog import Catalog, Outcome, Status
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline.selection import Select, everything, narrow
from ingestion_workflow.pipeline.stage import NO_TEXT


@pytest.fixture()
def settings(tmp_path):
    from ingestion_workflow.config import Settings

    return Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c", prose_model="nu-prose")


@pytest.fixture()
def catalog(tmp_path, evidence):
    cat = Catalog.open(tmp_path / "cat")
    refs = {}
    for n, passed in (("a", 2), ("b", 0), ("c", 1), ("d", 0)):
        ref = cat.register(Identifier(pmid=f"100{n}"), evidence)
        refs[n] = ref.id
        cat.record([Outcome(
            article_id=ref.id, stage="triage", source="", status=Status.OK,
            fingerprint=f"fp-{n}",
            summary={"source": "ace", "tables": 3, "passed": passed,
                     "passed_tables": [f"t{i}" for i in range(passed)]})])
    return cat, refs


def test_only_articles_triage_passed_a_table_for_are_selected(catalog, settings):
    """`analyses` declares `requires_flag = "passed"`. Triage already recorded
    the answer, so asking the catalog once beats planning every article to
    reach it -- 477,625 of them in the first corpus run wrote an artifact
    saying there was nothing to say."""
    cat, refs = catalog
    sel = narrow(cat, everything(cat), Select.PENDING, "analyses", settings=settings)
    got = {r.id for r in sel.refs}
    assert got == {refs["a"], refs["c"]}


def test_an_article_triage_now_passes_nothing_for_is_kept_while_it_holds_analyses(
        catalog, settings):
    """A newer triage passed none of 2dtdccwxbuyb's tables, and its October analyses went
    stale. Dropped by the gate, nothing ever replaced them, and upload held the article
    with "analyses stale" (40 of the ACE restore, 2026-11-07). Kept, the stage's plan
    records the skip; an earlier skip has nothing to replace."""
    cat, refs = catalog
    cat.record([Outcome(article_id=refs["b"], stage="analyses", source="", status=Status.OK,
                        fingerprint="old", summary={"tables": 1}),
                Outcome(article_id=refs["d"], stage="analyses", source="", status=Status.SKIPPED,
                        fingerprint="old", summary={"tables": 0})])
    sel = narrow(cat, everything(cat), Select.ALL, "analyses", settings=settings)
    assert {r.id for r in sel.refs} == {refs["a"], refs["b"], refs["c"]}


def test_an_uploaded_article_triage_now_passes_nothing_for_stays_held(
        catalog, settings, evidence):
    """Releasing it would take its coordinates back from Neurostore: 639 of the 681 the
    ACE restore kept on 2026-11-07 had been uploaded from pre-v6 analyses. Only one never
    uploaded, or whose last upload was itself a take-back, is kept to be replaced."""
    cat, refs = catalog
    refs["e"] = cat.register(Identifier(pmid="100e"), evidence).id
    cat.record([Outcome(article_id=refs["e"], stage="triage", source="", status=Status.OK,
                        fingerprint="fp-e", summary={"source": "ace", "tables": 3,
                                                     "passed": 0, "passed_tables": []})])
    for key in ("b", "d", "e"):
        cat.record([Outcome(article_id=refs[key], stage="analyses", source="",
                            status=Status.OK, fingerprint="old", summary={"tables": 1})])
    cat.record([
        Outcome(article_id=refs["b"], stage="upload", source="", status=Status.OK,
                fingerprint="up-1", summary={"analyses": 3}),
        # Uploaded once, then a later upload failed: the record carries the last one.
        Outcome.failure(refs["d"], "upload", "", "ConnectionError",
                        summary={"last_upload": {"analyses": 2}}),
        # The only upload took its analyses back: nothing of it stays on Neurostore.
        Outcome(article_id=refs["e"], stage="upload", source="", status=Status.OK,
                fingerprint=NO_TEXT, summary={}),
    ])
    sel = narrow(cat, everything(cat), Select.ALL, "analyses", settings=settings)
    assert {r.id for r in sel.refs} == {refs["a"], refs["c"], refs["e"]}


def test_a_take_back_that_went_through_has_nothing_left_to_replace(catalog, settings):
    """A take-back recorded as failed with its reason holds nothing; one that failed
    for any other reason (the connection dropped) is tried again, so it is kept."""
    cat, refs = catalog
    cat.record([Outcome.failure(refs["b"], "analyses", "", NO_TEXT, fingerprint=NO_TEXT),
                Outcome.failure(refs["d"], "analyses", "", "connection dropped",
                                fingerprint=NO_TEXT)])
    sel = narrow(cat, everything(cat), Select.ALL, "analyses", settings=settings)
    assert {r.id for r in sel.refs} == {refs["a"], refs["c"], refs["d"]}


def test_the_query_is_one_index_lookup_not_a_walk(catalog):
    cat, refs = catalog
    assert cat.article_ids_where_summary("triage", "passed") == {refs["a"], refs["c"]}


def test_a_stage_with_no_declared_flag_is_not_gated(catalog):
    """Only `analyses` declares one; nothing else may be narrowed by accident.
    `ALL` is used so the freshness rules cannot be mistaken for the gate."""
    cat, _ = catalog
    assert len(narrow(cat, everything(cat), Select.ALL, "triage").refs) == 4


def test_running_several_stages_together_does_not_gate(catalog):
    """`--stage triage --stage analyses`: the articles triage has not reached
    are exactly the ones to keep, so the gate cannot be applied."""
    cat, _ = catalog
    assert len(narrow(cat, everything(cat), Select.ALL, None).refs) == 4


def test_the_gate_is_not_a_freshness_filter(catalog):
    """`--select all` asks for everything regardless of what is done, but an
    article `analyses` cannot work on is still not work."""
    cat, refs = catalog
    got = {r.id for r in narrow(cat, everything(cat), Select.ALL, "analyses").refs}
    assert got == {refs["a"], refs["c"]}


def test_the_gate_holds_for_a_manifest_too(catalog, settings, tmp_path, evidence):
    """It is applied in `narrow`, not in the stage's `plan`, so it does not
    matter how the selection was built."""
    from ingestion_workflow.pipeline.selection import Selection, register_manifest

    path = tmp_path / "m.jsonl"
    path.write_text("\n".join(
        json.dumps({"pmid": f"100{n}"}) for n in ("a", "b", "c", "d")) + "\n")
    cat, refs = catalog
    manifest = Selection(register_manifest(cat, path, evidence).refs, "manifest")
    sel = narrow(cat, manifest, Select.PENDING, "analyses", settings=settings)
    assert {r.id for r in sel.refs} == {refs["a"], refs["c"]}


def test_there_is_no_second_gate_in_the_stage(catalog):
    """One method, applied in one place. A duplicate check in `plan` would be
    a second thing to keep in step."""
    import inspect

    from ingestion_workflow.pipeline.stages.analyses import AnalysesStage

    assert "requires_flag" not in inspect.getsource(AnalysesStage.plan)


@pytest.mark.parametrize("stage, upstream", [("space", "roles"), ("sync", "space")])
def test_space_and_sync_are_gated_on_analyses_having_found_something(
        tmp_path, stage, upstream, evidence):
    """An article the model read and found nothing in is a legitimate `ok`, so
    the status check does not exclude it. 30,741 of them would be planned to
    upload nothing. `space` carries the count through to `sync`, which runs
    before upload."""
    from ingestion_workflow.pipeline.stages import STAGE_TYPES

    assert STAGE_TYPES[stage].requires == upstream
    assert STAGE_TYPES[stage].requires_flag == "tables"

    cat = Catalog.open(tmp_path / "up")
    ids = {}
    for name, tables in (("has", 2), ("none", 0)):
        ref = cat.register(Identifier(pmid=f"200{name}"), evidence)
        ids[name] = ref.id
        cat.record([Outcome(
            article_id=ref.id, stage=upstream, source="", status=Status.OK,
            fingerprint=f"fp-{name}",
            summary={"tables": tables, "coordinates": tables * 5})])
    got = {r.id for r in narrow(cat, everything(cat), Select.ALL, stage).refs}
    assert got == {ids["has"]}


@pytest.mark.parametrize("prose", [None, "nu-prose"])
def test_every_stage_can_be_selected_alone(catalog, tmp_path, prose):
    """Selection asks a stage for the upstream it reads; triage's `gate` is its
    coordinate gate, and calling that with settings crashed `-s triage`."""
    from ingestion_workflow.config import Settings
    from ingestion_workflow.pipeline.stages import STAGE_ORDER

    cat, _ = catalog
    settings = Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c", prose_model=prose)
    for stage in STAGE_ORDER:
        narrow(cat, everything(cat), Select.PENDING, stage, settings=settings)


def test_every_stage_that_gates_uses_the_same_declaration():
    """One mechanism. A stage either declares the upstream field it needs or
    it is not gated; there is no second way to express it."""
    from ingestion_workflow.pipeline.stages import STAGE_TYPES

    declared = {n: getattr(t, "requires_flag", None) for n, t in STAGE_TYPES.items()}
    assert {n: f for n, f in declared.items() if f} == {
        "analyses": "passed", "audit": "tables", "roles": "tables", "space": "tables",
        "sync": "tables"}
    for name, flag in declared.items():
        if flag:
            assert getattr(STAGE_TYPES[name], "requires", None), \
                f"{name} gates on a flag but names no upstream stage"


def test_the_audit_selects_analyses_that_hold_no_table_but_left_one_empty(catalog, evidence):
    """`audit` declares `requires_flag = "tables"`, which drops an article nu read as holding
    no coordinates in every table: the one whose coordinates the audit must look for again."""
    from ingestion_workflow.config import Settings

    cat, refs = catalog
    summaries = {"a": {"tables": 2, "readings": {"t1": "coordinates"}},
                 "b": {"tables": 0, "readings": {"t1": "no_coordinates"}},
                 "c": {"tables": 0, "unread": {"t1": "unreadable answer: no JSON object"}},
                 "d": {"tables": 0, "readings": {"t1": "not_a_results_table"}}}
    cat.record([Outcome(article_id=refs[k], stage="analyses", source="", status=Status.OK,
                        fingerprint=f"an-{k}", summary=s) for k, s in summaries.items()])
    # Failed because no table's answer could be read (lwtinmhrvqbr's error), and for another
    # reason.
    for k in "ef":
        refs[k] = cat.register(Identifier(pmid=f"100{k}"), evidence).id
    cat.record([Outcome.failure(refs["e"], "analyses", "", "UnreadableAnswer: no JSON object in "
                                "9917 characters of output", fingerprint="an-e"),
                Outcome.failure(refs["f"], "analyses", "", "the extraction triage judged is gone",
                                fingerprint="an-f")])
    assert cat.article_ids_with_empty_tables("analyses", "UnreadableAnswer:") == {
        refs["b"], refs["c"], refs["e"]}
    audited = Settings(data_root=cat.root / "d", cache_root=cat.root / "c",
                       audit_model="qwen4-audit")
    sel = narrow(cat, everything(cat), Select.ALL, "audit", settings=audited)
    assert {r.id for r in sel.refs} == {refs["a"], refs["b"], refs["c"], refs["e"]}
