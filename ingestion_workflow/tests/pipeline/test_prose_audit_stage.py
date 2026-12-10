"""The prose audit: when it runs, what the auditor reads beside each passage, what the gate
keeps, and what resolve reads.

`prose_audit/rdpezeqcvhv3.json` is one article of the production catalog (2026-12-09, CC BY):
its passages and prose payloads (nu-prose-v3's answers), its title, the 27B record's analyses,
and its text cut to the methods' statistics, the results' lrFCD sections and the figure legends,
the spans moved into the cut text.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from ingestion_workflow.catalog import Catalog, Outcome
from ingestion_workflow.clients.model_server import ModelUnavailable
from ingestion_workflow.config import Settings
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline import Context
from ingestion_workflow.pipeline.stages import (
    PROSE_AUDIT_STAGES,
    STAGE_ORDER,
    build,
    configured,
)
from ingestion_workflow.pipeline.stages.prose_audit import ProseAuditStage
from ingestion_workflow.pipeline.stages.resolve import ResolveStage
from ingestion_workflow.services.prose_audit import gate as prose_gate
from ingestion_workflow.services.table_audit.client import Reply

ARTICLE = json.loads((Path(__file__).parents[1] / "data" / "prose_audit"
                      / "rdpezeqcvhv3.json").read_text())
PASSAGES = [p["text"] for p in ARTICLE["prose"]["passages"]]


def _settings(tmp_path, **kw):
    # Every passage read, but where a test is of the selection (`audit_prose_select`).
    on = dict(audit_model="qwen4-audit", prose_model="nu-prose", audit_prose=True,
              audit_api_base="http://localhost:8460/v1", audit_workers=1,
              audit_prose_select="all")
    on.update(kw)
    return Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c",
                    catalog_root=tmp_path / "k", **on)


def _seed(catalog, evidence, tmp_path, prose=None, record=True):
    ref = catalog.register(Identifier(neurostore="prose0000001"), evidence)
    text = tmp_path / "text.txt"
    text.write_bytes(ARTICLE["text"].encode("utf-8"))
    passages = dict(ARTICLE["passages"], full_text_path=str(text))
    outcomes = [
        Outcome(article_id=ref.id, stage="passages", source="", fingerprint="pa-1",
                payload=passages, summary=ARTICLE["passages_summary"]),
        Outcome(article_id=ref.id, stage="prose", source="", fingerprint="pr-1",
                payload=prose or ARTICLE["prose"],
                summary={**ARTICLE["prose_summary"], "passages_read": "pa-1"}),
        Outcome(article_id=ref.id, stage="metadata", source="", fingerprint="md-1",
                payload={"title": ARTICLE["title"]}, summary={}),
    ]
    if record:
        outcomes.append(Outcome(article_id=ref.id, stage="record", source="ns-27b",
                                fingerprint="rec-1", payload=ARTICLE["record"], summary={}))
    catalog.record(outcomes)
    return ref


def _plan(stage, ctx, catalog, ref):
    return stage.plan(ctx, [ref], catalog.artifacts([ref.id], stage.name),
                      catalog.artifacts([ref.id], stage.requires))


class _Auditor:
    """Stands in for the Qwen4 client: notes each prompt; `fix(user)` gives the answer object
    to return as "fixed", or None for "unchanged"."""

    def __init__(self, client, fix=lambda user: None, down=False):
        self.real, self.fix, self.down, self.asked = client, fix, down, []

    def request(self, system, user, max_tokens=None):
        return self.real.request(system, user, max_tokens)

    def budget(self, system, user, max_tokens=None):
        return self.real.budget(system, user, max_tokens)

    def ask(self, system, user, max_tokens=None):
        if self.down:
            raise ModelUnavailable("no qwen4-audit engine left")
        self.asked.append((system, user))
        target = self.fix(user)
        given = json.loads(user.split("The extraction model's answer:\n", 1)[1])
        reply = {"verdict": "fixed" if target else "unchanged", "confidence": "high",
                 "doubts": [], "changes": ["read the passage"] if target else [],
                 "target_json": target or given}
        return Reply(content="STEP 1 - TRIPLES ...\n" + json.dumps(reply), finish="stop",
                     completion_tokens=800, seconds=1.0)


def _run(settings, catalog, ref, client=None, refresh=()):
    stage = ProseAuditStage(settings)
    stage._client = client or _Auditor(stage.client())
    ctx = Context(settings, catalog, refresh=list(refresh))
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    return stage, outcome


def _passage_of(user):
    return PASSAGES.index(user.split("Passage:\n", 1)[1].split("\n\nThe extraction", 1)[0])


# --- Where it runs ------------------------------------------------------------------------

def test_the_prose_audit_runs_between_prose_and_resolve_only_when_asked_for(tmp_path):
    from ingestion_workflow.services.funnel_report import stage_graph

    order = list(STAGE_ORDER)
    assert order.index("prose") < order.index("prose_audit") < order.index("resolve")
    tables_only = _settings(tmp_path, audit_prose=False)
    assert "prose_audit" not in configured(tables_only) and "audit" in configured(tables_only)
    with pytest.raises(ValueError, match="audit_prose"):
        build(list(PROSE_AUDIT_STAGES), tables_only)
    assert "prose_audit" in configured(_settings(tmp_path))
    assert "prose_audit" not in configured(_settings(tmp_path, prose_model=None))
    graph = {n.name: n for n in stage_graph(True, audited=True, prose_audited=True)}
    assert graph["prose_audit"].upstream == "prose"
    # Resolve reads it alongside its parent, as it reads the table audit: the trunk and the
    # prose's own state stay as they were.
    assert graph["resolve"].upstream == "prose" and graph["prose"].flag is None
    assert "prose_audit" not in {n.name for n in stage_graph(True, audited=True)}


def test_it_plans_only_prose_that_holds_an_analysis(tmp_path, evidence):
    settings = _settings(tmp_path)
    with Catalog.open(settings.catalog_root) as catalog:
        empty = dict(ARTICLE["prose"], passages=[])
        ref = catalog.register(Identifier(neurostore="prose0000002"), evidence)
        catalog.record([Outcome(article_id=ref.id, stage="prose", source="", fingerprint="pr-0",
                                payload=empty, summary={"analyses": 0, "coordinates": 0})])
        ctx = Context(settings, catalog)
        assert _plan(ProseAuditStage(settings), ctx, catalog, ref).skipped == 1
        # ... and resolve reads that prose as it is.
        assert ResolveStage(settings).prose_reading(
            catalog.artifacts([ref.id], "prose")[ref.id][""], None)[1] is None


# --- What the auditor reads -----------------------------------------------------------------

def test_every_passage_is_read_longest_first_with_the_text_around_it(tmp_path, evidence):
    settings = _settings(tmp_path)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path)
        stage, outcome = _run(settings, catalog, ref)
        asked = stage._client.asked
        assert [_passage_of(user) for _, user in asked] == [1, 0, 2]
        users = {_passage_of(user): (system, user) for system, user in asked}
        system, user = users[0]
        assert user.startswith("Title: Left Parietal Functional Connectivity Mediates")
        assert "Section heading: Genotypic differences in lrFCD" in user
        before, after = user.split("Text after the passage:", 1)
        assert "short-range FCD" in before
        assert "Then, to validate our results derived from the connection threshold" in after
        assert ("regions of interest (ROIs) by drawing a sphere" in
                user.split("Methods sentences on seeds, ROIs")[1])
        assert "x = −15, y = 12, z = 69" in user.split("Passage:", 1)[1]
        assert "## Core rules" in system and "## Reading `table_serialised`" not in system
        assert outcome.summary["passages_seen"] == outcome.summary["asked"] == 3
        assert outcome.summary["outcomes"] == {"unchanged": 3}
        # Nothing accepted: the prose as it was, and what was made from it stays fresh.
        assert outcome.payload == ARTICLE["prose"]
        assert outcome.summary["basis"] == "pr-1" and outcome.summary["prose_read"] == "pr-1"


def test_by_default_only_a_smelly_passage_is_read_and_every_passage_s_smells_are_kept(
        tmp_path, evidence):
    from ingestion_workflow.services.prose_audit import smells

    settings = _settings(tmp_path, audit_prose_select="smelly")
    assert Settings(data_root=tmp_path).audit_prose_select == "smelly"
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path)
        stage, outcome = _run(settings, catalog, ref)
        assert [_passage_of(user) for _, user in stage._client.asked] == [2]
        records = catalog.blobs.get(outcome.summary["records"])
        # Passage 0's only smell is one that does not choose; passage 1 has none.
        assert {k: (r["smells"], r["outcome"]) for k, r in records.items()} == {
            "0": ([smells.METHODS_PASSAGE], "not chosen"),
            "1": ([], "not chosen"),
            "2": ([smells.RESULTS_MERGED], "unchanged")}
        assert "key" not in records["0"]
        assert {k: outcome.summary[k] for k in ("passages_seen", "smelly", "chosen", "asked")} == {
            "passages_seen": 3, "smelly": 1, "chosen": 1, "asked": 1}
        assert outcome.summary["smells"] == {smells.METHODS_PASSAGE: 1, smells.RESULTS_MERGED: 1}
        assert outcome.summary["outcomes"] == {"not chosen": 2, "unchanged": 1}
        assert outcome.payload == ARTICLE["prose"] and outcome.summary["basis"] == "pr-1"
        # What is chosen is part of the fingerprint: reading every passage is another run.
        prose = catalog.artifacts([ref.id], "prose")[ref.id][""]
        assert stage.fingerprint_for(prose) != ProseAuditStage(
            _settings(tmp_path)).fingerprint_for(prose)


def test_a_passage_missing_a_printed_peak_smells_and_its_fix_is_kept(tmp_path, evidence):
    from ingestion_workflow.services.prose_audit import smells

    settings = _settings(tmp_path, audit_prose_select="smelly")
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path, prose=_missed_ipl())
        stage, outcome = _run(settings, catalog, ref,
                              _Auditor(ProseAuditStage(settings).client(), _fix_passage_0))
        assert sorted(_passage_of(user) for _, user in stage._client.asked) == [0, 2]
        records = catalog.blobs.get(outcome.summary["records"])
        assert smells.PRINTED_POINT_UNREAD in records["0"]["smells"]
        assert outcome.summary["accepted"] == [0]
        assert len(outcome.payload["passages"][0]["analyses"][0]["points"]) == 2


def _record_lines(user):
    return [line for line in user.splitlines() if "Voxel-wise comparison of lrFCD" in line
            or "Repeated lrFCD genotypic analysis" in line]


def test_the_record_s_analyses_named_as_the_passage_s_are_offered_as_an_opinion(
        tmp_path, evidence):
    settings = _settings(tmp_path)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path)
        stage, _ = _run(settings, catalog, ref)
        users = {_passage_of(user): (system, user) for system, user in stage._client.asked}
        system, user = users[0]
        assert _record_lines(user) == [
            "- genotypic differences in lrFCD | Voxel-wise comparison of lrFCD among CC, TC, "
            "and TT genotypic groups, controlling for educational years and 2- and 3-back "
            "accuracy."]
        assert len(_record_lines(users[1][1])) == 2  # the two threshold analyses
        assert "It is an opinion, not a source of truth" in system
        assert "never adds, moves or changes a point" in system


@pytest.mark.parametrize("toggle, record", [(False, True), (True, False)])
def test_no_record_lines_without_the_toggle_or_a_record(tmp_path, evidence, toggle, record):
    settings = _settings(tmp_path, audit_prose_record=toggle)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path, record=record)
        stage, _ = _run(settings, catalog, ref)
        for system, user in stage._client.asked:
            assert _record_lines(user) == []
            assert ("Analyses another model's reading" in user) is toggle
            assert ("It is an opinion" in system) is toggle
        # The toggle is part of the fingerprint: a pilot with and without it reads again.
        prose = catalog.artifacts([ref.id], "prose")[ref.id][""]
        on = ProseAuditStage(_settings(tmp_path)).fingerprint_for(prose)
        assert on != ProseAuditStage(_settings(tmp_path, audit_prose_record=False)
                                     ).fingerprint_for(prose)


# --- What the gate keeps ----------------------------------------------------------------

#: Passage 0 as nu-prose-v3 might have missed its second peak.
def _missed_ipl():
    prose = copy.deepcopy(ARTICLE["prose"])
    prose["passages"][0]["analyses"][0]["points"] = prose["passages"][0]["analyses"][0]["points"][:1]
    return prose


BOTH_PEAKS = {"space": "MNI", "analyses": [{"name": "genotypic differences in lrFCD",
                                            "measure": "voxels",
                                            "points": [[-15, 12, 69, "F", 14.25, 19],
                                                       [-39, -42, 48, "F", 8.47, 20]]}]}


def _fix_passage_0(user):
    return BOTH_PEAKS if _passage_of(user) == 0 else None


def test_a_fix_printed_in_the_passage_is_kept_and_resolve_reads_it(tmp_path, evidence):
    settings = _settings(tmp_path)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path, prose=_missed_ipl())
        resolve = ResolveStage(settings)
        ctx = Context(settings, catalog)
        assert _plan(resolve, ctx, catalog, ref).reasons == {
            "its prose waits for the prose_audit stage": 1}
        stage, outcome = _run(settings, catalog, ref,
                              _Auditor(ProseAuditStage(settings).client(), _fix_passage_0))
        assert outcome.summary["accepted"] == [0]
        assert outcome.summary["outcomes"] == {"accepted": 1, "unchanged": 2}
        passage = outcome.payload["passages"][0]
        assert [(p["x"], p["y"], p["z"], p["value"], p["cluster_size"])
                for p in passage["analyses"][0]["points"]] == [
            (-15.0, 12.0, 69.0, 14.25, 19), (-39.0, -42.0, 48.0, 8.47, 20)]
        assert passage["corrected_by"]["model"] == "qwen4-audit"
        assert passage["span"] == ARTICLE["prose"]["passages"][0]["span"]
        assert outcome.payload["passages"][1:] == _missed_ipl()["passages"][1:]
        assert outcome.summary["basis"] == outcome.fingerprint
        records = catalog.blobs.get(outcome.summary["records"])
        assert records["0"]["outcome"] == "accepted" and json.loads(
            records["0"]["after"]) == BOTH_PEAKS
        catalog.record([outcome])
        (work,) = _plan(resolve, ctx, catalog, ref).pending
        assert work.upstream.stage == "prose"
        (resolved,) = resolve.execute(ctx, [work])
        (first,) = [a for a in resolved.payload["prose"]["analyses"]
                    if a["metadata"]["passages"] == [0]]
        assert [(c["x"], c["y"], c["z"]) for c in first["coordinates"]] == [
            (-15.0, 12.0, 69.0), (-39.0, -42.0, 48.0)]
        # Roles checks resolve's copy against the prose: it still names the prose.
        assert resolved.summary["prose_read"] == "pr-1"


def test_an_audit_that_changed_nothing_leaves_resolve_as_the_prose_made_it(tmp_path, evidence):
    settings = _settings(tmp_path)
    off = _settings(tmp_path, audit_prose=False)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path)
        without = _plan(ResolveStage(off), Context(off, catalog), catalog, ref).pending[0]
        _, outcome = _run(settings, catalog, ref)
        catalog.record([outcome])
        ctx = Context(settings, catalog)
        (work,) = _plan(ResolveStage(settings), ctx, catalog, ref).pending
        assert work.fingerprint == without.fingerprint


def test_a_reply_is_reused_while_its_prompt_is_unchanged(tmp_path, evidence):
    settings = _settings(tmp_path)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path, prose=_missed_ipl())
        _, first = _run(settings, catalog, ref,
                        _Auditor(ProseAuditStage(settings).client(), _fix_passage_0))
        catalog.record([first])
        stage, second = _run(settings, catalog, ref, refresh=["prose_audit"])
        assert stage._client.asked == []
        assert (second.summary["asked"], second.summary["reused"]) == (0, 3)
        assert second.payload == first.payload


def test_an_auditor_that_is_down_stops_the_stage_and_records_nothing(tmp_path, evidence):
    settings = _settings(tmp_path)
    with Catalog.open(settings.catalog_root) as catalog:
        ref = _seed(catalog, evidence, tmp_path)
        stage = ProseAuditStage(settings)
        stage._client = _Auditor(stage.client(), down=True)
        ctx = Context(settings, catalog)
        with pytest.raises(ModelUnavailable):
            list(stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending))


def _answer(*points, name="SFG and IPL"):
    return json.dumps({"space": "MNI", "analyses": [{"name": name, "measure": "voxels",
                                                      "points": [list(p) for p in points]}]})


SFG = (-15, 12, 69, "F", 14.25, 19)
IPL = (-39, -42, 48, "F", 8.47, 20)


@pytest.mark.parametrize("fixed, why", [
    (_answer(SFG, IPL), None),
    (_answer(SFG, (39, -42, 48, "F", 8.47, 20)), prose_gate.OFF_PASSAGE),  # a sign changed
    (_answer(SFG, IPL, (-39, -42, 50, None, None, None)), prose_gate.OFF_PASSAGE),  # invented
    (_answer(SFG, (-39, -42, 48, "F", 8.5, 20)), prose_gate.VALUE_OFF_PASSAGE),
    (_answer(SFG), prose_gate.DROPPED),
    (_answer(SFG, (-39, -42, 48, "F", 8.47, None)), prose_gate.NULLED),
    (json.dumps({"space": "MNI", "analyses": [{"name": "SFG", "points": []}]}),
     prose_gate.EMPTIES),
], ids=["both peaks", "a sign changed", "a point invented", "a statistic not printed",
        "a peak dropped", "a size nulled", "emptied"])
def test_the_gate_keeps_only_what_the_passage_prints(fixed, why):
    assert prose_gate.gate(PASSAGES[0], _answer(SFG, IPL), fixed) == why


def test_the_gate_lets_a_size_go_and_reads_plus_minus_as_both_signs():
    passage = ("Group differences were found in the left cerebellum VI (-26, -48, -38) "
               "(voxel size = 3*3*3, cluster size > 12 voxels) and the bilateral putamen "
               "(±24, 6, 2).")
    nu = _answer((-26, -48, -38, None, None, None), (3, 3, 3, None, None, None))
    fixed = _answer((-26, -48, -38, None, None, None), (24, 6, 2, None, None, None),
                    (-24, 6, 2, None, None, None))
    assert prose_gate.gate(passage, nu, fixed) is None
    assert prose_gate.gate(passage, nu, _answer((24, 6, 2, None, None, None))) == (
        prose_gate.DROPPED)
