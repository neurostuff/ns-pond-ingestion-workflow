"""The audit stage's place in the chain: when it runs, who reads it, and what stays fresh."""

from __future__ import annotations

import pytest
from ingestion_workflow.catalog import Catalog, Outcome
from ingestion_workflow.config import Settings
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline import Context
from ingestion_workflow.pipeline.stages import AUDIT_STAGES, STAGE_ORDER, build
from ingestion_workflow.pipeline.stages.audit import NO_SERVER, AuditStage
from ingestion_workflow.pipeline.stages.resolve import ResolveStage
from ingestion_workflow.pipeline.stages.roles import RolesStage


def _settings(tmp_path, **kw):
    return Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c",
                    catalog_root=tmp_path / "k", **kw)


def _table():
    return {"t1": {"slug": "a::t1", "coordinate_space": "MNI", "identifier": None, "analyses": [{
        "name": "A > B", "table_caption": "", "table_footer": "",
        "coordinates": [{"x": -22.0, "y": -4.0, "z": -18.0, "space": "MNI"}]}]}}


def test_audit_runs_after_analyses_and_before_what_reads_the_tables():
    order = list(STAGE_ORDER)
    assert order.index("analyses") < order.index("audit") < order.index("prose")
    assert order.index("prose") < order.index("resolve")


def test_the_audit_is_left_out_unless_its_model_is_set(tmp_path):
    off = _settings(tmp_path)
    assert not {s.name for s in build(None, off)} & set(AUDIT_STAGES)
    with pytest.raises(ValueError, match="audit_model"):
        build(["audit"], off)
    on = _settings(tmp_path, audit_model="qwen4-audit")
    assert "audit" in {s.name for s in build(None, on)}


def test_roles_reads_the_audit_without_prose_and_resolve_with_it(tmp_path):
    assert RolesStage(_settings(tmp_path)).requires == "analyses"
    assert RolesStage(_settings(tmp_path, audit_model="q")).requires == "audit"
    assert RolesStage(_settings(tmp_path, audit_model="q", prose_model="p")).requires == "resolve"


@pytest.fixture
def env(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit", prose_model="nu-prose",
                         audit_api_base="http://localhost:8460/v1")
    with Catalog.open(settings.catalog_root) as catalog:
        ref = catalog.register(Identifier(neurostore="audit0000001"), evidence)
        catalog.record([
            Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-1",
                    payload=_table(), summary={"tables": 1, "coordinates": 1}),
            Outcome(article_id=ref.id, stage="prose", source="", fingerprint="pr-1",
                    payload={"passages": []}, summary={"coordinates": 0, "analyses": 0}),
        ])
        yield settings, catalog, ref


def _plan(stage, ctx, catalog, ref):
    return stage.plan(ctx, [ref], catalog.artifacts([ref.id], stage.name),
                      catalog.artifacts([ref.id], stage.requires))


def _audit(catalog, ref, *, read="an-1", basis="an-1", fp="au-1", payload=None):
    catalog.record([Outcome(article_id=ref.id, stage="audit", source="", fingerprint=fp,
                            payload=payload or _table(),
                            summary={"tables": 1, "analyses_read": read, "basis": basis})])


def test_resolve_waits_for_the_audit_of_the_analyses_it_would_read(env):
    settings, catalog, ref = env
    ctx = Context(settings, catalog)
    plan = _plan(ResolveStage(settings), ctx, catalog, ref)
    assert (plan.pending, plan.reasons) == ([], {"its tables wait for the audit stage": 1})
    _audit(catalog, ref, read="an-0")
    plan = _plan(ResolveStage(settings), ctx, catalog, ref)
    assert plan.reasons == {"its audit read earlier analyses: it waits for the audit stage": 1}
    _audit(catalog, ref)
    (work,) = _plan(ResolveStage(settings), ctx, catalog, ref).pending
    assert work.upstream.stage == "prose"


def test_an_audit_that_changed_nothing_leaves_resolve_as_the_analyses_made_it(env):
    settings, catalog, ref = env
    ctx = Context(settings, catalog)
    off = _settings(ctx.settings.data_root.parent, prose_model="nu-prose")
    without = _plan(ResolveStage(off), Context(off, catalog), catalog, ref).pending[0].fingerprint
    _audit(catalog, ref)
    assert _plan(ResolveStage(settings), ctx, catalog, ref).pending[0].fingerprint == without
    # An accepted correction is a new reading: what was made from the old one is stale.
    _audit(catalog, ref, basis="au-2", fp="au-2")
    assert _plan(ResolveStage(settings), ctx, catalog, ref).pending[0].fingerprint != without


def test_resolve_reads_the_audited_tables(env):
    settings, catalog, ref = env
    ctx = Context(settings, catalog)
    fixed = _table()
    fixed["t1"]["analyses"][0]["coordinates"][0]["x"] = 22.0
    _audit(catalog, ref, basis="au-1", payload=fixed)
    stage = ResolveStage(settings)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    assert outcome.payload["t1"]["analyses"][0]["coordinates"][0]["x"] == 22.0
    assert outcome.summary["basis"] == "au-1"


def test_roles_without_prose_waits_for_an_audit_of_the_current_analyses(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit")
    with Catalog.open(settings.catalog_root) as catalog:
        ref = catalog.register(Identifier(neurostore="audit0000002"), evidence)
        catalog.record([Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-2",
                                payload=_table(), summary={"tables": 1})])
        _audit(catalog, ref, read="an-1", basis="an-1")
        plan = _plan(RolesStage(settings), Context(settings, catalog), catalog, ref)
        assert plan.pending == [] and "its audit read earlier analyses" in next(iter(plan.reasons))


def test_the_audit_plans_only_analyses_that_hold_tables_and_needs_its_server(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit")
    with Catalog.open(settings.catalog_root) as catalog:
        ref = catalog.register(Identifier(neurostore="audit0000003"), evidence)
        ctx = Context(settings, catalog)
        assert _plan(AuditStage(settings), ctx, catalog, ref).skipped == 1  # nothing read yet
        catalog.record([Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-3",
                                payload={}, summary={"tables": 0})])
        assert _plan(AuditStage(settings), ctx, catalog, ref).skipped == 1
        catalog.record([Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-4",
                                payload=_table(), summary={"tables": 1})])
        assert _plan(AuditStage(settings), ctx, catalog, ref).reasons == {NO_SERVER: 1}
        served = _settings(tmp_path, audit_model="qwen4-audit",
                           audit_api_base="http://localhost:8460/v1")
        (work,) = _plan(AuditStage(served), Context(served, catalog), catalog, ref).pending
        assert work.upstream.fingerprint == "an-4"
