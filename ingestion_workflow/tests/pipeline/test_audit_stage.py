"""The audit stage's place in the chain: when it runs, who reads it, and what stays fresh."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from ingestion_workflow.catalog import Catalog, Outcome
from ingestion_workflow.config import Settings
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline import Context
from ingestion_workflow.pipeline.stages import AUDIT_STAGES, STAGE_ORDER, build, configured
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
    # The stage lists the CLI's repair, the rekey scripts and the report build from.
    assert "audit" not in configured(off) and "audit" in configured(on)


def test_the_report_s_flow_has_the_audit_between_analyses_and_its_readers_when_it_is_on():
    from ingestion_workflow.services.funnel_report import flow_stages, stage_graph

    assert "audit" not in flow_stages(stage_graph(True))
    graph = {node.name: node for node in stage_graph(True, audited=True)}
    assert graph["audit"].upstream == "analyses"
    assert graph["audit"].flag == "tables"  # resolve reads its tables
    assert graph["roles"].upstream == "resolve"
    without_prose = {node.name: node for node in stage_graph(False, audited=True)}
    assert without_prose["roles"].upstream == "audit"
    assert flow_stages(stage_graph(False, audited=True)).index("audit") == (
        flow_stages(stage_graph(False, audited=True)).index("analyses") + 1)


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


# --- The stage against real Qwen4 replies -------------------------------------------------
#
# `table_audit/article/` is one pilot article from the 2026-12-08 catalog copy: its triage
# verdict, the tables of the extraction triage judged (their raw files beside the manifest),
# its title and nu-v24's analyses. The cassette holds Qwen4's replies to the stage's requests
# for it (LS6 job 3656422, served by scripts/audit/ls6-serve-qwen4.sbatch), matched by body
# (but for the reply schema, which they were recorded without).

ARTICLE = Path(__file__).parents[1] / "data" / "table_audit" / "article"


def _qwen4_vcr_config():
    # The recorded server was reached through a tunnel on loopback, which the suite's
    # default config leaves out of cassettes.
    return {"match_on": ["method", "path", "audit_request"], "ignore_hosts": [],
            "allow_playback_repeats": False}


def _seed(catalog, evidence, tmp_path, article=ARTICLE, failed=None):
    """The article of `article`'s manifest in `catalog`; with `failed`, its analyses failed
    with that error instead."""
    import shutil

    manifest = json.loads((article / "manifest.json").read_text())
    ref = catalog.register(Identifier(neurostore="audit0000009"), evidence)
    tables = tmp_path / "tables"
    shutil.copytree(article / "tables", tables)
    extraction = manifest["extraction"]
    for t in extraction["tables"]:
        t["raw_content_path"] = str(tables / t["raw_content_path"])
    source = manifest["triage"]["source"]
    catalog.record([
        Outcome(article_id=ref.id, stage="extract", source=source, fingerprint="ex-1",
                payload=extraction, summary={}),
        Outcome(article_id=ref.id, stage="triage", source="", fingerprint="tr-1",
                payload={}, summary=manifest["triage"]),
        Outcome(article_id=ref.id, stage="metadata", source="", fingerprint="md-1",
                payload={"title": manifest["title"]}, summary={}),
        Outcome.failure(ref.id, "analyses", "", failed, fingerprint="an-9") if failed else
        Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-9",
                payload=manifest["analyses"],
                summary=manifest.get("analyses_summary")
                or {"tables": len(manifest["analyses"])}),
    ])
    return ref, manifest


@pytest.mark.vcr(**_qwen4_vcr_config())
def test_the_stage_keeps_what_the_gate_allows_of_real_qwen4_replies(tmp_path, evidence,
                                                                  monkeypatch):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    with Catalog.open(settings.catalog_root) as catalog:
        ref, manifest = _seed(catalog, evidence, tmp_path)
        ctx = Context(settings, catalog)
        stage = AuditStage(settings)
        (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
        catalog.record([outcome])
        expect = manifest["expect"]
        summary = outcome.summary
        records = catalog.blobs.get(summary["records"])
        assert {t: r["outcome"] for t, r in records.items()} == expect["outcomes"]
        assert summary["asked"] == len(records) and summary["reused"] == 0
        accepted = [t for t, o in expect["outcomes"].items() if o == "accepted"]
        assert summary["accepted"] == sorted(accepted)
        for table in manifest["analyses"]:
            if table in accepted:
                assert outcome.payload[table] != manifest["analyses"][table]
                assert json.loads(records[table]["after"]) == json.loads(
                    json.dumps(records[table]["reply"]["target_json"]))
            else:
                assert outcome.payload[table] == manifest["analyses"][table]
        assert summary["analyses_read"] == "an-9"
        assert summary["basis"] == (outcome.fingerprint if accepted else "an-9")
        # Asked again with the analyses unchanged and a new gate or cut: no model call
        # (the cassette allows each reply once), every reply reused.
        again = Context(settings, catalog, refresh=["audit"])
        (second,) = stage.execute(again, _plan(stage, again, catalog, ref).pending)
        assert (second.summary["asked"], second.summary["reused"]) == (0, len(records))
        assert second.payload == outcome.payload
        # A table read before stays read when the selector no longer chooses it: its accepted
        # fix is kept, not dropped.
        from ingestion_workflow.services.table_audit import selector

        monkeypatch.setattr(selector, "chosen", lambda *a: False)
        (third,) = stage.execute(again, _plan(stage, again, catalog, ref).pending)
        assert (third.summary["asked"], third.summary["reused"]) == (0, len(records))
        assert third.payload == outcome.payload


# --- A reply cut off at its limit: asked again with more room, then the fallback ----------

class _Auditor:
    """Stands in for the Qwen4 client: replies cut off until `room` tokens are allowed."""

    def __init__(self, client, room):
        self.real, self.room, self.budgets = client, room, []

    def request(self, system, user, max_tokens=None):
        return self.real.request(system, user, max_tokens)

    def budget(self, system, user, max_tokens=None):
        return self.real.budget(system, user, max_tokens)

    def ask(self, system, user, max_tokens=None):
        from ingestion_workflow.services.table_audit.client import Reply

        budget = self.real.budget(system, user, max_tokens)
        self.budgets.append(budget)
        if budget < self.room:
            return Reply(content="STEP 1 - ROWS ...", finish="length",
                         completion_tokens=budget, seconds=1.0)
        return Reply(content='{"verdict": "unchanged", "confidence": "high", "doubts": [], '
                             '"changes": [], "target_json": {"space": null, "analyses": []}}',
                     finish="stop", completion_tokens=900, seconds=1.0)


class _Mumbler(_Auditor):
    """Stands in for the Qwen4 client: finishes every reply without a verdict to read."""

    def ask(self, system, user, max_tokens=None):
        from ingestion_workflow.services.table_audit.client import Reply

        self.budgets.append(self.real.budget(system, user, max_tokens))
        return Reply(content="STEP 1 - ROWS ... STEP 3 - the answer is as extracted.",
                     finish="stop", completion_tokens=3000, seconds=1.0)


class _Fumbler(_Auditor):
    """Stands in for the Qwen4 client: says "fixed" and gives no answer object, as it did for
    5x5iumbslavz's table-2 (2026-12-12)."""

    def ask(self, system, user, max_tokens=None):
        from ingestion_workflow.services.table_audit.client import Reply

        self.budgets.append(self.real.budget(system, user, max_tokens))
        return Reply(content='{"verdict": "fixed", "confidence": "high", "doubts": [], '
                             '"changes": ["corrected the coordinate triples"]}',
                     finish="stop", completion_tokens=2864, seconds=1.0)


class _Fallback:
    def __init__(self, error=None):
        self.error, self.asked = error, 0

    def ask(self, system, user):
        from ingestion_workflow.services.table_audit.client import FallbackUnavailable, Reply

        self.asked += 1
        if self.error:
            raise FallbackUnavailable(self.error)
        return Reply(content='{"verdict": "unchanged", "confidence": "low", "doubts": [], '
                             '"changes": [], "target_json": {"space": null, "analyses": []}}',
                     finish="stop", completion_tokens=5000, seconds=2.0)


def _cut_off_run(tmp_path, evidence, room, fallback, **kw):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1, **kw)
    catalog = Catalog.open(settings.catalog_root)
    ref, manifest = _seed(catalog, evidence, tmp_path)
    stage = AuditStage(settings)
    stage._client = _Auditor(stage.client(), room)
    stage._fallback = fallback
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    catalog.record([outcome])
    return settings, catalog, ref, stage, outcome


def test_a_reply_cut_off_is_asked_again_with_the_retry_s_budget(tmp_path, evidence):
    _, catalog, _, stage, outcome = _cut_off_run(tmp_path, evidence, 20000, None)
    records = catalog.blobs.get(outcome.summary["records"])
    assert {r["outcome"] for r in records.values()} == {"unchanged"}
    assert outcome.summary["retried"] == len(records)
    assert stage._client.budgets == [12000, 24000] * len(records)
    (record, *_) = records.values()
    assert [(t["reader"], t["max_tokens"], t["finish"]) for t in record["tries"]] == [
        ("qwen4-audit", 12000, "length"), ("qwen4-audit", 24000, "stop")]
    catalog.close()


def test_a_retry_cut_off_too_goes_to_the_fallback_and_waits_for_it_while_it_is_refused(
        tmp_path, evidence):
    refused = _Fallback("@psyc-aid338-ope-333f18/gpt-6-luna: AuthenticationError: 401")
    settings, catalog, ref, stage, outcome = _cut_off_run(
        tmp_path, evidence, 10 ** 9, refused,
        audit_fallback_model="@psyc-aid338-ope-333f18/gpt-6-luna")
    records = catalog.blobs.get(outcome.summary["records"])
    assert {r["outcome"] for r in records.values()} == {"cut off"}
    assert all("AuthenticationError" in r["fallback_error"] for r in records.values())
    assert outcome.summary["fallback_unavailable"] == refused.asked == len(records)
    assert outcome.payload == json.loads((ARTICLE / "manifest.json").read_text())["analyses"]
    # Next run, the key works: only the fallback is asked; the auditor's two tries are kept.
    working = _Fallback()
    stage._fallback = working
    asked_before = len(stage._client.budgets)
    ctx = Context(settings, catalog, refresh=["audit"])
    (again,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    assert len(stage._client.budgets) == asked_before and working.asked == len(records)
    records = catalog.blobs.get(again.summary["records"])
    assert {r["outcome"] for r in records.values()} == {"unchanged"}
    assert [t["reader"] for t in next(iter(records.values()))["tries"]] == [
        "qwen4-audit", "qwen4-audit", "@psyc-aid338-ope-333f18/gpt-6-luna"]
    catalog.close()


@pytest.mark.vcr(match_on=["method", "scheme", "host", "path"], allow_playback_repeats=False)
def test_a_key_the_gateway_refuses_is_asked_once_per_run():
    """Portkey's answer to the key in beast's pondie .env on 2026-12-08: 401, invalid key."""
    import os

    from ingestion_workflow.services.table_audit.client import FallbackClient, FallbackUnavailable

    settings = Settings(audit_fallback_model="@psyc-aid338-ope-333f18/gpt-6-luna",
                        audit_fallback_api_base="https://api.portkey.ai/v1",
                        audit_fallback_api_key=os.environ.get("AUDIT_FALLBACK_API_KEY", "replay"))
    client = FallbackClient(settings)
    for _ in range(2):  # the cassette holds one answer: the second table asks nothing
        with pytest.raises(FallbackUnavailable, match="AuthenticationError"):
            client.ask("You audit coordinate tables.", "table_serialised:\n#x | #y | #z")


# --- A region-split table: read whatever its score, with what the article says of it ------
#
# `table_audit/article_region/` is Table 4 of nlojiduhek62 (James's example, Right / Left /
# Bilateral banners) from the 2026-12-08 catalog copy; its 27B record is trimmed to the
# table's analyses (`region_split.json`). The text is written here.

REGION = Path(__file__).parents[1] / "data" / "table_audit" / "article_region"
TEXT = ("Introduction\nWorking memory load was varied.\nMethods\nSubjects were right-handed. "
        "No seed or ROI was defined. Each subject did 1-, 2- and 3-back blocks.\nResults\n"
        "Increases during the 2-back task are listed in Table 4. The 3-back increases are in "
        "Table 6.\n")


class _Reader:
    """Stands in for the Qwen4 client: notes each user message, answers "unchanged"."""

    def __init__(self, client):
        self.real, self.users = client, []

    def request(self, system, user, max_tokens=None):
        return self.real.request(system, user, max_tokens)

    def budget(self, system, user, max_tokens=None):
        return self.real.budget(system, user, max_tokens)

    def ask(self, system, user, max_tokens=None):
        from ingestion_workflow.services.table_audit.client import Reply

        self.users.append((system, user))
        return Reply(content='{"verdict": "unchanged", "confidence": "high", "doubts": [], '
                             '"changes": [], "target_json": {"space": null, "analyses": []}}',
                     finish="stop", completion_tokens=900, seconds=1.0)


def _region_run(tmp_path, evidence, **kw):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1,
                         audit_min_score=100.0, **kw)  # no table passes by its score
    catalog = Catalog.open(settings.catalog_root)
    text = tmp_path / "text.md"
    text.write_text(TEXT)
    manifest = json.loads((REGION / "manifest.json").read_text())
    manifest["extraction"]["full_text_path"] = str(text)
    (tmp_path / "region").mkdir()
    (tmp_path / "region" / "manifest.json").write_text(json.dumps(manifest))
    import shutil

    shutil.copytree(REGION / "tables", tmp_path / "region" / "tables")
    ref, _ = _seed(catalog, evidence, tmp_path, tmp_path / "region")
    record = json.loads((Path(__file__).parents[1] / "data" / "table_audit"
                         / "region_split.json").read_text())["records"]["nlojiduhek62"]
    catalog.record([Outcome(article_id=ref.id, stage="record", source="ns-27b",
                            fingerprint="rec-1", payload=record, summary={})])
    stage = AuditStage(settings)
    stage._client = _Reader(stage.client())
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    return catalog, stage, outcome


def test_a_region_split_table_is_read_whatever_its_score_with_the_article_s_context(
        tmp_path, evidence):
    catalog, stage, outcome = _region_run(tmp_path, evidence)
    assert outcome.summary["region"] == outcome.summary["chosen"] == 1
    record = catalog.blobs.get(outcome.summary["records"])
    assert record["tab4"]["region"] and "CONTEXT" in record["tab4"]["modules"]
    ((system, user),) = stage._client.users
    assert "### Article context" in system
    context, table = user.split("table_serialised:")
    assert "Increases during the 2-back task are listed in Table 4." in context
    assert "Table 6." not in context
    assert "- Subjects were right-handed." in context
    assert "Right | Significant BOLD increase during 2-back task, right-hemisphere" in context
    catalog.close()


def test_without_context_a_region_split_table_gets_the_bake_off_s_prompt(tmp_path, evidence):
    from ingestion_workflow.services.table_audit import prompt

    catalog, stage, outcome = _region_run(tmp_path, evidence, audit_context=False)
    assert outcome.summary["region"] == 1
    ((system, user),) = stage._client.users
    assert system.endswith(prompt.PROCEDURE) and "Article context" not in system
    assert "Sentences of the article" not in user
    catalog.close()


# --- A table whose analyses are named by a bare label ---------------------------------------


def test_a_table_named_by_a_bare_label_is_read_whatever_its_score_with_its_module(
        tmp_path, evidence):
    """The pilot article with table 4's analysis renamed "A": no table passes by its score, so
    only table 4 is read, with the bare-label module."""
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1,
                         audit_min_score=100.0)
    catalog = Catalog.open(settings.catalog_root)
    manifest = json.loads((ARTICLE / "manifest.json").read_text())
    manifest["analyses"]["4"]["analyses"][0]["name"] = "A"
    (tmp_path / "short").mkdir()
    (tmp_path / "short" / "manifest.json").write_text(json.dumps(manifest))
    import shutil

    shutil.copytree(ARTICLE / "tables", tmp_path / "short" / "tables")
    ref, _ = _seed(catalog, evidence, tmp_path, tmp_path / "short")
    stage = AuditStage(settings)
    stage._client = _Reader(stage.client())
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    assert outcome.summary["chosen"] == outcome.summary["short_named"] == 1
    record = catalog.blobs.get(outcome.summary["records"])
    assert set(record) == {"4"}
    assert record["4"]["short_named"] and "SHORT_NAME" in record["4"]["modules"]
    ((system, _),) = stage._client.users
    assert "### Analyses named by a bare label" in system
    catalog.close()


def test_a_reply_with_no_verdict_goes_to_the_fallback_without_a_retry(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1,
                         audit_fallback_model="@psyc-aid338-ope-333f18/gpt-6-luna")
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path)
    stage = AuditStage(settings)
    stage._client = _Mumbler(stage.client(), 0)
    refused = _Fallback("gpt-6-luna: codex exec: usage limit")
    stage._fallback = refused
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    catalog.record([outcome])
    records = catalog.blobs.get(outcome.summary["records"])
    # A reply that finished is not asked again with more room; it waits for the fallback.
    assert stage._client.budgets == [12000] * len(records)
    assert {(r["outcome"], r["fallback_for"]) for r in records.values()} == {
        ("no verdict", "no verdict")}
    assert all("usage limit" in r["fallback_error"] for r in records.values())
    # Next run, the fallback answers: only it is asked, and its verdict stands.
    working = _Fallback()
    stage._fallback = working
    again = Context(settings, catalog, refresh=["audit"])
    (second,) = stage.execute(again, _plan(stage, again, catalog, ref).pending)
    assert len(stage._client.budgets) == len(records) and working.asked == len(records)
    records = catalog.blobs.get(second.summary["records"])
    assert {r["outcome"] for r in records.values()} == {"unchanged"}
    assert all(r["reader"] == "@psyc-aid338-ope-333f18/gpt-6-luna" for r in records.values())
    catalog.close()



def test_a_fixed_reply_with_no_answer_object_goes_to_the_fallback(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1,
                         audit_fallback_model="@psyc-aid338-ope-333f18/gpt-6-luna")
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path)
    stage = AuditStage(settings)
    stage._client = _Fumbler(stage.client(), 0)
    stage._fallback = working = _Fallback()
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    records = catalog.blobs.get(outcome.summary["records"])
    assert working.asked == len(records) > 0
    assert {(r["outcome"], r["fallback_for"], r["auditor_outcome"], r["reader"])
            for r in records.values()} == {
        ("unchanged", "bad target", "bad target", "@psyc-aid338-ope-333f18/gpt-6-luna")}
    catalog.close()


def test_turning_the_fallback_on_reuses_the_auditor_s_replies_and_asks_it_only_for_the_rest(
        tmp_path, evidence):
    """The production run's first 2,017 articles were audited with no fallback; 279 replies had
    nothing to read (2026-12-09). Turned on, the fallback reads those, and the auditor's 3,982
    replies are not asked again."""
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path)
    stage = AuditStage(settings)
    stage._client = _Mumbler(stage.client(), 0)
    ctx = Context(settings, catalog)
    (first,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    catalog.record([first])
    records = catalog.blobs.get(first.summary["records"])
    assert {r["outcome"] for r in records.values()} == {"no verdict"}
    on = settings.model_copy(update={"audit_fallback_model": "@psyc-aid338-ope-333f18/gpt-6-luna"})
    again = AuditStage(on)
    again._client = _Mumbler(again.client(), 0)
    working = _Fallback()
    again._fallback = working
    ctx = Context(on, catalog)
    (work,) = _plan(again, ctx, catalog, ref).pending  # its fingerprint names the fallback
    (second,) = again.execute(ctx, [work])
    assert again._client.budgets == [] and working.asked == len(records)
    assert second.summary["reused"] == len(records)
    records = catalog.blobs.get(second.summary["records"])
    assert {(r["outcome"], r["reader"]) for r in records.values()} == {
        ("unchanged", "@psyc-aid338-ope-333f18/gpt-6-luna")}
    catalog.close()

# --- A table nu left empty: read from an empty answer when it looks like a coordinate table ---
#
# `table_audit/article_empty/` is lwtinmhrvqbr (production catalog, 2026-12-09): nu-v24 could not
# read its Table 3 (MNI peaks under x/y/z columns; "no JSON object in 9917 characters"), and it
# is the article's only table kept here, so its analyses hold no table at all.

EMPTY = Path(__file__).parents[1] / "data" / "table_audit" / "article_empty"


class _Filler(_Auditor):
    """Stands in for the Qwen4 client: answers "fixed" with points of the table it is shown,
    `pick` choosing three consecutive numbers of each coordinate row."""

    def __init__(self, client, pick):
        super().__init__(client, 0)
        self.pick, self.systems = pick, []

    def ask(self, system, user, max_tokens=None):
        from ingestion_workflow.services.table_audit.client import Reply
        from ingestion_workflow.services.table_audit.gate import table_lines

        self.systems.append(system)
        table = user.split("table_serialised:\n", 1)[1].split("\n\nThe extraction model", 1)[0]
        rows = [n for n in table_lines(table) if len(n) >= 5][:3]
        points = [self.pick(n) + ["Z", None, None] for n in rows]
        answer = {"space": "MNI", "analyses": [{"name": "group x session", "measure": None,
                                                "points": points}]}
        return Reply(content=json.dumps({"verdict": "fixed", "confidence": "high", "doubts": [],
                                         "changes": ["read the table"], "target_json": answer}),
                     finish="stop", completion_tokens=2000, seconds=1.0)


def _empty_run(tmp_path, evidence, pick):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, EMPTY)
    stage = AuditStage(settings)
    stage._client = _Filler(stage.client(), pick)
    ctx = Context(settings, catalog)
    plan = _plan(stage, ctx, catalog, ref)
    assert len(plan.pending) == 1  # an article whose analyses hold no table is still read
    (outcome,) = stage.execute(ctx, plan.pending)
    return catalog, stage, outcome


def test_a_coordinate_table_nu_could_not_read_is_filled_from_an_empty_answer(tmp_path, evidence):
    from ingestion_workflow.pipeline.stages.sync import readings_with_fills

    # x, y, z are the three numbers after the cluster size: "L | 1128 | -28 | -74 | -34 | 5.37".
    catalog, stage, outcome = _empty_run(tmp_path, evidence, lambda n: n[-4:-1])
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["empty"]) == ("accepted", "unreadable answer")
    assert "EMPTY" in record["modules"] and "left empty" in stage._client.systems[0]
    table = outcome.payload["tbl0003"]
    assert [c["x"] for c in table["analyses"][0]["coordinates"]] == [-28.0, 18.0, -52.0]
    assert outcome.summary["filled"] == {"tbl0003": "coordinates"}
    assert outcome.summary["tables"] == 1 and outcome.summary["basis"] == outcome.fingerprint
    # The paper parse reads the table as the audit filled it, not as unread.
    analyses = catalog.artifacts([outcome.article_id], "analyses")[outcome.article_id][""]
    catalog.record([outcome])
    audit = catalog.artifacts([outcome.article_id], "audit")[outcome.article_id][""]
    assert readings_with_fills(analyses, audit) == ({"tbl0003": "coordinates"}, None)
    # And the upload gate reads it as read: unread, it held the paper back.
    from ingestion_workflow.pipeline.upstream import Kind, tables_reading

    ctx = Context(stage.settings, catalog)
    assert tables_reading(ctx, outcome.article_id, analyses, None).kind is Kind.UNKNOWN
    assert tables_reading(ctx, outcome.article_id, analyses, audit).kind is Kind.HOLDS
    catalog.close()


# --- Analyses that failed because no table's answer could be read --------------------------
#
# lwtinmhrvqbr as nu-v24 left it on 2026-12-08 (`EMPTY`, before `analyses_summary` was recorded):
# its one table read gave no JSON object, so `CreateAnalysesService.run` raised and the article's
# analyses failed. The audit reads that table as it reads an unreadable table of OK analyses.

UNREADABLE = ("UnreadableAnswer: no JSON object in 9917 characters of output; constrained: no "
              "JSON object in 9917 characters of output")


def _failed_run(tmp_path, evidence, pick):
    settings = _settings(tmp_path, audit_model="qwen4-audit", prose_model="nu-prose",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, EMPTY, failed=UNREADABLE)
    catalog.record([Outcome(article_id=ref.id, stage="prose", source="", fingerprint="pr-1",
                            payload={"passages": []}, summary={"coordinates": 0, "analyses": 0})])
    stage = AuditStage(settings)
    stage._client = _Filler(stage.client(), pick)
    ctx = Context(settings, catalog)
    (work,) = _plan(stage, ctx, catalog, ref).pending
    (outcome,) = stage.execute(ctx, [work])
    catalog.record([outcome])
    return settings, catalog, ctx, ref, work, outcome


def _reads(ctx, catalog, ref):
    from ingestion_workflow.pipeline.stages.sync import readings_with_fills
    from ingestion_workflow.pipeline.upstream import tables_reading

    analyses = catalog.artifacts([ref.id], "analyses")[ref.id][""]
    audit = catalog.artifacts([ref.id], "audit")[ref.id][""]
    return tables_reading(ctx, ref.id, analyses, audit), readings_with_fills(analyses, audit)


def test_analyses_that_failed_on_unreadable_answers_are_read_by_the_audit(tmp_path, evidence,
                                                                          monkeypatch):
    from ingestion_workflow.pipeline.stages import audit
    from ingestion_workflow.pipeline.upstream import Kind

    settings, catalog, ctx, ref, work, outcome = _failed_run(
        tmp_path, evidence, lambda n: n[-4:-1])
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["empty"]) == ("accepted", "unreadable answer")
    assert [c["x"] for c in outcome.payload["tbl0003"]["analyses"][0]["coordinates"]] == [
        -28.0, 18.0, -52.0]
    assert outcome.summary["filled"] == {"tbl0003": "coordinates"}
    assert "unread" not in outcome.summary and outcome.summary["analyses_read"] == "an-9"
    # Only such articles' audits carry UNREAD_VERSION.
    analyses = catalog.artifacts([ref.id], "analyses")[ref.id][""]
    fp = work.fingerprint
    monkeypatch.setattr(audit, "UNREAD_VERSION", "another")
    assert AuditStage(settings).fingerprint_for(analyses) != fp
    monkeypatch.undo()
    # Resolve reads the audit in the failed analyses' place; the upload gate and the paper
    # parse read the table as filled.
    stage = ResolveStage(settings)
    (resolved,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    assert resolved.payload["tbl0003"]["analyses"][0]["coordinates"][0]["x"] == -28.0
    reading, readings = _reads(ctx, catalog, ref)
    assert reading.kind is Kind.HOLDS
    assert readings == ({"tbl0003": "coordinates"}, None)
    catalog.close()


def test_a_failed_article_whose_tables_the_audit_did_not_fill_stays_unread(tmp_path, evidence):
    from ingestion_workflow.pipeline.upstream import Kind

    # Cluster size, x, y: refused as off the x/y/z columns.
    settings, catalog, ctx, ref, _, outcome = _failed_run(tmp_path, evidence, lambda n: n[-5:-2])
    assert outcome.payload == {} and outcome.summary["tables"] == 0
    assert outcome.summary["unread"] == {"tbl0003": "unreadable answer"}
    reading, readings = _reads(ctx, catalog, ref)
    assert reading.kind is Kind.UNKNOWN and "unreadable answer" in reading.why
    assert readings == (None, {"tbl0003": "unreadable answer"})
    # Resolve reads the prose alone, as it did before the audit read these analyses.
    tables, waits = ResolveStage(settings).tables(
        catalog.artifacts([ref.id], "analyses")[ref.id][""],
        catalog.artifacts([ref.id], "audit")[ref.id][""])
    assert waits is None and tables.summary["tables"] == 0
    catalog.close()


def test_analyses_that_failed_otherwise_still_block_the_audit(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1")
    with Catalog.open(settings.catalog_root) as catalog:
        ref, _ = _seed(catalog, evidence, tmp_path, EMPTY,
                       failed="the extraction triage judged is gone")
        plan = _plan(AuditStage(settings), Context(settings, catalog), catalog, ref)
        assert plan.pending == [] and plan.blocked


# --- A table nu could not read that Qwen4 does not fill goes to the fallback -----------------
#
# James, 2026-12-10: "if qwen4 can't audit the table, then pass to codex to fill it out".

def _fill_run(tmp_path, evidence, auditor, fallback, failed=None):
    settings = _settings(tmp_path, audit_model="qwen4-audit", audit_workers=1,
                         audit_api_base="http://localhost:8460/v1",
                         audit_fallback_model="@gateway/fallback-model")
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, EMPTY, failed=failed)
    stage = AuditStage(settings)
    stage._client = auditor(stage.client())
    stage._fallback = fallback(stage.client()) if callable(fallback) else fallback
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    catalog.record([outcome])
    return settings, catalog, ctx, ref, stage, outcome


def _xyz_filler(client):
    return _Filler(client, lambda n: n[-4:-1])


def test_a_table_nu_could_not_read_that_qwen4_leaves_unfilled_is_filled_by_the_fallback(
        tmp_path, evidence):
    # Qwen4 says the empty answer is right; the fallback reads the table's peaks.
    settings, catalog, ctx, ref, stage, outcome = _fill_run(
        tmp_path, evidence, lambda c: _Auditor(c, 0), _xyz_filler, failed=UNREADABLE)
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["fallback_for"], record["auditor_outcome"]) == (
        "accepted", "not filled", "unchanged")
    assert record["reader"] == "@gateway/fallback-model"
    assert [tr["reader"] for tr in record["tries"]] == ["qwen4-audit", "@gateway/fallback-model"]
    assert outcome.summary["filled"] == {"tbl0003": "coordinates"}
    assert (outcome.summary["fallback"], outcome.summary["asked"]) == (1, 1)
    # Asked again: both replies reused, no model asked.
    stage._client, stage._fallback = _Auditor(stage.client(), 0), _Fallback(error="not again")
    again = Context(settings, catalog, refresh=["audit"])
    (second,) = stage.execute(again, _plan(stage, again, catalog, ref).pending)
    assert (second.summary["reused"], second.summary.get("fallback", 0)) == (1, 0)
    assert stage._client.budgets == [] and stage._fallback.asked == 0
    assert second.payload == outcome.payload
    catalog.close()


def test_a_table_nu_could_not_read_too_long_for_qwen4_is_read_by_the_fallback_alone(
        tmp_path, evidence, monkeypatch):
    from ingestion_workflow.pipeline.stages import audit

    monkeypatch.setattr(audit, "MAX_TABLE_CHARS", 100)
    _, catalog, _, _, stage, outcome = _fill_run(
        tmp_path, evidence, lambda c: _Auditor(c, 0), _xyz_filler)
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["fallback_for"], record["auditor_outcome"]) == (
        "accepted", "too long", "too long")
    assert stage._client.budgets == []  # Qwen4 was never asked
    assert outcome.summary["too_long"] == 1 and outcome.summary["filled"] == {
        "tbl0003": "coordinates"}
    catalog.close()


def test_a_refused_fallback_leaves_the_table_unfilled_and_is_asked_next_run(tmp_path, evidence):
    settings, catalog, ctx, ref, stage, outcome = _fill_run(
        tmp_path, evidence, lambda c: _Auditor(c, 0), _Fallback(error="usage limit"))
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["fallback_for"], record["fallback_error"]) == (
        "unchanged", "not filled", "usage limit")
    assert "tbl0003" not in outcome.payload and outcome.summary["fallback_unavailable"] == 1
    stage._fallback = _xyz_filler(stage.client())
    again = Context(settings, catalog, refresh=["audit"])
    (second,) = stage.execute(again, _plan(stage, again, catalog, ref).pending)
    assert second.summary["fallback"] == 1 and second.summary["filled"] == {
        "tbl0003": "coordinates"}
    catalog.close()


def test_a_new_reply_that_would_empty_a_table_an_earlier_audit_filled_keeps_the_earlier_one(
        tmp_path, evidence, monkeypatch):
    # James, 2026-12-12: of 857 tables asked again after the prompt changed, 17 lost every
    # point an earlier audit had read (all printed in their tables).
    from ingestion_workflow.services.table_audit import prompt

    settings, catalog, ctx, ref, stage, outcome = _fill_run(
        tmp_path, evidence, lambda c: _Auditor(c, 0), _xyz_filler, failed=UNREADABLE)
    filled = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert filled["outcome"] == "accepted" and outcome.summary["filled"] == {
        "tbl0003": "coordinates"}
    # A changed prompt asks again; Qwen4 and the fallback both leave the table empty.
    system_prompt = prompt.system_prompt
    monkeypatch.setattr(prompt, "system_prompt",
                        lambda item: (system_prompt(item)[0] + "\nRevised.", system_prompt(item)[1]))
    stage._client, stage._fallback = _Auditor(stage.client(), 0), _Fallback()
    again = Context(settings, catalog, refresh=["audit"])
    (second,) = stage.execute(again, _plan(stage, again, catalog, ref).pending)
    record = catalog.blobs.get(second.summary["records"])["tbl0003"]
    assert second.summary["asked"] == 1 and stage._fallback.asked == 1
    assert (record["outcome"], record["kept_earlier"]) == ("accepted", "unchanged")
    assert record["reply"] == filled["reply"] and record["key"] != filled["key"]
    assert second.summary["kept_earlier"] == 1 and second.payload == outcome.payload
    catalog.close()


def test_only_tables_nu_could_not_read_go_to_the_fallback_when_qwen4_reads_them(
        tmp_path, evidence):
    # Every reply of the pilot article's smelly tables reads "unchanged": none goes on.
    fallback = _Fallback()
    _, catalog, _, _, outcome = _cut_off_run(tmp_path, evidence, 0, fallback,
                                             audit_fallback_model="@gateway/fallback-model")
    assert outcome.summary["asked"] > 0 and fallback.asked == 0
    catalog.close()


def test_the_fill_version_changes_only_articles_with_a_table_nu_could_not_read(
        tmp_path, evidence, monkeypatch):
    from ingestion_workflow.pipeline.stages import audit

    on = _settings(tmp_path, audit_model="qwen4-audit",
                   audit_fallback_model="@gateway/fallback-model")
    with Catalog.open(on.catalog_root) as catalog:
        ref, _ = _seed(catalog, evidence, tmp_path, EMPTY)
        unreadable = catalog.artifacts([ref.id], "analyses")[ref.id][""]
        catalog.record([Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-1",
                                payload=_table(), summary={"tables": 1})])
        full = catalog.artifacts([ref.id], "analyses")[ref.id][""]
    off = AuditStage(_settings(tmp_path, audit_model="qwen4-audit"))
    before = (AuditStage(on).fingerprint_for(full), AuditStage(on).fingerprint_for(unreadable),
              off.fingerprint_for(unreadable))
    monkeypatch.setattr(audit, "FILL_VERSION", "another")
    after = (AuditStage(on).fingerprint_for(full), AuditStage(on).fingerprint_for(unreadable),
             off.fingerprint_for(unreadable))
    assert before[0] == after[0] and before[2] == after[2] and before[1] != after[1]


def test_a_fill_off_the_table_s_xyz_columns_is_refused(tmp_path, evidence):
    # Cluster size, x, y: three consecutive numbers of a row, so the gate's own check passes.
    catalog, _, outcome = _empty_run(tmp_path, evidence, lambda n: n[-5:-2])
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["gate"]) == ("rejected", "point not under the table's "
                                                               "x/y/z columns")
    assert "tbl0003" not in outcome.payload and "filled" not in outcome.summary
    catalog.close()


def _lost_run(tmp_path, evidence, monkeypatch, uploaded):
    """`_empty_run` with `coordinate_table` refusing the table, as it does for most of the
    tables nu-v24 read as holding no coordinates (17 of 2,718 on 2026-12-09)."""
    from ingestion_workflow.services.table_audit import context

    monkeypatch.setattr(context, "coordinate_table", lambda *a: False)
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, EMPTY)
    if uploaded:
        catalog.record([Outcome(article_id=ref.id, stage="upload", source="", fingerprint="up-1",
                                payload={}, summary={"analyses": 4})])
    stage = AuditStage(settings)
    stage._client = _Filler(stage.client(), lambda n: n[-4:-1])
    ctx = Context(settings, catalog)
    (work,) = _plan(stage, ctx, catalog, ref).pending
    (outcome,) = stage.execute(ctx, [work])
    return catalog, stage, work, outcome


def test_an_uploaded_article_that_lost_its_coordinates_has_every_empty_table_read(
        tmp_path, evidence, monkeypatch):
    catalog, stage, work, outcome = _lost_run(tmp_path, evidence, monkeypatch, uploaded=True)
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["lost"]) == ("accepted", True)
    assert outcome.summary["filled"] == {"tbl0003": "coordinates"}
    assert outcome.summary["lost"] == 1 and outcome.summary["tables"] == 1
    analyses = catalog.artifacts([work.article_id], "analyses")[work.article_id][""]
    assert work.fingerprint == stage.fingerprint_for(analyses, lost=True)
    assert work.fingerprint != stage.fingerprint_for(analyses)
    catalog.close()


def test_a_table_nu_could_not_read_is_read_though_it_does_not_look_like_a_coordinate_table(
        tmp_path, evidence, monkeypatch):
    # A never-uploaded article: not read as lost, so `coordinate_table` would decide; but nu's
    # answer to the table could not be read, and such a table is read whatever it looks like
    # (za2ruew2gtou's Table 2: peaks under x | y | z, a caption naming no coordinates).
    catalog, stage, work, outcome = _lost_run(tmp_path, evidence, monkeypatch, uploaded=False)
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["empty"]) == ("accepted", "unreadable answer")
    assert outcome.summary.get("lost", 0) == 0 and outcome.summary["filled"] == {"tbl0003": "coordinates"}
    analyses = catalog.artifacts([work.article_id], "analyses")[work.article_id][""]
    assert work.fingerprint == stage.fingerprint_for(analyses)
    catalog.close()


# --- A table nu left empty that reports only null results: filled with named empty analyses ---
#
# lwtinmhrvqbr's Table 3 (`EMPTY`) with its markup replaced: an HTML table whose rows below the
# header are a banner and two contrasts reading "No significant clusters" and "None", and, for the
# refusals, rziduqciuj4d's Table 6 shape (a result row without coordinates beside "None" rows).

NULL_ONLY_HTML = (
    "<table><thead><tr><th>Contrast</th><th>Region</th><th>x</th><th>y</th><th>z</th><th>T</th>"
    "</tr></thead><tbody><tr><td colspan='6'>Patients</td></tr>"
    "<tr><td>Patients &gt; Controls</td><td colspan='5'>No significant clusters</td></tr>"
    "<tr><td>Controls &gt; Patients</td><td colspan='5'>None</td></tr></tbody></table>")
RESULTS_AND_NONE_HTML = (
    "<table><thead><tr><th></th><th>Cluster size</th><th>Maximum t-value</th>"
    "<th>Anatomical regions</th></tr></thead><tbody><tr><td colspan='4'>Males</td></tr>"
    "<tr><td>CAG</td><td>104</td><td>3.82</td><td>Supp_Motor_Area_L (102)</td></tr>"
    "<tr><td>Left 2D:4D</td><td colspan='3'>None</td></tr>"
    "<tr><td>Right 2D:4D</td><td colspan='3'>None</td></tr></tbody></table>")
NULL_CAPTION = "Regions of activation (MNI coordinates) for the group contrasts."


class _Nuller(_Auditor):
    """Stands in for the Qwen4 client: answers "fixed" with `answer`."""

    def __init__(self, client, answer):
        super().__init__(client, 0)
        self.answer, self.systems = answer, []

    def ask(self, system, user, max_tokens=None):
        from ingestion_workflow.services.table_audit.client import Reply

        self.systems.append(system)
        return Reply(content=json.dumps({"verdict": "fixed", "confidence": "high", "doubts": [],
                                         "changes": ["named the null contrasts"],
                                         "target_json": self.answer}),
                     finish="stop", completion_tokens=2000, seconds=1.0)


def _null_run(tmp_path, evidence, markup, names, uploaded=False):
    """`EMPTY` with Table 3's markup replaced by `markup` (its own space and coordinates gone)
    and the auditor naming `names` with no points, in MNI."""
    import shutil

    article = tmp_path / "article"
    shutil.copytree(EMPTY, article)
    (article / "tables" / "tbl0003.xml").write_text(markup)
    manifest = json.loads((article / "manifest.json").read_text())
    (table,) = manifest["extraction"]["tables"]
    table.update(caption=NULL_CAPTION, footer="", space=None, coordinates=[])
    (article / "manifest.json").write_text(json.dumps(manifest))
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, article)
    if uploaded:
        catalog.record([Outcome(article_id=ref.id, stage="upload", source="", fingerprint="up-1",
                                payload={}, summary={"analyses": 4})])
    stage = AuditStage(settings)
    stage._client = _Nuller(stage.client(), {
        "space": "MNI", "analyses": [{"name": n, "measure": None, "points": []} for n in names]})
    ctx = Context(settings, catalog)
    (work,) = _plan(stage, ctx, catalog, ref).pending
    (outcome,) = stage.execute(ctx, [work])
    return catalog, stage, outcome


def test_an_empty_table_of_null_results_is_filled_with_its_named_null_contrasts_and_space(
        tmp_path, evidence):
    from ingestion_workflow.pipeline.stages.sync import readings_with_fills

    catalog, stage, outcome = _null_run(tmp_path, evidence, NULL_ONLY_HTML,
                                        ["Patients > Controls", "Controls > Patients"])
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["null_only"]) == ("accepted", True)
    assert "NULL_ONLY" in record["modules"] and "EMPTY" not in record["modules"]
    assert "reports only null results" in stage._client.systems[0]
    table = outcome.payload["tbl0003"]
    assert [(a["name"], a["coordinates"]) for a in table["analyses"]] == [
        ("Patients > Controls", []), ("Controls > Patients", [])]
    assert table["coordinate_space"] == "MNI"
    assert outcome.summary["filled"] == {"tbl0003": "contrasts_without_coordinates"}
    assert (outcome.summary["tables"], outcome.summary["coordinates"]) == (1, 0)
    assert outcome.summary["null_only"] == 1
    analyses = catalog.artifacts([outcome.article_id], "analyses")[outcome.article_id][""]
    catalog.record([outcome])
    audit = catalog.artifacts([outcome.article_id], "audit")[outcome.article_id][""]
    assert readings_with_fills(analyses, audit) == (
        {"tbl0003": "contrasts_without_coordinates"}, None)
    catalog.close()


def test_an_empty_null_analysis_named_as_the_table_does_not_print_it_is_refused(
        tmp_path, evidence):
    for names in (["Patients > Healthy volunteers"], ["None"], [""]):
        catalog, _, outcome = _null_run(tmp_path / str(len(names[0])), evidence, NULL_ONLY_HTML,
                                        names)
        record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
        assert (record["outcome"], record["gate"]) == ("rejected", "would empty the table")
        assert "tbl0003" not in outcome.payload and "filled" not in outcome.summary
        catalog.close()


def test_an_all_empty_fill_of_a_table_with_results_but_no_coordinates_is_refused(
        tmp_path, evidence):
    # Read only because the article lost its coordinates; its null rows sit beside a result.
    catalog, stage, outcome = _null_run(tmp_path, evidence, RESULTS_AND_NONE_HTML,
                                        ["Left 2D:4D", "Right 2D:4D"], uploaded=True)
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["gate"]) == ("rejected", "would empty the table")
    assert "null_only" not in record and "EMPTY" in record["modules"]
    assert "tbl0003" not in outcome.payload and "filled" not in outcome.summary
    catalog.close()


def test_an_all_empty_fill_of_a_coordinate_table_is_refused(tmp_path, evidence):
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, EMPTY)
    stage = AuditStage(settings)
    stage._client = _Nuller(stage.client(), {"space": "MNI", "analyses": [
        {"name": "group x session", "measure": None, "points": []}]})
    ctx = Context(settings, catalog)
    (outcome,) = stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)
    record = catalog.blobs.get(outcome.summary["records"])["tbl0003"]
    assert (record["outcome"], record["gate"]) == ("rejected", "would empty the table")
    catalog.close()


def test_null_only_tables_change_only_the_fingerprints_of_articles_with_an_empty_table(
        tmp_path, evidence, monkeypatch):
    from ingestion_workflow.pipeline.stages import audit

    settings = _settings(tmp_path, audit_model="qwen4-audit")
    with Catalog.open(settings.catalog_root) as catalog:
        ref, _ = _seed(catalog, evidence, tmp_path, EMPTY)
        empty = catalog.artifacts([ref.id], "analyses")[ref.id][""]
        held = Outcome(article_id=ref.id, stage="analyses", source="", fingerprint="an-1",
                       payload=_table(), summary={"tables": 1, "readings": {"t1": "coordinates"}})
        catalog.record([held])
        full = catalog.artifacts([ref.id], "analyses")[ref.id][""]
    stage = AuditStage(settings)
    before = (stage.fingerprint_for(full), stage.fingerprint_for(empty),
              stage.fingerprint_for(empty, lost=True))
    monkeypatch.setattr(audit, "NULL_VERSION", "another")
    after = (stage.fingerprint_for(full), stage.fingerprint_for(empty),
             stage.fingerprint_for(empty, lost=True))
    assert before[0] == after[0]
    assert before[1] != after[1] and before[2] != after[2]


def test_the_longest_tables_are_read_first(tmp_path, evidence):
    """Started last, the longest tables leave the server idle at a batch's end (2026-12-09: 0-2
    of 48 requests in flight while the first 500 articles waited on their slowest tables)."""
    import shutil

    article = tmp_path / "article"
    shutil.copytree(ARTICLE, article)
    manifest = json.loads((article / "manifest.json").read_text())
    # Table 5 comes last in the payload; a comment makes its markup the longest.
    with open(article / "tables" / "5.html", "a") as fh:
        fh.write("<!--" + "x" * 10_000 + "-->")
    settings = _settings(tmp_path, audit_model="qwen4-audit",
                         audit_api_base="http://localhost:8460/v1", audit_workers=1)
    catalog = Catalog.open(settings.catalog_root)
    ref, _ = _seed(catalog, evidence, tmp_path, article)
    stage = AuditStage(settings)
    read = []
    stage._table = lambda job, t, counts: read.append(t.key)
    ctx = Context(settings, catalog)
    list(stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending))
    sizes = {t["table_id"]: (article / "tables" / t["raw_content_path"]).stat().st_size
             for t in manifest["extraction"]["tables"]}
    assert read == sorted(sizes, key=sizes.get, reverse=True) == ["5", "3", "4"]
    catalog.close()
