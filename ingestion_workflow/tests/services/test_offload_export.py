"""`ingest offload export`: the bundle's requests are the ones the ns extraction sent.

The paper is a real one: article 26klegjq7mhi, as ns-pond holds it on beast (its parse,
parsed paper and ACE text), and the body its 2026-10-31 run sent for it (shard s114).
"""

from __future__ import annotations

import json
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from ingestion_workflow.catalog import Catalog, Outcome, Status
from ingestion_workflow.config import Settings
from ingestion_workflow.pipeline import Context
from ingestion_workflow.pipeline.stages.offloaded import RecordStage
from ingestion_workflow.services.offload.contract import BundleDir, load_spec
from ingestion_workflow.services.offload.export import (
    NO_ANALYSES,
    NOT_A_RECORD,
    OVER,
    TEXT_MOVED,
    export,
    shard,
)
from ingestion_workflow.services.offload.importer import import_run
from pondie_astra import prompt

DATA = Path(__file__).resolve().parents[1] / "data" / "offload"
SPEC = load_spec(Path(__file__).resolve().parents[3] / "configs" / "offload" / "ns-27b-e.json")
SENT = json.loads((DATA / "26klegjq7mhi.body.json").read_text())
RECORD = json.loads((DATA / "26klegjq7mhi.extraction.json").read_text())
ARTICLE = "26klegjq7mhi"
NOW = datetime(2026, 11, 4, 15, 0, tzinfo=timezone.utc)


@pytest.fixture()
def fake_tokens(monkeypatch):
    """A stand-in token count (characters / 4), so the tests need no tokenizer."""
    monkeypatch.setattr(prompt, "ntok", lambda s: len(s) // 4)


def _paper(root: Path, name: str) -> Path:
    paper = root / name
    shutil.copytree(DATA / "paper-26klegjq7mhi", paper)
    return paper


@pytest.fixture()
def ctx(tmp_path):
    settings = Settings(data_root=tmp_path / "data", cache_root=tmp_path / "cache",
                        catalog_root=tmp_path / "cat", ns_pond_root=tmp_path / "pond")
    with Catalog.open(settings.catalog_root) as catalog:
        yield Context(settings, catalog, retry_after=timedelta(hours=24))


def _synced(ctx, article_id: str, paper: Path) -> None:
    ctx.catalog._conn.execute("INSERT INTO articles(id, created_at) VALUES(?, '2026-01-01')",
                              (article_id,))
    ctx.catalog.record([Outcome(article_id, "sync", "", Status.OK, "sync-fp",
                                summary={"path": str(paper), "parse_id": "p1", "analyses": 1,
                                         "base_study_id": "tS8tSUXeybTo"})])


def _rows(bundle: Path):
    held = BundleDir(bundle)
    return [json.loads(line) for s in held.bundle().shards
            for line in held.inputs(s.name).read_text().splitlines()]


def test_the_request_is_the_one_the_ns_extraction_sent(ctx, tmp_path, fake_tokens):
    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    report = export(ctx, SPEC, "vista", workers=1, now=NOW)
    (row,) = _rows(report.bundle)
    assert row["content"] == SENT["prompt"] + prompt.TEMPLATE_SUFFIX + SENT["template"]
    assert row["chat_template_kwargs"] == {"enable_thinking": False}
    assert row["text_sha256"] == json.loads(
        (DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())["text_sha256"]
    assert row["parse_keys"] == ["analysis#840c7bec806dd3ad"]
    bundle = BundleDir(report.bundle).bundle()
    assert bundle.bundle_id == "ns-27b-e-20261104-1500"
    assert bundle.run["run_id"] == _spec_run().minted_id
    assert bundle.run["adapter"] == SPEC.adapter and bundle.run["machine"] == "vista"


def _spec_run(**kwargs):
    from ingestion_workflow.catalog import Run, RunKind

    return Run("", RunKind.MODEL, SPEC.stage, SPEC.source, version=SPEC.version,
               model=SPEC.model, adapter=SPEC.adapter, prompt_version=SPEC.prompt_version,
               schema_version=SPEC.schema_version, **kwargs)


def test_the_spec_makes_the_run_the_backfill_kept():
    """The 2026-10-28..31 waves ran this model on this prompt, so a rerun joins them."""
    import importlib.util

    path = Path(__file__).resolve().parents[3] / "scripts" / "offload_backfill.py"
    loaded = importlib.util.spec_from_file_location("offload_backfill", path)
    backfill = importlib.util.module_from_spec(loaded)
    loaded.loader.exec_module(backfill)
    from ingestion_workflow.catalog import Run, RunKind

    kept = Run(**{**backfill.RECORD_RUN, "run_id": "", "kind": RunKind.MODEL})
    assert kept.identity == _spec_run().identity
    # ev1 was sent each record as it was extracted; the catalog sends it with its keys
    # sorted, so that is another prompt, and another run
    ev1 = Run(**{**backfill.EVIDENCE_RUN, "run_id": "", "kind": RunKind.MODEL})
    assert ev1.adapter == EV1_SPEC.adapter and ev1.prompt_version != EV1_SPEC.prompt_version


def test_a_rerun_of_missing_papers_is_the_kept_run(ctx, tmp_path, fake_tokens):
    from dataclasses import replace

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    first = _spec_run(machine="vista gh (GH200)", created_at="2026-10-28")
    ctx.catalog.record_run(replace(first, run_id="ns-27b-e-kept"))  # it never had this paper
    bundle = BundleDir(export(ctx, SPEC, "ls6", workers=1, now=NOW).bundle).bundle()
    assert bundle.run["run_id"] == "ns-27b-e-kept" and bundle.run["created_at"] == "2026-10-28"
    assert bundle.machine == "ls6" and bundle.run["machine"] == "vista gh (GH200)"


def test_the_token_count_is_the_one_the_shards_were_cut_by(ctx, tmp_path):
    try:
        prompt.tokenizer()
    except Exception:  # noqa: BLE001 - no NuExtract3 tokenizer in this environment
        pytest.skip("NuExtract3's tokenizer is not cached here")
    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    (row,) = _rows(export(ctx, SPEC, "vista", workers=1, now=NOW).bundle)
    assert row["n_input_tokens"] == SENT["n_input_tokens"] == 15089
    assert row["max_tokens"] == min(SPEC.serve.max_tokens,
                                    SPEC.serve.max_len - 15089 - SPEC.serve.reserve)


def test_a_paper_whose_text_moved_is_left_out(ctx, tmp_path, fake_tokens):
    paper = _paper(tmp_path / "pond", ARTICLE)
    (paper / "processed/ace/text.txt").write_text("another text")
    _synced(ctx, ARTICLE, paper)
    report = export(ctx, SPEC, "vista", workers=1, now=NOW)
    assert report.bundle is None and report.left_out == {TEXT_MOVED: 1}


def test_a_parse_without_analyses_is_left_out(ctx, tmp_path, fake_tokens):
    paper = _paper(tmp_path / "pond", ARTICLE)
    parse = json.loads((paper / "parse/coordinate_parse.json").read_text())
    (paper / "parse/coordinate_parse.json").write_text(json.dumps(dict(parse, analyses=[])))
    _synced(ctx, ARTICLE, paper)
    assert export(ctx, SPEC, "vista", workers=1, now=NOW).left_out == {NO_ANALYSES: 1}


def test_a_request_over_the_limit_is_skipped_not_sent(ctx, tmp_path, fake_tokens):
    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    report = export(ctx, SPEC.model_copy(update={"max_input_tokens": 100}), "vista",
                    workers=1, now=NOW)
    assert report.shards == [] and report.skipped == 1
    (row,) = [json.loads(line) for line in BundleDir(report.bundle).skipped.read_text()
              .splitlines()]
    assert row["status"] == "skipped" and row["reason"] == OVER.format(100)


def test_an_article_fresh_for_the_source_is_not_exported_again(ctx, tmp_path, fake_tokens):
    from ingestion_workflow.catalog import Run, RunKind

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    sent = json.loads((DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())
    import_run(ctx.catalog, Run("ns-27b-e-20261031", RunKind.MODEL, "record", "ns-27b",
                                model=SPEC.model, adapter=SPEC.adapter,
                                created_at="2026-10-31"),
               [{"article_id": ARTICLE, "status": "ok", "text_sha256": sent["text_sha256"],
                 "record": RECORD}])
    report = export(ctx, SPEC, "vista", workers=1, now=NOW)
    assert report.fresh == 1 and report.bundle is None
    # another source still wants it
    other = export(ctx, SPEC.model_copy(update={"source": "ns-27b-f"}), "vista", workers=1,
                   now=NOW)
    assert other.fresh == 0 and len(other.shards) == 1


def _skip(ctx, tmp_path, version, reason, run_id="ns-27b-e-20261031"):
    """The article synced, and its record a skip the run of `version` made for `reason`."""
    from ingestion_workflow.catalog import Run, RunKind

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    sent = json.loads((DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())
    import_run(ctx.catalog, Run(run_id, RunKind.MODEL, "record", "ns-27b",
                                version=version, model=SPEC.model, adapter=SPEC.adapter,
                                created_at="2026-10-31"),
               [{"article_id": ARTICLE, "status": "skipped", "text_sha256": sent["text_sha256"],
                 "reason": reason}])


CUT_SHORT = "no prediction: invalid_json: JSONDecodeError('Unterminated string')"
SAMPLED = SPEC.model_copy(update={"version": "ns-27b-e-r1", "serve": SPEC.serve.model_copy(
    update={"temperature": 0.7, "seed": 1})})


def test_a_skip_another_version_made_is_asked_again_by_a_retry_spec(ctx, tmp_path, fake_tokens):
    """177 production records were skipped when ns-27b-e's answer was cut short (invalid
    JSON); a skip is fresh whatever its inputs, so ns-27b-e-r1 could never ask them again."""
    _skip(ctx, tmp_path, "ns-27b-e", CUT_SHORT)
    assert export(ctx, SPEC, "vista", workers=1, now=NOW).fresh == 1
    # a spec that decodes as the first one did would get the same answer
    greedy = SPEC.model_copy(update={"version": "ns-27b-e-r9"})
    assert export(ctx, greedy, "vista", workers=1, now=NOW).fresh == 1
    report = export(ctx, SAMPLED, "vista", workers=1, now=NOW + timedelta(minutes=1))
    assert report.fresh == 0 and len(report.shards) == 1
    # and plan, which names no retry, holds the skip done
    assert RecordStage(ctx.settings).fresh_sources(
        ctx, [ARTICLE], ctx.catalog.artifacts([ARTICLE], "record"), {}) == {ARTICLE: {"ns-27b"}}


def test_the_first_spec_does_not_ask_again_a_paper_a_retry_had_no_answer_for(
        ctx, tmp_path, fake_tokens):
    _skip(ctx, tmp_path, "ns-27b-e-r1", CUT_SHORT, run_id="ns-27b-e-r1-20261106")
    assert export(ctx, SPEC, "vista", workers=1, now=NOW).fresh == 1


def test_a_retry_does_not_ask_again_a_request_too_long_to_send(ctx, tmp_path, fake_tokens):
    _skip(ctx, tmp_path, "ns-27b-e", OVER.format(SPEC.max_input_tokens))
    assert export(ctx, SAMPLED, "vista", workers=1, now=NOW).fresh == 1


def test_shards_are_balanced_longest_first_within_their_size():
    rows = [{"article_id": str(i), "n_input_tokens": n} for i, n in enumerate([9, 1, 8, 2, 7])]
    out = shard(rows, size=3)
    assert [len(s) for s in out] == [3, 2]
    assert sorted(sum(r["n_input_tokens"] for r in s) for s in out) == [12, 15]


EV1_SPEC = load_spec(Path(__file__).resolve().parents[3] / "configs" / "offload" / "ns-ev1.json")
EV1_SENT = json.loads((DATA / "26klegjq7mhi.ev1.body.json").read_text())


def _recorded(ctx, status="ok", run_id="ns-27b-e-20261031", version=None):
    from ingestion_workflow.catalog import Run, RunKind

    sent = json.loads((DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())
    import_run(ctx.catalog, Run(run_id, RunKind.MODEL, "record", "ns-27b", version=version,
                                model=SPEC.model, adapter=SPEC.adapter, created_at="2026-10-31"),
               [{"article_id": ARTICLE, "status": status, "text_sha256": sent["text_sha256"],
                 "record": RECORD if status == "ok" else None, "reason": "too long"}])


def test_the_evidence_request_is_the_one_the_ev1_run_sent(ctx, tmp_path, fake_tokens):
    from ingestion_workflow.pipeline.stages.offloaded import record_digest

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    _recorded(ctx)
    report = export(ctx, EV1_SPEC, "ls6", workers=1, now=NOW)
    (row,) = _rows(report.bundle)
    # The catalog keeps records with their keys sorted (blobs are content-addressed), without
    # the legacy siblings and with their links on `CoordinateSet.analyses` (import makes both
    # changes), so the record ev1 is shown is the one it was sent, so kept; the text is
    # unchanged.
    from ingestion_workflow.pipeline.stages.offloaded import drop_siblings
    from pondie.formats import record_links

    head, sent_record = EV1_SENT["prompt"].split("\n\nRecord:\n")
    shown = json.loads(sent_record)
    drop_siblings(shown)
    record_links.convert(shown, [{"key": c["local_id"]} for c in shown["coordinate_sets"]])
    assert row["content"] == head + "\n\nRecord:\n" + json.dumps(
        shown, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    assert row["chat_template_kwargs"] == {"enable_thinking": False,
                                           "template": EV1_SENT["template"]}
    held = ctx.catalog.payload(ctx.catalog.artifact(ARTICLE, "record", "ns-27b"))
    assert row["record_digest"] == record_digest(held)
    (kept,) = BundleDir(report.bundle).records("s000").read_text().splitlines()
    assert json.loads(kept) == {"article_id": ARTICLE, "record": held}


def test_evidence_waits_for_a_record_and_a_skipped_record_skips_it(ctx, tmp_path, fake_tokens):
    from ingestion_workflow.services.offload.export import NO_CURRENT_RECORD, RECORD_SKIPPED

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    report = export(ctx, EV1_SPEC, "ls6", workers=1, now=NOW)
    assert report.bundle is None and report.left_out == {NO_CURRENT_RECORD: 1}
    _recorded(ctx, status="skipped")
    report = export(ctx, EV1_SPEC, "ls6", workers=1, now=NOW)
    (row,) = [json.loads(line) for line in BundleDir(report.bundle).skipped.read_text()
              .splitlines()]
    assert report.shards == [] and row["status"] == "skipped" and row["reason"] == RECORD_SKIPPED


def test_an_evidence_skip_over_the_limit_is_asked_again_by_a_spec_that_sends_more(
        ctx, tmp_path, fake_tokens):
    """1,032 production papers were skipped as over ns-ev1's 52,000 input tokens. A skip is fresh
    whatever its inputs, so only a spec that sends longer requests asks them again, as for
    records; one that sends what ns-ev1 sent does not."""
    from ingestion_workflow.catalog import Run, RunKind

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    _recorded(ctx)
    sent = json.loads((DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())
    import_run(ctx.catalog, Run("ns-ev1-20261127", RunKind.MODEL, "evidence", "ns-27b",
                                version=EV1_SPEC.version, model=EV1_SPEC.model,
                                adapter=EV1_SPEC.adapter, created_at="2026-11-27"),
               [{"article_id": ARTICLE, "status": "skipped", "text_sha256": sent["text_sha256"],
                 "reason": OVER.format(EV1_SPEC.max_input_tokens)}])
    configs = Path(__file__).resolve().parents[3] / "configs" / "offload"
    retry = load_spec(configs / "ns-ev1-r1.json")
    trimmed = EV1_SPEC.model_copy(update={"version": "ns-ev1-t9", "record_text": "trimmed-1"})
    for minute, spec in enumerate((EV1_SPEC.model_copy(update={"version": "ns-ev1-r9"}), retry,
                                   trimmed)):
        assert export(ctx, spec, "vista", workers=1,
                      now=NOW + timedelta(minutes=minute)).fresh == 1, spec.version
    longer = load_spec(configs / "ns-ev1-long.json")
    report = export(ctx, longer, "vista", workers=1, now=NOW + timedelta(minutes=5))
    assert report.fresh == 0 and len(report.shards) == 1
    assert longer.serve.max_len > longer.max_input_tokens + longer.serve.max_tokens - 1


def test_evidence_skipped_for_a_skipped_record_is_due_once_a_later_record_run_answers(
        ctx, tmp_path, fake_tokens):
    """854 production papers kept an evidence skip "the record was skipped" after a later 27B
    run (long, trimmed, retry) answered for them, so they never got evidence."""
    from ingestion_workflow.catalog import Run, RunKind
    from ingestion_workflow.pipeline.stages.offloaded import RECORD_SKIPPED

    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    _recorded(ctx, status="skipped")
    sent = json.loads((DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())
    import_run(ctx.catalog, Run("ns-ev1-20261127", RunKind.MODEL, "evidence", "ns-27b",
                                version=EV1_SPEC.version, model=EV1_SPEC.model,
                                adapter=EV1_SPEC.adapter, created_at="2026-11-27"),
               [{"article_id": ARTICLE, "status": "skipped", "text_sha256": sent["text_sha256"],
                 "reason": RECORD_SKIPPED}])
    # while the record is skipped, so is its evidence
    assert export(ctx, EV1_SPEC, "vista", workers=1, now=NOW).fresh == 1
    _recorded(ctx, run_id="ns-27b-f-long-20261128", version="ns-27b-f-long")
    report = export(ctx, EV1_SPEC, "vista", workers=1, now=NOW + timedelta(minutes=1))
    assert report.fresh == 0 and len(report.shards) == 1


TRIMMED = load_spec(Path(__file__).resolve().parents[3] / "configs" / "offload" / "ns-27b-f.json")


def test_a_trimmed_spec_sends_the_text_less_its_reference_list(ctx, tmp_path, fake_tokens):
    """26klegjq7mhi's ACE text keeps its 312-line reference list before its figure legends."""
    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))

    report = export(ctx, TRIMMED, "vista", workers=1, now=NOW)

    (row,) = _rows(report.bundle)
    full = SENT["prompt"] + prompt.TEMPLATE_SUFFIX + SENT["template"]
    assert "Figure legends\n\nTable 1 Summary of the main effects" in row["content"]
    assert "[The reference list (312 lines) is left out of this text.]" in row["content"]
    assert len(row["content"]) < len(full) - 15_000 and row["n_input_tokens"] < len(full) // 4
    # the record is still of the parse's text, under a run of its own
    assert row["text_sha256"] == json.loads(
        (DATA / "paper-26klegjq7mhi/parse/coordinate_parse.json").read_text())["text_sha256"]
    run = BundleDir(report.bundle).bundle().run
    assert run["version"] == "ns-27b-f" and "trimmed-1" in run["prompt_version"]
    assert SPEC.record_text == "full" and TRIMMED.record_text == "trimmed-1"


LONG = load_spec(Path(__file__).resolve().parents[3] / "configs" / "offload"
                 / "ns-27b-f-long.json")


def test_a_skip_over_the_limit_is_asked_again_by_a_spec_that_sends_more(
        ctx, tmp_path, fake_tokens):
    """271 production papers were skipped as over ns-27b-e's 46,000 input tokens. A spec that
    trims the text, or reaches further, asks them again; one that sends what ns-27b-e sent
    does not."""
    _skip(ctx, tmp_path, "ns-27b-e", OVER.format(SPEC.max_input_tokens))
    assert export(ctx, SPEC.model_copy(update={"version": "ns-27b-e-r9"}), "vista",
                  workers=1, now=NOW).fresh == 1
    for spec, minute in ((TRIMMED, 1), (LONG, 2)):
        report = export(ctx, spec, "vista", workers=1, now=NOW + timedelta(minutes=minute))
        assert report.fresh == 0 and len(report.shards) == 1


def test_a_long_spec_asks_again_what_the_trimmed_spec_skipped_and_not_its_own_skips(
        ctx, tmp_path, fake_tokens):
    _skip(ctx, tmp_path, "ns-27b-f", OVER.format(TRIMMED.max_input_tokens),
          run_id="ns-27b-f-20261121")
    assert export(ctx, TRIMMED, "vista", workers=1, now=NOW).fresh == 1
    assert len(export(ctx, LONG, "vista", workers=1, now=NOW).shards) == 1
    assert LONG.serve.max_len > LONG.max_input_tokens + LONG.serve.max_tokens - 1


FIT = TRIMMED.model_copy(update={"version": "ns-27b-f-t9", "record_text": "trimmed-2"})


def test_a_fitting_spec_sends_what_trimmed_1_sends_when_that_fits(ctx, tmp_path, fake_tokens):
    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    (one,) = _rows(export(ctx, TRIMMED, "vista", workers=1, now=NOW).bundle)

    (two,) = _rows(export(ctx, FIT, "vista", workers=1, now=NOW + timedelta(minutes=1)).bundle)

    assert two["content"] == one["content"] and two["n_input_tokens"] == one["n_input_tokens"]


def test_a_fitting_spec_cuts_a_text_over_its_limit_to_fit_and_keeps_the_analysis(
        ctx, tmp_path, fake_tokens):
    """26klegjq7mhi's one analysis is three text spans; its trimmed-1 request is 8,416 fake tokens,
    3,356 of them the prompt around the text. A limit of 5,000 leaves the text 1,644."""
    paper = _paper(tmp_path / "pond", ARTICLE)
    _synced(ctx, ARTICLE, paper)
    (one,) = _rows(export(ctx, TRIMMED, "vista", workers=1, now=NOW).bundle)
    parse = json.loads((paper / "parse" / "coordinate_parse.json").read_text())
    text = (paper / json.loads((paper / "parse" / "parsed_paper.json").read_text())["text_path"]
            ).read_text()
    cited = [text[sp["start_char"]:sp["end_char"]] for sp in parse["analyses"][0]["text_spans"]]
    limit = 5000

    report = export(ctx, FIT.model_copy(update={"max_input_tokens": limit}), "vista",
                    workers=1, now=NOW + timedelta(minutes=1))

    (row,) = _rows(report.bundle)
    assert row["n_input_tokens"] <= limit and report.skipped == 0
    assert "characters of the text are left out here.]" in row["content"]
    assert len(cited) == 3 and all(c.strip() and c in row["content"] for c in cited)
    assert row["text_sha256"] == one["text_sha256"] and one["n_input_tokens"] > limit


def _ranges(monkeypatch, tmp_path, held):
    from ingestion_workflow.services.offload import record_text as rt

    path = tmp_path / "ranges.json"
    path.write_text(json.dumps(held))
    monkeypatch.setattr(rt, "RANGES", path)
    rt._ranges.cache_clear()


def test_a_reviewed_skip_leaves_a_paper_out_as_no_record_of_its_own(
        ctx, tmp_path, fake_tokens, monkeypatch):
    paper = _paper(tmp_path / "pond", ARTICLE)
    _synced(ctx, ARTICLE, paper)
    sha = json.loads((paper / "parse" / "coordinate_parse.json").read_text())["text_sha256"]
    _ranges(monkeypatch, tmp_path, {ARTICLE: {"text_sha256": sha, "skip": "a book on others"}})

    report = export(ctx, FIT, "vista", workers=1, now=NOW)

    assert report.left_out[NOT_A_RECORD] == 1 and report.shards == []


def test_a_skip_for_another_text_of_the_paper_is_not_applied(
        ctx, tmp_path, fake_tokens, monkeypatch):
    _synced(ctx, ARTICLE, _paper(tmp_path / "pond", ARTICLE))
    _ranges(monkeypatch, tmp_path, {ARTICLE: {"text_sha256": "0" * 64, "skip": "stale"}})

    assert len(_rows(export(ctx, FIT, "vista", workers=1, now=NOW).bundle)) == 1


def test_a_reviewed_range_never_cuts_the_paragraph_of_an_analysis(
        ctx, tmp_path, fake_tokens, monkeypatch):
    """The range keeps only the first 500 characters; the analysis's three spans are later."""
    paper = _paper(tmp_path / "pond", ARTICLE)
    _synced(ctx, ARTICLE, paper)
    parse = json.loads((paper / "parse" / "coordinate_parse.json").read_text())
    text = (paper / json.loads((paper / "parse" / "parsed_paper.json").read_text())["text_path"]
            ).read_text()
    cited = [text[sp["start_char"]:sp["end_char"]] for sp in parse["analyses"][0]["text_spans"]]
    assert all(text.index(c) > 500 for c in cited)
    _ranges(monkeypatch, tmp_path, {ARTICLE: {"text_sha256": parse["text_sha256"],
                                              "keep": [[0, 500]]}})

    (row,) = _rows(export(ctx, FIT.model_copy(update={"max_input_tokens": 6000}), "vista",
                          workers=1, now=NOW).bundle)

    sent_text = row["content"].split("\n\nCoordinate sets:\n")[0]
    assert all(c in sent_text for c in cited)
    assert "characters of the text are left out here.]" in sent_text
