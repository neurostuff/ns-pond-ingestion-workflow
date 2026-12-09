"""The table_citations stage: off extract, with a fingerprint no other stage reads."""

from __future__ import annotations

import hashlib
import shutil

import pytest
from ingestion_workflow.catalog import ArticleRef, Catalog, Outcome, Status
from ingestion_workflow.config import Settings
from ingestion_workflow.extractors.pubget_extractor import article_text
from ingestion_workflow.models import (
    DownloadedFile,
    DownloadResult,
    DownloadSource,
    FileType,
    Identifier,
)
from ingestion_workflow.pipeline import Context
from ingestion_workflow.pipeline.stages import OPT_IN_STAGES, STAGE_ORDER, STAGE_TYPES, build
from ingestion_workflow.pipeline.stages.extract import extraction_fingerprint
from ingestion_workflow.pipeline.stages.table_citations import TableCitationsStage
from ingestion_workflow.tests.services.test_table_citations import JATS
from lxml import etree


@pytest.fixture()
def env(tmp_path):
    settings = Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c", catalog_root=tmp_path / "k")
    with Catalog.open(settings.catalog_root) as catalog:
        yield settings, catalog, Context(settings, catalog)


def _article(catalog, tmp_path, article_id="a1", tables=9, text_sha256=True) -> ArticleRef:
    """A pubget article: its download (the JATS of PMC10955471), and the extraction made of it."""
    catalog._conn.execute("INSERT INTO articles(id, created_at) VALUES(?, '2026-01-01')", (article_id,))
    ref = ArticleRef(id=article_id, identifier=Identifier(pmcid="PMC10955471"))
    xml = tmp_path / article_id / "article.xml"
    xml.parent.mkdir()
    shutil.copy(JATS, xml)
    text_path = tmp_path / article_id / "article.txt"
    text = article_text(etree.parse(str(xml)), xml.parent)
    text_path.write_text(text, encoding="utf-8")
    download = DownloadResult(identifier=ref.identifier, source=DownloadSource.PUBGET, success=True,
                              files=[DownloadedFile(xml, FileType.XML, "application/xml", DownloadSource.PUBGET)])
    catalog.record([Outcome(ref.id, "download", "pubget", Status.OK, "dl-1", payload=download.to_dict(),
                            summary={"files": 1})])
    summary = {"tables": tables, "has_text": True}
    if text_sha256:
        summary["text_sha256"] = hashlib.sha256(text.encode("utf-8")).hexdigest()
    payload = {"full_text_path": str(text_path),
               "tables": [{"table_id": f"tab{n}", "caption": "", "table_number": n,
                           "metadata": {"table_label": f"Table {n}"}} for n in range(1, tables + 1)]}
    catalog.record([Outcome(ref.id, "extract", "pubget", Status.OK,
                            extraction_fingerprint("pubget", catalog.artifact(ref.id, "download", "pubget")),
                            payload=payload, summary=summary)])
    return ref


def _plan(stage, ctx, catalog, ref):
    return stage.plan(ctx, [ref], catalog.artifacts([ref.id], stage.name),
                      catalog.artifacts([ref.id], stage.requires))


def test_table_citations_runs_by_default_off_extract(tmp_path):
    assert STAGE_TYPES["table_citations"].requires == "extract"
    assert STAGE_ORDER.index("extract") < STAGE_ORDER.index("table_citations") < STAGE_ORDER.index("triage")
    assert "table_citations" not in OPT_IN_STAGES
    assert "table_citations" in {s.name for s in build(None, Settings(data_root=tmp_path))}


def test_an_extraction_s_tables_get_their_citing_sentences(env, tmp_path):
    settings, catalog, ctx = env
    ref = _article(catalog, tmp_path)
    extraction = catalog.artifact(ref.id, "extract", "pubget")
    stage = TableCitationsStage(settings)

    plan = _plan(stage, ctx, catalog, ref)
    (outcome,) = list(stage.execute(ctx, plan.pending))
    catalog.record([outcome])

    assert outcome.status is Status.OK and outcome.source == "pubget"
    # Tables 4-6 only by "Tables 3 – 7", whose xrefs link 3 and 7
    assert outcome.summary == {"tables": 9, "labelled": 9, "cited": 9, "cited_by_link": 6,
                               "citations": 11}
    text = (tmp_path / ref.id / "article.txt").read_text(encoding="utf-8")
    assert outcome.payload["text_sha256"] == extraction.summary["text_sha256"]
    [c] = outcome.payload["tables"]["tab8"]["citations"]
    assert text[c["start_char"]:c["end_char"]] == c["text"]
    # the extraction is as it was: nothing after extract reads this stage
    assert catalog.artifact(ref.id, "extract", "pubget").fingerprint == extraction.fingerprint

    again = _plan(stage, ctx, catalog, ref)
    assert again.fresh == 1 and not again.pending


def test_a_text_rewritten_in_place_finds_the_citations_again(env, tmp_path):
    """`ingest refresh-text` records the rewritten text's hash on the extraction, keeping its
    fingerprint: the offsets index the old text, so the stage runs again."""
    settings, catalog, ctx = env
    ref = _article(catalog, tmp_path)
    stage = TableCitationsStage(settings)
    catalog.record(list(stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending)))
    extraction = catalog.artifact(ref.id, "extract", "pubget")
    catalog.record([Outcome(ref.id, "extract", "pubget", Status.OK, extraction.fingerprint,
                            payload=catalog.payload(extraction),
                            summary={**extraction.summary, "text_sha256": "0" * 64})])

    assert len(_plan(stage, ctx, catalog, ref).pending) == 1


@pytest.mark.parametrize("tables, text_sha256, how", [(0, True, "blocked"), (9, False, "waiting")])
def test_an_extraction_without_tables_or_a_text_hash_is_not_read(env, tmp_path, tables, text_sha256, how):
    settings, catalog, ctx = env
    ref = _article(catalog, tmp_path, tables=tables, text_sha256=text_sha256)
    plan = _plan(TableCitationsStage(settings), ctx, catalog, ref)
    assert not plan.pending
    assert (plan.blocked if how == "blocked" else plan.waiting)


def test_a_source_whose_markup_is_gone_fails_rather_than_read_labels_alone(env, tmp_path):
    """Its links are its citations; an artifact made from the labels alone would stay fresh when
    the file came back."""
    settings, catalog, ctx = env
    ref = _article(catalog, tmp_path)
    (tmp_path / ref.id / "article.xml").unlink()
    stage = TableCitationsStage(settings)
    (outcome,) = list(stage.execute(ctx, _plan(stage, ctx, catalog, ref).pending))
    assert outcome.status is not Status.OK and "no file to read" in outcome.error
