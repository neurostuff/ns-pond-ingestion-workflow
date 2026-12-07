"""Sync hands the parse and stage1 a paper's tables in the paper's order.

Neurostore numbers a study's analyses (`analysis.order`) in the order the parse lists
them, and the blob store keeps the analyses payload's keys sorted. The case is catalog
article `dtmaqepuixep` (base study eyGKqeFhd3nY) as the production catalog held it on
2026-12-07: an Elsevier extraction whose main-text tables `t0005`-`t0020` come before its
supplement's `s1-table-001`-`s1-table-006`, and analyses read from five of them, which
came back with the supplement's tables first. A prose analysis is added beside them.
"""

from __future__ import annotations

from ingestion_workflow.catalog import ArticleRef, Artifact
from ingestion_workflow.config import Settings
from ingestion_workflow.extractors.copies import copy_of
from ingestion_workflow.models import DownloadResult, DownloadSource
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline.plan import Work
from ingestion_workflow.pipeline.stages.sync import SyncStage

ARTICLE_ID = "dtmaqepuixep"
SOURCE = "elsevier"
#: The extraction's tables, in the order it holds them.
TABLES = ["t0005", "t0010", "t0015", "t0020", "s1-table-001", "s1-table-002",
          "s1-table-003", "s1-table-004", "s1-table-005", "s1-table-006"]
#: The analyses each table was read as holding, in the payload's (sorted) key order.
ANALYSES = {
    "prose": ["Patients > controls"],
    "s1-table-004": ["Peak MNI Coordinates"],
    "s1-table-005": ["Peak MNI Coordinates", "Peak MNI Coordinates (inverse)"],
    "s1-table-006": ["Peak MNI Coordinates", "Peak MNI Coordinates (inverse)"],
    "t0015": ["The comparison of the cortical thickness of three groups."],
    "t0020": ["Significant difference of gray matter volume between the HSTA group and MSTA "
              "group.",
              "Significant difference of gray matter volume between the HSTA group and MSTA "
              "group. (inverse)"],
}
LICENSE = {"license_id": "all_rights_reserved", "determination": "assumed"}


class _Ctx:
    """The catalog's payloads, by (stage, source)."""

    def __init__(self, payloads):
        self.payloads = payloads

    def payload(self, artifact):
        return None if artifact is None else self.payloads.get((artifact.stage, artifact.source))


def _artifact(stage, source="", summary=None):
    return Artifact(ARTICLE_ID, stage, source, summary=summary or {})


def _assembled(tmp_path):
    identifier = Identifier(pmid="37714429")
    text = tmp_path / "text.txt"
    text.write_text("Results\n", encoding="utf-8")
    download = DownloadResult(identifier=identifier, source=DownloadSource.ELSEVIER,
                              success=True, files=[]).to_dict()
    extraction = {
        "slug": identifier.slug, "source": SOURCE, "identifier": identifier.to_dict(),
        "full_text_path": str(text), "extracted_at": "2026-12-04T00:00:00",
        "tables": [{"table_id": t, "raw_content_path": str(tmp_path / f"{t}.html")}
                   for t in TABLES],
    }
    analyses = {
        table_id: {"slug": f"{identifier.slug}::{table_id}", "coordinate_space": "MNI",
                   "identifier": None,
                   "analyses": [{"name": name, "table_caption": "", "table_footer": "",
                                 "metadata": {}, "coordinates": [
                                     {"x": 10.0, "y": -20.0, "z": 30.0, "space": "MNI"}]}
                                for name in names]}
        for table_id, names in ANALYSES.items()
    }
    ctx = _Ctx({
        ("extract", SOURCE): extraction,
        ("download", SOURCE): download,
        ("metadata", ""): {"title": "T", "abstract": "A", "source": "pubmed",
                           "license": LICENSE, "copy_licenses": {SOURCE: LICENSE}},
        ("space", ""): analyses,
    })
    copy = copy_of(DownloadResult.from_dict(download)).to_dict()
    found = {
        "extractions": {ARTICLE_ID: {SOURCE: _artifact(
            "extract", SOURCE, {"tables": len(TABLES), "has_text": True})}},
        "metadata": {ARTICLE_ID: {"": _artifact("metadata")}},
        "analyses": {ARTICLE_ID: {"": _artifact("space")}},
        "downloads": {ARTICLE_ID: {SOURCE: _artifact("download", SOURCE, {"copy": copy})}},
        "triaged": {ARTICLE_ID: {"": _artifact("triage", "", {"source": SOURCE})}},
    }
    work = Work(ref=ArticleRef(ARTICLE_ID, identifier), source="", fingerprint="")
    stage = SyncStage(Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c",
                               catalog_root=tmp_path / "k", ns_pond_root=tmp_path / "pond"))
    return stage._assemble(ctx, work, **found)


def test_main_text_tables_come_before_the_supplement_s_and_prose_after_both(tmp_path):
    _, per_table, _, _ = _assembled(tmp_path)
    assert list(per_table) == ["t0015", "t0020", "s1-table-004", "s1-table-005",
                               "s1-table-006", "prose"]
    assert [a.name for a in per_table["t0020"].analyses] == ANALYSES["t0020"]
