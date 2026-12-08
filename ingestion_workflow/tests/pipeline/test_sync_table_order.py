"""Sync hands the parse and stage1 a paper's analyses in the paper's order: its main text's
tables, the analyses read from its main text, its supplements' tables, then those read from
its supplements' text.

Neurostore numbers a study's analyses (`analysis.order`) in the order the parse lists them,
and the blob store keeps the analyses payload's keys sorted. Each case is a catalog article
as the production catalog held it on 2026-12-07: its extraction's tables (ids, numbers,
supplement), its supplements' spans in the joined text, its prose passages' spans, and the
analyses the space stage holds for it (names, and the passages each was read from).
"""

from __future__ import annotations

import json

import pytest
from ingestion_workflow.catalog import ArticleRef, Artifact
from ingestion_workflow.config import Settings
from ingestion_workflow.extractors.copies import copy_of
from ingestion_workflow.models import DownloadResult, DownloadSource
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline.plan import Work
from ingestion_workflow.pipeline.stages.sync import SyncStage
from ingestion_workflow.services import nspond

LICENSE = {"license_id": "all_rights_reserved", "determination": "assumed"}
#: The role the roles stage decides, which stage1 refuses an analysis without.
ROLE = {"set_role": {"role": "result", "role_source": "role-decision@v1"}}


class _Ctx:
    """The catalog's payloads, by (stage, source)."""

    def __init__(self, payloads):
        self.payloads = payloads

    def payload(self, artifact):
        return None if artifact is None else self.payloads.get((artifact.stage, artifact.source))


def _assembled(tmp_path, article_id, source, tables, analyses, supplements=(), passages=None):
    """`SyncStage._assemble`'s per_table for an article whose extraction holds `tables`
    [(id, number, supplement)] and whose analyses payload holds `analyses`
    {table id: [(name, passages)]}, in the payload's sorted key order."""
    identifier = Identifier(pmid="1")
    text = tmp_path / "text.txt"
    text.write_text("Results\n", encoding="utf-8")
    download = DownloadResult(identifier=identifier, source=DownloadSource(source),
                              success=True, files=[]).to_dict()
    extraction = {
        "slug": identifier.slug, "source": source, "identifier": identifier.to_dict(),
        "full_text_path": str(text), "extracted_at": "2026-12-04T00:00:00",
        "tables": [{"table_id": t, "raw_content_path": str(tmp_path / f"{t}.html"),
                    "table_number": number,
                    "metadata": {"supplement": supplement} if supplement else {}}
                   for t, number, supplement in tables],
        "supplements": [{"index": k, "span": span, "tables": ids}
                        for k, (span, ids) in enumerate(supplements, start=1)],
    }
    payload = {
        table_id: {"slug": f"{identifier.slug}::{table_id}", "coordinate_space": "MNI",
                   "identifier": None,
                   "analyses": [{"name": name, "table_caption": "", "table_footer": "",
                                 "metadata": {**ROLE, **({"source": "prose",
                                                          "passages": read_from}
                                                         if read_from is not None else {})},
                                 "coordinates": [
                                     {"x": 10.0, "y": -20.0, "z": 30.0, "space": "MNI"}]}
                                for name, read_from in names]}
        for table_id, names in sorted(analyses.items())
    }
    ctx = _Ctx({
        ("extract", source): extraction,
        ("download", source): download,
        ("metadata", ""): {"title": "T", "abstract": "A", "source": "pubmed",
                           "license": LICENSE, "copy_licenses": {source: LICENSE}},
        ("space", ""): payload,
        ("prose", ""): {"passages": [{"span": span} for span in passages or ()]},
    })

    def artifact(stage, source="", summary=None):
        return Artifact(article_id, stage, source, summary=summary or {})

    copy = copy_of(DownloadResult.from_dict(download)).to_dict()
    work = Work(ref=ArticleRef(article_id, identifier), source="", fingerprint="")
    stage = SyncStage(Settings(data_root=tmp_path / "d", cache_root=tmp_path / "c",
                               catalog_root=tmp_path / "k", ns_pond_root=tmp_path / "pond"))
    _, per_table, _, _ = stage._assemble(
        ctx, work,
        extractions={article_id: {source: artifact(
            "extract", source, {"tables": len(tables), "has_text": True})}},
        metadata={article_id: {"": artifact("metadata")}},
        analyses={article_id: {"": artifact("space")}},
        downloads={article_id: {source: artifact("download", source, {"copy": copy})}},
        triaged={article_id: {"": artifact("triage", "", {"source": source})}},
        prose=artifact("prose") if passages is not None else None,
    )
    return per_table


def test_a_papers_tables_come_before_its_supplements(tmp_path):
    """`dtmaqepuixep` (base study eyGKqeFhd3nY): on neurostore.org its supplement's
    analyses were order 0-4 and the paper's 5-7."""
    tables = [(t, n, None) for n, t in enumerate(["t0005", "t0010", "t0015", "t0020"], 1)]
    tables += [(f"s1-table-00{k}", None, 1) for k in range(1, 7)]
    per_table = _assembled(tmp_path, "dtmaqepuixep", "elsevier", tables, {
        "s1-table-004": [("Peak MNI Coordinates", None)],
        "s1-table-005": [("Peak MNI Coordinates", None),
                         ("Peak MNI Coordinates (inverse)", None)],
        "s1-table-006": [("Peak MNI Coordinates", None),
                         ("Peak MNI Coordinates (inverse)", None)],
        "t0015": [("The comparison of the cortical thickness of three groups.", None)],
        "t0020": [("Significant difference of gray matter volume between the HSTA group "
                   "and MSTA group.", None)],
    }, supplements=[([26961, 33560], [f"s1-table-00{k}" for k in range(1, 7)])])
    assert list(per_table) == ["t0015", "t0020", "s1-table-004", "s1-table-005",
                               "s1-table-006"]
    assert [a.name for a in per_table["s1-table-005"].analyses] == [
        "Peak MNI Coordinates", "Peak MNI Coordinates (inverse)"]


#: `h2avn24xtec7` (base study opqbLdbTrPs6): two tables, a supplement appended at
#: 37,389, and three prose analyses, the second read from a passage in the supplement.
H2AVN = dict(
    article_id="h2avn24xtec7", source="elsevier",
    tables=[("tbl0001", 1, None), ("tbl0002", 2, None), ("s1-table-001", None, 1),
            ("s1-table-002", None, 1), ("s1-table-003", None, 1)],
    analyses={
        "prose": [("sensorimotor network connectivity following dopamine depletion", [0]),
                  ("(not stated)", [1]),
                  ("correlation with percent motivation change", [2])],
        "tbl0001": [("Caudate connectivity", None), ("Putamen connectivity", None)],
        "tbl0002": [("Globus Pallidus Connectivity", None)],
    },
    supplements=[([37389, 42433], ["s1-table-001", "s1-table-002", "s1-table-003"])],
    passages=[[26069, 26576], [42293, 42433], [37019, 37297]],
)


def test_prose_read_from_the_main_text_follows_its_tables_and_the_supplements_follows_all(
        tmp_path):
    per_table = _assembled(tmp_path, **H2AVN)
    assert list(per_table) == ["tbl0001", "tbl0002", "prose", "prose-supplements"]
    # The passage before the supplement's span (the paper's own, after its legends) is
    # the main text's.
    assert [a.name for a in per_table["prose"].analyses] == [
        "sensorimotor network connectivity following dopamine depletion",
        "correlation with percent motivation change"]
    assert [a.name for a in per_table["prose-supplements"].analyses] == ["(not stated)"]


def test_stage1_writes_both_prose_keys_as_prose(tmp_path):
    per_table = _assembled(tmp_path, **H2AVN)
    nspond.write_stage1(tmp_path / "out", per_table, True)
    written = json.loads((tmp_path / "out" / "stage1" / "analyses.json").read_text())
    assert [(a["table_id"], a["name"]) for a in written["analyses"]] == [
        ("tbl0001", "Caudate connectivity"), ("tbl0001", "Putamen connectivity"),
        ("tbl0002", "Globus Pallidus Connectivity"),
        ("prose", "sensorimotor network connectivity following dopamine depletion"),
        ("prose", "correlation with percent motivation change"),
        ("prose", "(not stated)")]


def test_without_the_prose_stages_passages_all_prose_is_the_main_texts(tmp_path):
    per_table = _assembled(tmp_path, **{**H2AVN, "passages": None})
    assert list(per_table) == ["tbl0001", "tbl0002", "prose"]
    assert len(per_table["prose"].analyses) == 3


@pytest.mark.parametrize("article_id, listed, read, unlabelled", [
    # ACE lists the tables it names 2-6 as 2, 6, 5, 4, 3.
    ("22nnkmxpm2ne", ["2", "6", "5", "4", "3"], ["2", "3", "4", "5", "6"],
     ["html-table-1", "html-table-25"]),
    # In order, but the payload's sorted keys put 10 first.
    ("unrwzjtvj7qi", ["5", "6", "7", "8", "9", "10"], ["5", "6", "7", "8", "9", "10", "prose"],
     ["html-table-1", "html-table-2", "html-table-3", "html-table-4"]),
])
def test_ace_tables_go_by_their_printed_labels(tmp_path, article_id, listed, read, unlabelled):
    tables = [(t, int(t), None) for t in listed] + [(t, None, None) for t in unlabelled]
    per_table = _assembled(tmp_path, article_id, "ace", tables, {
        t: [(f"Table {t}", [0] if t == "prose" else None)] for t in read},
        passages=[[100, 200]])
    assert list(per_table) == read


def test_prose_goes_in_the_order_the_text_reaches_its_passages(tmp_path):
    """`kwakyxeeskpa` (base study uzLjo4VrCd2a): the prose stage numbered a passage in
    the appended supplement first. The analysis read from it and from the main text's
    last passage is the main text's, placed at that passage."""
    per_table = _assembled(
        tmp_path, "kwakyxeeskpa", "elsevier",
        [("tbl0001", 1, None), ("tbl0002", 2, None)],
        {"prose": [("sleep > awake", [0, 4]), ("figure display", [1]),
                   ("sleep > awake", [2]), ("(not stated)", [3])]},
        supplements=[([61837, 62248], [])],
        passages=[[61862, 62248], [57516, 57921], [59836, 60058], [60498, 60771],
                  [61277, 61745]])
    assert list(per_table) == ["prose"]
    assert [(a.name, a.metadata["passages"]) for a in per_table["prose"].analyses] == [
        ("figure display", [1]), ("sleep > awake", [2]), ("(not stated)", [3]),
        ("sleep > awake", [0, 4])]
