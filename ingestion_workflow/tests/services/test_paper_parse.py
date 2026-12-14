"""The parsed paper and the coordinate parse, against study_schema's contract."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from ingestion_workflow.models import (
    Analysis,
    AnalysisCollection,
    ArticleExtractionBundle,
    Coordinate,
    CoordinateSpace,
    DownloadCopy,
    DownloadSource,
    ExtractedContent,
    ExtractedTable,
    Identifier,
)
from ingestion_workflow.models.metadata import ArticleMetadata, Author
from ingestion_workflow.services import nspond, paper_parse
from ingestion_workflow.models.statistics import point_values, schema_kind
from ingestion_workflow.services.paper_parse import ParseInputs
from study_schema import keys, layouts
from study_schema.jsonschema import load
from study_schema.models import paper_parse as pp
from study_schema.models.paper_parse import CopyAccess, CopyRoute, CopyVersion

BASE = "22tHjbNRU8t2"
#: PMC3407125's JATS `<license>`: PLoS ONE's CC BY.
CC_BY = pp.License(license_id="cc_by", determination="stated", stated_by="jats",
                   stated_as="http://creativecommons.org/licenses/by/4.0/")
#: The licence nobody stated. The tests that do not look at licences use it, so the upload
#: cassettes, which match on the body, hold the bodies they were recorded for.
UNSTATED = pp.License(license_id="all_rights_reserved", determination="assumed")
#: PMC3407125's copy, as a pubget download records it: PLoS ONE's open-access version of record.
COPY = pp.HeldCopy(route=CopyRoute.pmc, version=CopyVersion.vor, access=CopyAccess.public,
                   license=UNSTATED)
#: The header identifiers of a paper the coordinate-parse tests need nothing else of.
IDENTIFIERS = pp.ArticleIdentifiers(publication_status="published")


def _inputs(**given):
    return ParseInputs(article_id="a", text_copy=COPY, dois=(), **given)

TABLE_1 = """<table>
<tr><th>Region</th><th>x</th><th>y</th><th>z</th><th>t</th><th>k</th></tr>
<tr><td>Faces &gt; Houses</td><td></td><td></td><td></td><td></td><td></td></tr>
<tr><td>Fusiform gyrus</td><td>&#8722;42</td><td>&#8722;55</td><td>&#8722;18</td>
<td>6.1</td><td>120</td></tr>
<tr><td>Amygdala</td><td>22</td><td>&#8722;4</td><td>&#8722;20</td><td>&#8722;4.2</td><td>40</td></tr>
<tr><td>Houses &gt; Faces</td><td colspan="5">n.s.</td></tr>
</table>"""

TABLE_2 = "<table><tr><th>Group</th><th>n</th></tr><tr><td>Patients</td><td>20</td></tr></table>"
TABLE_3 = (
    "<table><tr><th>x</th><th>y</th><th>z</th></tr><tr><td>1</td><td>2</td><td>3</td></tr></table>"
)

PASSAGE = "A seed was placed in the left amygdala (-22, -4, -20), as in our earlier work."
TEXT = f"Title\n\nMethods\n\n{PASSAGE}\n\nResults\n\nTable 1 ...\n"


def _decided(role="result", *, origin="table", anchor_kind=None, prior=False, evidence=(),
             source=None, space="template"):
    """`metadata.set_role` as the roles stage writes it (docs/set-roles-artifact.md)."""
    return {
        "role": role,
        "anchor_kind": anchor_kind,
        "from_prior_study": prior,
        "space": space if role else None,
        "coordinate_source": ("prior_study" if prior else "this_study") if role else None,
        "prior_study_evidence": list(evidence),
        "role_confidence": 0.9,
        "role_source": source or f"set-role-{origin}@1",
        "role_origin": origin,
    }


def _bare_table(table_id, caption=None, headings=None, footer=None, triage=None):
    """The model's parsed table, with only what the coordinate parse reads of it."""
    return pp.ParsedTable(
        table_id=table_id, caption=caption, footer=footer, column_headings=headings,
        triage=triage,
    )


def _roles(text=""):
    return paper_parse._Roles(paper_parse._Text(text), [])


def _prose(text, *passages):
    """A prose payload whose passages are spans of `text`, as the prose stage writes it."""
    spans = [(text.index(p), text.index(p) + len(p)) for p in passages]
    return {"text_sha256": paper_parse._Text(text).sha256,
            "passages": [{"span": list(s), "text": p} for s, p in zip(spans, passages)]}


def _collection(analyses):
    """A collection as the roles stage passed it: each set without a decision here gets one."""
    for a in analyses:
        if "set_role" not in (a.metadata or {}):
            origin = "text" if (a.metadata or {}).get("source") == "prose" else "table"
            a.metadata = {**(a.metadata or {}), "set_role": _decided(origin=origin)}
        a.metadata.setdefault("held", False)
    return AnalysisCollection(slug="t", coordinate_space=CoordinateSpace.MNI, analyses=analyses)


@pytest.fixture()
def written(tmp_path):
    return _written(tmp_path)


def _written(tmp_path, identifier=None, text_copy=COPY, dois=None, supplemented=False,
             split_name="Faces > Houses", **metadata):
    identifier = identifier or Identifier(
        pmid="22848644", pmcid="PMC3407125", doi="10.1371/journal.pone.0041873"
    )
    tables = []
    for name, markup in (("tbl1", TABLE_1), ("tbl2", TABLE_2), ("tbl3", TABLE_3)):
        (tmp_path / f"{name}.html").write_text(markup, encoding="utf-8")
        tables.append(
            ExtractedTable(
                table_id=name,
                raw_content_path=tmp_path / f"{name}.html",
                caption=f"{name} caption",
                table_number=int(name[-1]),
            )
        )
    text = tmp_path / "text.txt"
    text.write_text(TEXT, encoding="utf-8")
    content = ExtractedContent(
        slug=identifier.slug,
        source=DownloadSource.PUBGET,
        identifier=identifier,
        tables=tables,
        full_text_path=text,
    )
    if supplemented:
        content = _supplemented(tmp_path, content)
    metadata = ArticleMetadata(**{
        "title": "Faces and houses",
        "authors": [Author(name="Jones, S")],
        "journal": "PLoS ONE",
        "publication_year": 2012,
        "source": "pubmed",
        "raw_metadata": {"pubmed": {"MedlineCitation": {"Article": {"Language": "eng"}}}},
        "license": UNSTATED,
        **metadata,
    })
    per_table = {
        "tbl1": _collection(
            [
                # The analyses stage's sign split, declared on both halves.
                Analysis(
                    name=split_name,
                    table_id="tbl1",
                    metadata={"split": {"half": "original", "index": 0}},
                    coordinates=[
                        Coordinate(
                            x=-42,
                            y=-55,
                            z=-18,
                            statistic_value=6.1,
                            statistic_type="T",
                            cluster_size=120,
                            cluster_measure="voxels",
                        )
                    ],
                ),
                Analysis(
                    name=split_name,
                    table_id="tbl1",
                    metadata={"split": {"half": "inverse", "original_index": 0}},
                    coordinates=[
                        Coordinate(
                            x=22,
                            y=-4,
                            z=-20,
                            statistic_value=-4.2,
                            statistic_type="T",
                            cluster_size=40,
                            cluster_measure="voxels",
                        )
                    ],
                ),
                Analysis(name="Houses > Faces", table_id="tbl1"),
            ]
        ),
        "prose": _collection(
            [
                Analysis(
                    name="amygdala seed",
                    table_id="prose",
                    # The prose model's own word says "result": the roles stage's decision stands.
                    metadata={
                        "source": "prose",
                        "role": "result",
                        "passages": [0],
                        "set_role": _decided("anchor", origin="text", anchor_kind="seed"),
                    },
                    coordinates=[Coordinate(x=-22, y=-4, z=-20)],
                ),
            ]
        ),
    }
    root = tmp_path / "pond"
    # As sync does: stage1 after the parse, with the parse's splits.
    target = nspond.write_article(
        root, BASE, ArticleExtractionBundle(content, metadata), per_table, [], stage1=False
    )
    inputs = ParseInputs(
        article_id="art-1",
        text_copy=text_copy,
        dois=[identifier.doi] if dois is None and identifier.doi else dois or [],
        base_study_id=BASE,
        triage={
            "is_meta_analysis": False,
            "publication_types": ["Journal Article"],
            "tables": [
                {"table_id": "tbl1", "passes": True, "score": 0.97, "route": "read"},
                {"table_id": "tbl2", "passes": False, "score": 0.02, "route": "gate"},
                {"table_id": "tbl3", "passes": True, "score": 0.8, "route": "gate"},
            ],
        },
        excluded={"tbl3": {"reason": "not_coordinates", "note": "a design matrix"}},
        readings={"tbl1": "coordinates"},
        prose=_prose(TEXT, PASSAGE),
        passages_kept=1,
        restated=2,
        fingerprints={"extract": "fp-extract", "space": "fp-space"},
        model="nu-v24",
    )
    splits = {}
    summary = paper_parse.write(
        target, ArticleExtractionBundle(content, metadata), per_table, inputs, splits=splits
    )
    nspond.write_stage1(target, per_table, True, splits)
    # study_schema's layout writes unset fields as null; the assertions ignore them.
    paper = _compact(json.loads((target / "parse" / "parsed_paper.json").read_text()))
    parse = _compact(json.loads((target / "parse" / "coordinate_parse.json").read_text()))
    return paper, parse, {**summary, "dir": target / "parse"}


def _supplemented(tmp_path, content):
    """`content` with one Word supplement appended: its text and a "Table S1"."""
    from ingestion_workflow.services import supplements as sp

    out = tmp_path / "supp"
    out.mkdir()
    (out / "text.txt").write_text("Table S1. Peaks of the conjunction.\nL insula -34 16 -6\n")
    (out / "table-s1.csv").write_text("Region,x,y,z\nL insula,-34,16,-6\n")
    item = sp.Supplement("pmc", "https://pmc/mmc1.docx", "mmc1.docx", label="Data 1", path=str(out / "mmc1.docx"),
                         text_path=str(out / "text.txt"), read_by="docling", tables=[
                             ExtractedTable(table_id="table-s1", raw_content_path=out / "table-s1.csv",
                                            caption="Table S1. Peaks of the conjunction.").to_dict()])
    return sp.append(content, [item], tmp_path / "joined")


def test_a_supplement_is_listed_its_tables_labelled_and_its_text_a_supplement_section(tmp_path):
    paper, _, _ = _written(tmp_path, supplemented=True)

    assert paper["supplements"] == [{"label": "Data 1", "url": "https://pmc/mmc1.docx", "fetched": True}]
    labels = {t["table_id"]: t.get("label") for t in paper["tables"]}
    assert labels["s1-table-s1"] == "Table S1" and labels["tbl1"] is None
    assert paper["sections"][-1]["kind"] == "supplement"


def test_only_the_coordinate_parse_names_the_table_extractor(written):
    paper, parse, _ = written
    assert "model" not in paper["header"]["producer"]
    assert parse["header"]["producer"]["model"] == "nu-v24"


def test_a_paper_without_supplements_lists_none(written):
    paper, _, _ = written
    assert "supplements" not in paper
    assert all("label" not in t for t in paper["tables"])


def _compact(value):
    if isinstance(value, dict):
        return {k: _compact(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_compact(v) for v in value]
    return value


def _validate(instance, name):
    jsonschema = pytest.importorskip("jsonschema")
    jsonschema.validate(instance, load(name))


def test_both_files_validate_against_the_json_schema(written):
    _, _, summary = written
    # As written, nulls and all.
    _validate(json.loads((summary["dir"] / "parsed_paper.json").read_text()), "parsed-paper")
    _validate(
        json.loads((summary["dir"] / "coordinate_parse.json").read_text()), "coordinate-parse"
    )
    assert "parse_omitted" not in summary


def test_the_bibliography_carries_structured_authors_and_validates(tmp_path):
    ut = pp.Institution(ror="00hj54h04", name="The University of Texas at Austin", country="US")
    # ORCID's own documentation iD (a fictional researcher).
    listed = [
        Author(name="Jones, S", orcid="0000-0002-1825-0097", openalex_id="A5000000001",
               affiliations=[pp.Affiliation(text="UT Austin", institutions=[ut])],
               corresponding=True, emails=["jones@example.org"]),
        Author(name="Smith, J", corresponding=False),
    ]
    _, _, summary = _written(tmp_path, authors=listed, authors_provider="openalex",
                             correspondence_emails=["lab@example.org"])
    paper = json.loads((summary["dir"] / "parsed_paper.json").read_text())
    _validate(paper, "parsed-paper")
    bib = paper["bibliography"]
    assert (bib["authors_provider"], bib["correspondence_emails"]) == (
        "openalex", ["lab@example.org"])
    jones, smith = ({k: v for k, v in a.items() if v is not None} for a in bib["authors"])
    assert jones == {"name": "Jones, S", "orcid": "0000-0002-1825-0097",
                     "openalex_id": "A5000000001", "corresponding": True,
                     "emails": ["jones@example.org"],
                     "affiliations": [{"text": "UT Austin", "institutions": [{
                         "ror": "00hj54h04", "name": "The University of Texas at Austin",
                         "country": "US"}]}]}
    assert smith == {"name": "Smith, J", "corresponding": False}


@pytest.mark.parametrize("venue, sent", [
    # PLoS ONE's OpenAlex source
    (pp.Venue(openalex_id="S202381698", match="doi"), {"openalex_id": "S202381698",
                                                      "match": "doi"}),
    (pp.Venue(openalex_id="S202381698", match="fuzzy", score=96.0),
     {"openalex_id": "S202381698", "match": "fuzzy", "score": 96.0}),
    (None, None),
])
def test_the_bibliography_carries_the_venue_beside_the_journal_s_name(tmp_path, venue, sent):
    _, _, summary = _written(tmp_path, venue=venue)
    paper = json.loads((summary["dir"] / "parsed_paper.json").read_text())
    _validate(paper, "parsed-paper")
    assert paper["bibliography"]["journal"] == "PLoS ONE"
    assert _compact(paper["bibliography"]["venue"]) == sent


def test_the_parsed_paper_points_at_the_synced_text(written):
    paper, parse, _ = written
    assert paper["text_path"] == "processed/pubget/text.txt"
    assert paper["text_length"] == len(TEXT)
    assert parse["text_sha256"] == paper["text_sha256"]


def test_bibliography_and_meta_analysis_come_from_metadata_and_triage(written):
    paper, _, _ = written
    bib = paper["bibliography"]
    assert bib["title"] == "Faces and houses"
    assert [a["name"] for a in bib["authors"]] == ["Jones, S"]
    assert bib["language"] == ["eng"]
    assert bib["publication_types"] == ["Journal Article"]
    assert paper["is_meta_analysis"] is False
    assert paper["header"]["identifiers"] == {
        "pmid": "22848644", "pmcid": "PMC3407125", "doi": "10.1371/journal.pone.0041873",
        "publication_status": "published"}
    assert paper["header"]["neurostore_base_study_id"] == BASE
    assert bib["provider"] == "pubmed"
    assert "abstract" not in bib and "abstract_provider" not in bib


#: The licence nobody stated, all rights reserved, as the metadata stage writes it.
ASSUMED = {"license_id": "all_rights_reserved", "determination": "assumed"}
#: PMC10518222's TDM manuscript, as PMC's cloud record codes it.
TDM = pp.License(license_id="all_rights_reserved", determination="stated",
                 stated_by="pmc_cloud", stated_as="TDM")


def test_the_text_copy_and_the_paper_carry_the_licences_the_metadata_decided(tmp_path):
    reported = pp.ReportedCopy(
        route="repository", version="am", reported_by="openalex",
        url="https://europepmc.org/articles/pmc3407125?pdf=render",
        license=pp.License(license_id="cc_by", determination="stated", stated_by="openalex",
                           stated_as="cc-by"))
    text_copy = COPY.model_copy(update={"license": CC_BY})
    paper, _, _ = _written(tmp_path, text_copy=text_copy, oa_status="gold",
                           reported_copies=[reported])
    cc_by = CC_BY.model_dump(mode="json", exclude_none=True)
    assert paper["text_copy"] == {"route": "pmc", "version": "vor", "access": "public",
                                  "license": cc_by}
    assert {k: v for k, v in paper["bibliography"]["license"].items() if v is not None} \
        == ASSUMED
    assert paper["bibliography"]["oa_status"] == "gold"
    assert paper["reported_copies"] == [reported.model_dump(mode="json", exclude_none=True)]
    assert "open_access" not in paper["bibliography"]


def test_a_paper_without_a_decided_licence_is_not_parsed(tmp_path):
    with pytest.raises(ValueError, match="holds no licence for the paper"):
        _written(tmp_path, license=None)


def test_the_parse_header_names_the_base_study_outside_the_identifiers(written):
    _, parse, _ = written
    assert parse["header"]["neurostore_base_study_id"] == BASE
    assert "neurostore_base_study_id" not in parse["header"]["identifiers"]


@pytest.mark.parametrize("source, copy, license, expected", [
    # bioRxiv's PDF of the preprint, its licence as OpenAlex gives the URL.
    ("pdf",
     DownloadCopy(route=CopyRoute.preprint_server, version=CopyVersion.submitted,
                  access=CopyAccess.public, preprint_server="biorxiv",
                  url="https://www.biorxiv.org/content/10.1101/2025.05.13.653896v1.full.pdf"),
     pp.License(license_id="cc_by_nc_nd", determination="stated", stated_by="openalex",
                stated_as="cc-by-nc-nd"),
     {"route": "preprint_server", "version": "submitted", "access": "public",
      "url": "https://www.biorxiv.org/content/10.1101/2025.05.13.653896v1.full.pdf",
      "preprint_server": "biorxiv"}),
    # PMC10518222, an NIH manuscript PMC offers for text mining only.
    ("pmc", DownloadCopy(route=CopyRoute.pmc, version=CopyVersion.am, access=CopyAccess.tdm_grant),
     TDM, {"route": "pmc", "version": "am", "access": "tdm_grant"}),
])
def test_the_text_copy_is_written_as_its_download_recorded_it(tmp_path, source, copy, license,
                                                                expected):
    meta = ArticleMetadata(title="", copy_licenses={source: license, "pubget": CC_BY})
    paper, _, _ = _written(tmp_path, text_copy=paper_parse.held_copy(copy, meta, source))
    assert paper["text_copy"] == {**expected,
                                  "license": license.model_dump(mode="json", exclude_none=True)}


def test_a_copy_the_metadata_holds_no_licence_for_has_no_text_copy():
    meta = ArticleMetadata(title="", copy_licenses={"pubget": CC_BY})
    copy = DownloadCopy(route=CopyRoute.publisher, version=CopyVersion.vor,
                        access=CopyAccess.tdm_grant)
    with pytest.raises(LookupError, match="no licence for the wiley copy"):
        paper_parse.held_copy(copy, meta, "wiley")


@pytest.mark.parametrize("identifier, expected", [
    # bioRxiv's DOI alone: the paper is known only as a preprint.
    (Identifier(preprint_dois=["10.1101/2025.05.13.653896"]),
     {"preprint_dois": [{"doi": "10.1101/2025.05.13.653896", "server": "biorxiv"}],
      "publication_status": "preprint"}),
    # A PubMed record beside it: published, the preprint's DOI kept as a preprint's.
    (Identifier(pmid="40462995", preprint_dois=["10.1101/2025.05.13.653896"]),
     {"pmid": "40462995",
      "preprint_dois": [{"doi": "10.1101/2025.05.13.653896", "server": "biorxiv"}],
      "publication_status": "published"}),
    # A PMC copy alone beside it is published too.
    (Identifier(pmcid="PMC12132522", preprint_dois=["10.1101/2025.05.13.653896"]),
     {"pmcid": "PMC12132522",
      "preprint_dois": [{"doi": "10.1101/2025.05.13.653896", "server": "biorxiv"}],
      "publication_status": "published"}),
    # A Cold Spring Harbor journal shares bioRxiv's prefix and is no preprint.
    (Identifier(doi="10.1101/gr.112680.110"),
     {"doi": "10.1101/gr.112680.110", "publication_status": "published"}),
    # dpl6phhniqbj: its journal DOI and its bioRxiv preprint's, whichever the catalog presents.
    (Identifier(doi="10.1002/hbm.25137", preprint_dois=["10.1101/2020.03.25.008318"]),
     {"doi": "10.1002/hbm.25137",
      "preprint_dois": [{"doi": "10.1101/2020.03.25.008318", "server": "biorxiv"}],
      "publication_status": "published"}),
    # Research Square and medRxiv, one paper's two preprints.
    (Identifier(preprint_dois=["10.21203/rs.3.rs-2556690/v2", "10.1101/2019.12.17.19014415"]),
     {"preprint_dois": [{"doi": "10.1101/2019.12.17.19014415", "server": "medrxiv"},
                        {"doi": "10.21203/rs.3.rs-2556690/v2", "server": "researchsquare"}],
      "publication_status": "preprint"}),
])
def test_a_preprint_server_s_doi_is_a_preprint_s(tmp_path, identifier, expected):
    paper, _, _ = _written(tmp_path, identifier)
    assert paper["header"]["identifiers"] == expected


def test_two_doi_rows_of_a_version_of_record_are_not_written(tmp_path):
    """The catalog holds two `doi` rows for 298 articles, most of them two works fused; only
    a repair says one is the other's alternative."""
    with pytest.raises(ValueError, match="two DOIs of a version of record"):
        _written(tmp_path, Identifier(doi="10.1002/hbm.25137"),
                 dois=["10.1002/hbm.25137", "10.1371/journal.pone.0041873"])


def test_a_second_doi_the_catalog_holds_as_an_alternative_is_not_a_failure(tmp_path):
    paper, _, _ = _written(tmp_path, Identifier(
        doi="10.1002/hbm.25137", alternative_dois=["10.1371/journal.pone.0041873"]))
    assert paper["header"]["identifiers"] == {
        "doi": "10.1002/hbm.25137", "alternative_dois": ["10.1371/journal.pone.0041873"],
        "publication_status": "published"}


def _pubmed(types, ids):
    """PubMed's record as the metadata stage stores it, with its types and article ids."""
    return {"pubmed": {
        "MedlineCitation": {"Article": {"Language": "eng", "PublicationTypeList": {
            "PublicationType": [{"#text": t, "@UI": ui} for t, ui in types]}}},
        "PubmedData": {"ArticleIdList": {
            "ArticleId": [{"#text": v, "@IdType": k} for k, v in ids]}}}}


PREPRINT_RECORD = [("Preprint", "D000076942"), ("Journal Article", "D016428")]


@pytest.mark.parametrize("identifier, ids, expected", [
    # guzoq7cqzesu: PubMed's and PMC's records of a medRxiv preprint (PMID 34845462).
    (Identifier(pmid="34845462", pmcid="PMC8629206",
                preprint_dois=["10.1101/2021.11.23.21266761"]),
     [("pubmed", "34845462"), ("pmc", "PMC8629206"), ("doi", "10.1101/2021.11.23.21266761")],
     {"preprint_dois": [{"doi": "10.1101/2021.11.23.21266761", "server": "medrxiv"}],
      "preprint_pmids": ["34845462"], "preprint_pmcids": ["PMC8629206"],
      "publication_status": "preprint"}),
    # PubMed's record of a preprint, and nothing else known: a preprint.
    (Identifier(pmid="34845462"), [("pubmed", "34845462")],
     {"preprint_pmids": ["34845462"], "publication_status": "preprint"}),
    # A PMC copy the preprint's PubMed record does not list is the version of record's.
    (Identifier(pmid="34845462", pmcid="PMC3407125",
                preprint_dois=["10.1101/2021.11.23.21266761"]),
     [("pubmed", "34845462"), ("doi", "10.1101/2021.11.23.21266761")],
     {"pmcid": "PMC3407125", "preprint_pmids": ["34845462"],
      "preprint_dois": [{"doi": "10.1101/2021.11.23.21266761", "server": "medrxiv"}],
      "publication_status": "published"}),
])
def test_pubmed_s_record_of_a_preprint_is_a_preprint_s(tmp_path, identifier, ids, expected):
    paper, _, _ = _written(tmp_path, identifier, raw_metadata=_pubmed(PREPRINT_RECORD, ids))
    assert paper["header"]["identifiers"] == expected


def test_the_preprint_s_pmid_the_catalog_holds_beside_the_paper_s_is_the_preprint_s(tmp_path):
    # vrr7x2ygtjdt once btk5tlwqap5k, the bioRxiv preprint's PubMed record, was merged in.
    identifier = Identifier(pmid="38345852", pmcid="PMC10942577", doi="10.7554/elife.92563",
                            preprint_dois=["10.1101/2023.09.27.559792"],
                            preprint_pmids=["37808793"], preprint_pmcids=["PMC10592780"])
    paper, _, _ = _written(tmp_path, identifier)
    assert paper["header"]["identifiers"] == {
        "pmid": "38345852", "pmcid": "PMC10942577", "doi": "10.7554/elife.92563",
        "preprint_dois": [{"doi": "10.1101/2023.09.27.559792", "server": "biorxiv"}],
        "preprint_pmids": ["37808793"], "preprint_pmcids": ["PMC10592780"],
        "publication_status": "published"}


def test_a_preprint_pmid_held_beside_a_preprint_record_keeps_both(tmp_path):
    """A work indexed on two preprint servers: the catalog holds one server's PubMed record
    beside the article, and the article's own PMID is the other's, typed Preprint. The
    pairing is assembled from the two real records above."""
    identifier = Identifier(pmid="34845462", preprint_pmids=["37808793"])
    paper, _, _ = _written(tmp_path, identifier,
                           raw_metadata=_pubmed(PREPRINT_RECORD, [("pubmed", "34845462")]))
    assert paper["header"]["identifiers"] == {
        "preprint_pmids": ["34845462", "37808793"], "publication_status": "preprint"}


@pytest.mark.parametrize("source", ["semantic_scholar", "openalex", "elsevier", "jats"])
def test_the_abstract_is_credited_to_the_metadata_s_provider(tmp_path, source):
    paper, _, summary = _written(tmp_path, source=source, abstract="Faces activate the FFA.")
    bib = paper["bibliography"]
    assert (bib["provider"], bib["abstract_provider"]) == (source, source)
    _validate(json.loads((summary["dir"] / "parsed_paper.json").read_text()), "parsed-paper")


def test_a_merged_abstract_is_credited_to_the_provider_it_came_from(tmp_path):
    paper, _, _ = _written(tmp_path, source="semantic_scholar", abstract="Faces activate the FFA.",
                           abstract_provider="pubmed")
    bib = paper["bibliography"]
    assert (bib["provider"], bib["abstract_provider"]) == ("semantic_scholar", "pubmed")


@pytest.mark.parametrize("source, error", [
    (None, "the metadata record names no provider"),
    ("elsevier_fallback", "'elsevier_fallback' is not a valid MetadataSource"),
])
def test_a_metadata_record_without_a_study_schema_provider_is_not_parsed(tmp_path, source, error):
    with pytest.raises(ValueError, match=error):
        _written(tmp_path, source=source)


#: Servers study_schema names by a record's type, never by a DOI prefix: an eLife reviewed
#: preprint shares 10.7554 with the published articles, so `preprint_server` must not
#: claim it.
NOT_BY_PREFIX = {"elife"}


def test_every_preprint_server_ingestion_knows_is_one_study_schema_names():
    from ingestion_workflow.utils.preprints import PREPRINT_SERVERS, preprint_server

    assert {s.name for s in PREPRINT_SERVERS} == {
        s.value for s in pp.PreprintServer} - NOT_BY_PREFIX
    assert preprint_server("10.7554/elife.92563") is None


def test_tables_carry_body_rows_and_triage(written):
    paper, _, _ = written
    tbl1 = next(t for t in paper["tables"] if t["table_id"] == "tbl1")
    assert tbl1["column_headings"] == ["Region", "x", "y", "z", "t", "k"]
    assert [r["row"] for r in tbl1["rows"]] == [0, 1, 2, 3]
    assert tbl1["rows"][1]["cells"][0] == "Fusiform gyrus"
    tbl3 = next(t for t in paper["tables"] if t["table_id"] == "tbl3")
    assert tbl3["triage"]["excluded_by_hand"] is True


def test_cells_name_the_rows_the_points_sit_in(written):
    _, parse, _ = written
    by_name = {}
    for a in parse["analyses"]:
        by_name.setdefault(a["name"], []).append(a)
    original, inverse = by_name["Faces > Houses"]
    assert original["cells"] == [{"row": 1, "column_group": 0}]
    assert original["points"][0]["row"] == 1
    assert inverse["cells"] == [{"row": 2, "column_group": 0}]
    # A contrast with no coordinates cites the row that names it.
    null = by_name["Houses > Faces"][0]
    assert null["points"] == [] and null["cells"] == [{"row": 3, "column_group": 0}]


def test_a_nul_the_model_wrote_in_a_name_is_sent_as_a_replacement_character(tmp_path):
    # kyxkihptrdtb's table lost the x of "x = 33"; the analyses model wrote a NUL in its place.
    name = "Face vs Random. Seed: right fusiform. \u00d7 \x00 = 33"
    _, parse, _ = _written(tmp_path, split_name=name)
    halves = [pp.ParsedAnalysis(**a) for a in parse["analyses"] if a["name"].startswith("Face vs")]
    assert len(halves) == 2
    for a in halves:
        assert a.name == "Face vs Random. Seed: right fusiform. \u00d7 \ufffd = 33"
        assert a.key == keys.analysis_key(a.name, "MNI", a.points)
    assert "\x00" not in json.dumps(parse, ensure_ascii=False)


def test_every_key_is_the_one_its_name_space_and_points_give(written):
    _, parse, _ = written
    analyses = [pp.ParsedAnalysis(**a) for a in parse["analyses"]]
    by_origin = {}
    for a in analyses:
        by_origin.setdefault((a.origin, bool(a.points)), []).append(a)
    # A table analysis, one with no points, and a text analysis.
    assert set(by_origin) == {("table", True), ("table", False), ("text", True)}
    for a in analyses:
        assert a.key == keys.key_for(a)
        assert a.key == keys.analysis_key(a.name, "MNI", a.points)
    (null,) = by_origin[("table", False)]
    assert null.key == keys.analysis_key("Houses > Faces", "MNI", [])
    # The halves of the split share a name and differ by their points.
    original, inverse = by_origin[("table", True)]
    assert original.name == inverse.name and original.key != inverse.key


def test_the_sign_split_is_declared_not_left_in_the_name(written):
    _, parse, _ = written
    halves = [a for a in parse["analyses"] if a["name"] == "Faces > Houses"]
    assert [a["split"]["half"] for a in halves] == ["original", "inverse"]
    assert [a["split"].get("original_analysis") for a in halves] == [None, halves[0]["key"]]
    assert not any(a["name"].endswith("(inverse)") for a in parse["analyses"])
    # The stage composed the inverse half's name; the original's is printed.
    assert [a.get("name_is_printed") for a in halves] == [None, False]


def test_stage1_carries_each_halfs_sign_split_with_the_parses_key(written):
    _, parse, summary = written
    stage1 = json.loads((summary["dir"].parent / "stage1" / "analyses.json").read_text())
    declared = [a["split"] for a in parse["analyses"] if a.get("split")]
    assert [a["split"] for a in stage1["analyses"] if a.get("split")] == declared
    assert declared[1]["original_analysis"] == parse["analyses"][0]["key"]


def test_points_carry_no_sign_and_use_the_shared_statistic_kinds(written):
    _, parse, _ = written
    point = parse["analyses"][0]["points"][0]
    assert "sign" not in point
    assert point["values"] == [{"kind": "t", "value": 6.1}]
    assert point["cluster_measure"] == "voxels"
    assert [schema_kind(k) for k in ("T", "Z", "F", "B", "P", None, "?")] == [
        "t",
        "z",
        "f",
        "beta",
        "p",
        "other",
        "other",
    ]


def test_a_prose_analysis_s_spans_are_where_its_points_are_printed(written):
    _, parse, _ = written
    seed = next(a for a in parse["analyses"] if a["origin"] == "text")
    start = TEXT.index("-22, -4, -20")
    span = {"start_char": start, "end_char": start + len("-22, -4, -20")}
    assert seed["text_spans"] == [span]
    assert seed["points"][0]["text_span"] == span
    assert (seed["role"], seed["anchor_kind"]) == ("anchor", "seed")


def test_every_role_is_the_roles_stage_s_decision(written):
    _, parse, _ = written
    roles = [(a["name"], a["role"], a["role_source"]) for a in parse["analyses"]]
    assert roles == [
        ("Faces > Houses", "result", "set-role-table@1"),
        ("Faces > Houses", "result", "set-role-table@1"),
        ("Houses > Faces", "result", "set-role-table@1"),
        ("amygdala seed", "anchor", "set-role-text@1"),
    ]
    assert {a["role_confidence"] for a in parse["analyses"]} == {0.9}


def test_two_analyses_of_one_passage_get_two_keys(tmp_path):
    passage = (
        "Faces activated the FFA (40, -52, -18; t = 5.1) "
        "and houses the PPA (x = 28, y = \u221246, z = \u22128)."
    )
    text = f"Results\n\n{passage}\n"
    collection = _collection(
        [
            Analysis(
                name=name,
                table_id="prose",
                metadata={"source": "prose", "passages": [0]},
                coordinates=[Coordinate(x=x, y=y, z=z)],
            )
            for name, (x, y, z) in (("faces", (40, -52, -18)), ("houses", (28, -46, -8)))
        ]
    )
    inputs = _inputs(prose=_prose(text, passage))
    built = [
        paper_parse._prose_analysis(
            a, collection, paper_parse._Text(text), inputs, _roles(text)
        )
        for a in collection.analyses
    ]
    assert [text[a.text_spans[0].start_char : a.text_spans[0].end_char] for a in built] == [
        "40, -52, -18",
        "28, y = \u221246, z = \u22128",
    ]
    assert built[0].key != built[1].key


def _one_prose(metadata, passage="The peak is marked in Figure 2 (40, -52, -18)."):
    text = paper_parse._Text(f"Results\n\n{passage}\n")
    collection = AnalysisCollection(
        slug="t",
        coordinate_space=CoordinateSpace.MNI,
        analyses=[
            Analysis(
                name="marked peak",
                table_id="prose",
                metadata={"source": "prose", "passages": [0], "held": False, **metadata},
                coordinates=[Coordinate(x=40, y=-52, z=-18)],
            )
        ],
    )
    roles = paper_parse._Roles(text, [])
    inputs = _inputs(prose=_prose(text.text, passage))
    return paper_parse._prose_analysis(collection.analyses[0], collection, text, inputs, roles), roles


def test_a_set_without_a_role_from_the_roles_stage_is_not_parsed():
    """No default: neither the prose model's role word nor `result` stands in."""
    for metadata in ({"role": "result"}, {"set_role": {**_decided(), "role_source": None}}):
        with pytest.raises(paper_parse.MissingRole, match="no role from the roles stage"):
            _one_prose(metadata)


def test_the_prose_model_s_role_word_is_not_read():
    built, _ = _one_prose({"role": "figure", "set_role": _decided("result", origin="text")})
    assert (built.role, built.anchor_kind, built.role_source) == ("result", None, "set-role-text@1")


def test_a_point_printed_only_with_a_sign_reversed_keeps_no_span_and_says_so():
    """The extraction dropped the minus that a space parts from x; the text still prints it."""
    passage = "Activity in the left internal capsule (\u2212 40, -52, -18) increased."
    built, roles = _one_prose({"set_role": _decided(origin="text")}, passage)
    assert built.points[0].text_span is None
    (note,) = [o for o in roles.omitted if o.kept]
    printed = "\u2212 40, -52, -18"
    at = roles.text.text.index(printed)
    assert note.reason == (
        "kept; point (40, -52, -18) has no text_span: its passage prints it only with a "
        f"sign reversed, {printed!r} at {at}-{at + len(printed)}"
    )


def test_a_mirror_printed_outside_the_set_s_passages_is_not_noted():
    """The other hemisphere's peak elsewhere in the paper belongs to another set."""
    passage = "The right peak is listed in Table 2."
    text = paper_parse._Text(f"Results\n\nThe left peak (-40, -52, -18).\n\n{passage}\n")
    collection = _collection([
        Analysis(name="right", metadata={"source": "prose", "passages": [0]},
                 coordinates=[Coordinate(x=40, y=-52, z=-18)])
    ])
    roles = paper_parse._Roles(text, [])
    inputs = _inputs(prose=_prose(text.text, passage))
    built = paper_parse._prose_analysis(collection.analyses[0], collection, text, inputs, roles)
    assert built.points[0].text_span is None
    assert not [o for o in roles.omitted if o.kept]


def test_a_point_printed_as_stored_gets_no_sign_note():
    built, roles = _one_prose({"set_role": _decided(origin="text")})
    assert built.points[0].text_span is not None
    assert not [o for o in roles.omitted if o.kept]


def test_prior_study_evidence_is_placed_in_the_parsed_paper_s_text():
    passage = "Peaks matched Smith et al. (40, -52, -18)."
    cited = "Peaks matched Smith et al."
    elsewhere = {"text": cited, "start_char": 0, "end_char": len(cited)}  # offsets of another text
    missing = {"text": "A sentence this text does not hold at all, anywhere."}
    built, roles = _one_prose(
        {"set_role": _decided("reference", origin="text", prior=True, evidence=[elsewhere, missing])},
        passage,
    )
    at = len("Results\n\n")
    assert (built.role, built.from_prior_study) == ("reference", True)
    assert [(s.start_char, s.end_char) for s in built.prior_study_evidence] == [(at, at + len(cited))]
    assert [o.kept for o in roles.omitted] == [True]
    assert "a citing sentence is not in the parsed paper's text" in roles.omitted[0].reason


def test_every_table_gets_its_reading(written):
    _, parse, _ = written
    readings = {t["table_id"]: t["reading"] for t in parse["tables"]}
    assert readings == {
        "tbl1": "coordinates",
        "tbl2": "rejected_by_triage",
        "tbl3": "excluded_by_hand",
    }
    assert parse["text_sweep"] == {
        "passages_found": 1,
        "passages_read": 1,
        "truncated": False,
        "points_dropped_as_table_restatements": 2,
    }


def test_the_parse_id_is_the_analyses_fingerprint(written, tmp_path):
    _, parse, _ = written
    assert len(parse["parse_id"]) == 64
    assert parse["header"]["inputs"][0] == {
        "artifact_kind": "parsed_paper",
        "fingerprint": parse["text_sha256"],
    }


def _insula(text, prose):
    collection = _collection(
        [
            Analysis(
                name="insula",
                table_id="prose",
                metadata={"source": "prose", "passages": [0]},
                coordinates=[Coordinate(x=-34, y=18, z=2)],
            )
        ]
    )
    roles = _roles(text)
    built = paper_parse._prose_analysis(
        collection.analyses[0], collection, paper_parse._Text(text),
        _inputs(prose=prose), roles,
    )
    return built, [o.reason for o in roles.omitted]


def test_a_repeated_passage_is_placed_at_its_own_copy_not_the_first():
    # htv7t5aoho5n: the abstract repeats the result sentence; the passage is the second.
    passage = "The peak lay in the left insula (x = \u221234, y = 18, z = 2)."
    text = f"Abstract\n\n{passage}\n\nResults\n\n{passage}\n"
    second = text.rindex(passage)
    prose = {"text_sha256": paper_parse._Text(text).sha256,
             "passages": [{"span": [second, second + len(passage)], "text": passage}]}
    built, _ = _insula(text, prose)
    (span,) = built.text_spans
    assert span.start_char > second
    assert text[span.start_char : span.end_char] == "\u221234, y = 18, z = 2"


def test_a_prose_point_is_placed_in_its_sentence_not_at_a_table_row_printing_it():
    # From a sampled paper: the sentence glues the minus to the value before it,
    # which the parse once missed, placing the point at a table row instead.
    sentence = "The peak lay in the cuneus (\u2212 9 23\u201315) after training."
    text = f"Table 1\n\nCuneus\t\u22129\t23\t\u221215\n\nResults\n\n{sentence}\n"
    collection = _collection(
        [
            Analysis(
                name="cuneus",
                table_id="prose",
                metadata={"source": "prose", "passages": [0]},
                coordinates=[Coordinate(x=-9, y=23, z=-15)],
            )
        ]
    )
    inputs = _inputs(prose=_prose(text, sentence))
    built = paper_parse._prose_analysis(
        collection.analyses[0], collection, paper_parse._Text(text), inputs, _roles(text)
    )
    (point,) = built.points
    span = point.text_span
    assert text[span.start_char : span.end_char] == "\u2212 9 23\u201315"


def test_an_analysis_not_in_the_text_is_omitted_with_its_reason():
    collection = _collection(
        [
            Analysis(
                name="lost",
                table_id="prose",
                metadata={"source": "prose", "passages": [0]},
                coordinates=[Coordinate(x=1, y=2, z=3)],
            )
        ]
    )
    roles = _roles("Results only.")
    inputs = _inputs(prose={"text_sha256": roles.text.sha256, "passages": []})
    built = paper_parse._prose_analysis(
        collection.analyses[0], collection, roles.text, inputs, roles
    )
    assert built is None
    assert [(o.name, o.table_id, o.reason) for o in roles.omitted] == [
        ("lost", None, "it names no passage of the parsed paper's text")
    ]


def test_a_point_printed_outside_its_passage_is_not_placed_there():
    # d47umdi7b5aj: a prose point printed once, in an inlined table far from its passage.
    passage = "The insula was active in both groups."
    text = f"Results\n\n{passage}\n\nTable 2\nInsula\t\u221234\t18\t2\n"
    built, _ = _insula(text, _prose(text, passage))
    (span,) = built.text_spans
    assert text[span.start_char : span.end_char] == passage
    assert built.points[0].text_span is None


def test_passages_indexing_another_text_place_nothing():
    text = "Results\n\nThe peak lay in the left insula (x = \u221234, y = 18, z = 2).\n"
    stale = _prose(text, "The peak")
    stale["text_sha256"] = "0" * 64
    assert _insula(text, stale) == (None, ["its passages index another text than the parsed paper's"])
    assert _insula(text, {"passages": [{"text": "The peak"}]})[0] is None  # a prose result from before spans


def _parse(tmp_path, markup, per_table, text="Results\n", caption=None, footer=None, **inputs):
    """coordinate_parse over one table `tbl1` read from `markup`."""
    from ingestion_workflow.services.paper_parse import _grid

    (tmp_path / "t.html").write_text(markup, encoding="utf-8")
    grid = _grid(tmp_path / "t.html")
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[_bare_table("tbl1", caption, grid.headings, footer)],
    )
    return paper_parse.coordinate_parse(
        paper,
        text,
        {"tbl1": grid},
        per_table,
        _inputs(**inputs),
    )


SHARED = """<table>
<tr><th>Region</th><th>x</th><th>y</th><th>z</th></tr>
<tr><td>Fear &gt; Neutral</td><td></td><td></td><td></td></tr>
<tr><td>Amygdala</td><td>22</td><td>-4</td><td>-20</td></tr>
<tr><td>Insula</td><td>36</td><td>20</td><td>4</td></tr>
<tr><td>Surprise &gt; Neutral</td><td></td><td></td><td></td></tr>
<tr><td>Precuneus</td><td>-10</td><td>-39</td><td>44</td></tr>
<tr><td>Insula</td><td>36</td><td>20</td><td>4</td></tr>
<tr><td>Fear intercept</td><td></td><td></td><td></td></tr>
<tr><td>Insula</td><td>36</td><td>20</td><td>4</td></tr>
</table>"""


def test_a_coordinate_printed_in_two_rows_goes_to_its_own_analysis(tmp_path):
    collection = _collection(
        [
            Analysis(
                name="Fear > Neutral",
                coordinates=[Coordinate(x=22, y=-4, z=-20), Coordinate(x=36, y=20, z=4)],
            ),
            Analysis(
                name="Surprise > Neutral",
                coordinates=[Coordinate(x=-10, y=-39, z=44), Coordinate(x=36, y=20, z=4)],
            ),
            # Its only point is printed in all three blocks; the row naming it decides.
            Analysis(name="Fear intercept", coordinates=[Coordinate(x=36, y=20, z=4)]),
        ]
    )
    parse, omitted = _parse(tmp_path, SHARED, {"tbl1": collection})
    assert [[(c.row, c.column_group) for c in a.cells] for a in parse.analyses] == [
        [(1, 0), (2, 0)],
        [(4, 0), (5, 0)],
        [(7, 0)],
    ]
    assert omitted == []


def test_of_one_table_stored_twice_the_parse_keeps_the_captioned_copy(tmp_path):
    """PMID 32756878's Table 2, as ACE stored it (`2`, no caption) and as the article's
    HTML prints it (`html-table-5`, captioned). The same analysis read from both is one
    analysis; it keeps the captioned table, in the place the first copy held."""
    from pathlib import Path

    from ingestion_workflow.services.paper_parse import _grid

    pair = Path(__file__).parents[1] / "data" / "ace_duplicate_tables"
    grids = {"2": _grid(pair / "2.html"), "html-table-5": _grid(pair / "html-table-5.html")}
    caption = "Significant clusters from group level analyses"
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[_bare_table("2", None, grids["2"].headings),
                _bare_table("html-table-5", caption, grids["html-table-5"].headings)],
    )
    points = [(18, -88, -6), (-6, 4, 62), (-6, 32, -16), (-12, 48, 48)]

    def read(table_id):
        return _collection([Analysis(name="Tweets > baseline", table_id=table_id,
                                     coordinates=[Coordinate(x=x, y=y, z=z) for x, y, z in points])])

    parse, omitted = paper_parse.coordinate_parse(
        paper, "Results\n", grids, {"2": read("2"), "html-table-5": read("html-table-5")},
        _inputs(readings={"2": "coordinates", "html-table-5": "coordinates"}),
    )
    (kept,) = parse.analyses
    assert kept.table_id == "html-table-5"
    (repeat,) = omitted
    assert repeat.table_id == "2"
    assert "it repeats a kept analysis" in repeat.reason and "table html-table-5" in repeat.reason


def _decorated_parse(grid, points):
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[_bare_table("t", None, grid.headings)],
    )
    coordinates = [Coordinate(x=x, y=y, z=z) for x, y, z in points]
    collection = _collection([Analysis(name="A > B", table_id="t", coordinates=coordinates)])
    return paper_parse.coordinate_parse(
        paper, "Results\n", {"t": grid}, {"t": collection},
        _inputs(readings={"t": "coordinates"}),
    )


def _html_grid(tmp_path, rows, heads=(("Region", "x", "y", "z"),), context=()):
    from ingestion_workflow.services.paper_parse import _grid

    head = "".join("<tr>" + "".join(f"<th>{c}</th>" for c in row) + "</tr>" for row in heads)
    body = "".join("<tr>" + "".join(f"<td>{c}</td>" for c in row) + "</tr>" for row in rows)
    path = tmp_path / "t.html"
    path.write_text(f"<table>{head}{body}</table>")
    return _grid(path, context)


@pytest.mark.parametrize(
    "table, points",
    [
        # PMC8522616 Table 1 prints each axis with its unit and direction: `52 mm (R)`.
        ("PMC8522616-t1", [(52, 8, 22), (8, -52, 10), (46, -46, -14), (28, 46, -4)]),
        # PMC8421273 Table 2 prints mean ROI centres with their SD: `43 ± 1.1`.
        ("PMC8421273-tab2", [(43, -55, -18), (-40, -57, -17)]),
    ],
)
def test_a_point_printed_in_decorated_cells_is_placed_in_its_row(table, points):
    """Sync once omitted these analyses ("no row of the table prints its points"): the grid
    read only bare numbers, so a cell that adds a unit, a direction or a dispersion held none."""
    from pathlib import Path

    from ingestion_workflow.services.paper_parse import _grid

    data = Path(__file__).parents[1] / "data" / "decorated_coordinate_cells"
    parse, omitted = _decorated_parse(_grid(data / f"{table}.xml"), points)
    assert omitted == []
    (kept,) = parse.analyses
    assert len({cell.row for cell in kept.cells}) == len(points)


@pytest.mark.parametrize(
    "cells, point",
    [
        # Shapes from the corpus' omitted analyses (their tables carry no licence to copy).
        (["SFG", "-36 (-36)", "-21 (-18)", "60 (51)"], (-36, -21, 60)),  # a second analysis's
        (["IFG", "-54,", "6,", "29"], (-54, 6, 29)),               # a triple split by commas
        (["V1", "-10 ± 3", "-77 ± 2", "0 ± 4"], (-10, -77, 0)),    # mean ± SD
        (["OFA", "36 (2)", "-70 (3)", "-15 (2)"], (36, -70, -15)),  # mean (SEM)
        # A comma-separated triple inside a cell's text, or one of several in it.
        (["Seed", "Cluster 1: 56, -46, 18 (x,y,z)", "188"], (56, -46, 18)),
        (["PCC", "2, -56,32 8, -56, 24", "0.014"], (8, -56, 24)),
        (["FEF", "-23 , 24 , 44 , 22 , 26 , 45"], (22, 26, 45)),
        (["STG", "-46 ± 5, -13 ± 4, 9 ± 7"], (-46, -13, 9)),
    ],
)
def test_a_point_printed_in_decorated_cells_of_one_row_is_placed(tmp_path, cells, point):
    parse, omitted = _decorated_parse(_html_grid(tmp_path, [cells]), [point])
    assert omitted == []
    assert [c.row for c in parse.analyses[0].cells] == [0]


@pytest.mark.parametrize(
    "cells, point",
    [
        # A direction letter is the sign: `L47` is x = -47, so (47, 11, 19) is not printed.
        (["MFG", "L47", "A11", "S19"], (47, 11, 19)),
        # A number with letters is not read: `5 mA` is a current, `BA6` an area.
        (["M1", "5 mA", "BA6", "1"], (5, 6, 1)),
        # Three numbers of a longer comma list are not a point.
        (["Ages", "2, 4, 5, 7, 9"], (5, 7, 9)),
        # One hemisphere's x of a pair (`7/-8`) is not a point's x on its own.
        (["Th", "7/-8", "-11", "2"], (-8, -11, 2)),
        # The halves of pairs are not mixed: x's first with y's second.
        (["IFG", "-48/-52", "13/22", "-12/+2"], (-48, 22, -12)),
        # A run of spaced numbers is a point at its start, not anywhere in it.
        (["Ages 2 4 5 7 9"], (5, 7, 9)),
        # Nor a list in order (mp3vmkff2kg6: `2 8 12 14` Hz), nor counts (`8 -6 -23 -1 voxels`).
        (["Bands 2 8 12 14"], (2, 8, 12)),
        (["Change 8 -6 -23 -1 voxels"], (8, -6, -23)),
        # One axis per cell, stacked (hnfg6oapoxlk): a cell's first three values are not a point.
        (["Peaks", "22 44 -20 32", "-92 18 6 0", "0 52 -12 8"], (22, 44, -20)),
    ],
)
def test_a_row_does_not_print_a_point_it_only_resembles(tmp_path, cells, point):
    parse, omitted = _decorated_parse(_html_grid(tmp_path, [cells]), [point])
    assert parse.analyses == []
    assert [o.reason for o in omitted] == ["no row of the table prints its points"]


@pytest.mark.parametrize(
    "rows, points",
    [
        # Shapes of tables sync emptied on 2026-11-24 ("no row of the table prints its
        # points"); the model had read every point right.
        # ±: one ROI for both hemispheres (5asinvfp5t6k).
        ([["FC", "±50", "14", "29"]], [(50, 14, 29), (-50, 14, 29)]),
        # Decimal commas (qqhqzoswlehn, e66lj5az2nee).
        ([["Patient 1", "4,5", "20,7", "-17,0"], ["Patient 2", "-11,2", "-13,1", "-6,4"]],
         [(4.5, 20.7, -17.0), (-11.2, -13.1, -6.4)]),
        # Slash pairs, two hemispheres per cell (x47oe3xjjh6g), or a shared z (jwwgaouqasu2).
        ([["Insula", "-48/-52", "13/22", "-12/+2"]], [(-48, 13, -12), (-52, 22, 2)]),
        ([["mPFC", "2/-2", "38/40", "38"]], [(2, 38, 38), (-2, 40, 38)]),
        # A table set as one cell, numbers apart by spaces (326vr3cu65hl).
        ([["Left insula -31 21 -4 10.52 Right insula 33 22 -6 9.1"]], [(-31, 21, -4)]),
        # One axis per cell, stacked (hnfg6oapoxlk): the points run down the cells.
        ([["Peaks", "22 44 -20 32", "-92 18 6 0", "0 52 -12 8"]], [(22, -92, 0), (32, 0, 8)]),
        # `+-` for ± (kqi65lcpsovl), and a bracket split across the cells (kotes4mz6xnl).
        ([["IPS", "+-31", "63", "-27"]], [(31, 63, -27)]),
        ([["MFG", "(-34", "51", "5)"]], [(-34, 51, 5)]),
    ],
)
def test_a_point_printed_in_loose_cells_is_placed(tmp_path, rows, points):
    parse, omitted = _decorated_parse(_html_grid(tmp_path, rows), points)
    assert omitted == []
    assert len(parse.analyses[0].points) == len(points)


#: A sensitivity sweep, one cell per column (um7jeogmbcqd Table 5, a segmentation paper):
#: the parameter's values and two scores stack like x, y and z.
SWEEP = [["2 4 6 8 10", "87.12 87.18 87.28 87.20 87.15", "79.23 79.16 79.26 79.25 79.12"]]


def test_cells_stacked_in_a_table_that_names_no_coordinates_print_no_point(tmp_path):
    grid = _html_grid(tmp_path, SWEEP, heads=[("τ", "WT", "TC")],
                      context=("Sensitivity analysis of the temperature coefficient τ.", None))
    parse, omitted = _decorated_parse(grid, [(2, 87.12, 79.23), (4, 87.18, 79.16)])
    assert parse.analyses == []
    assert [o.reason for o in omitted] == ["no row of the table prints its points"]


@pytest.mark.parametrize(
    "heads, context",
    [
        # Named in an upper header row only (4bagc437wuwr, tqnilkdobnwh).
        ([("Region", "Peak MNI coordinates", "", ""), ("", "a", "b", "c")], ()),
        # Named in the caption only.
        ([("Region", "a", "b", "c")], ("Cluster maxima in Talairach space", None)),
        # One axis per heading, with its space (6mtqer4bgfb2).
        ([("Cluster", "Tal X", "Tal Y", "Tal Z")], ()),
    ],
)
def test_cells_stacked_in_a_table_that_names_coordinates_print_their_points(
    tmp_path, heads, context
):
    rows = [["Peaks", "22 44 -20 32", "-92 18 6 0", "0 52 -12 8"]]
    grid = _html_grid(tmp_path, rows, heads=heads, context=context)
    parse, omitted = _decorated_parse(grid, [(22, -92, 0), (32, 0, 8)])
    assert omitted == []
    assert len(parse.analyses[0].points) == 2


def test_decimal_commas_are_read_only_in_a_table_that_prints_no_decimal_point(tmp_path):
    rows = [["A", "4,5", "20,7", "-17,0"], ["B", "1.5", "22.5", "3.5"]]
    parse, omitted = _decorated_parse(_html_grid(tmp_path, rows), [(4.5, 20.7, -17.0)])
    assert parse.analyses == []
    assert [o.reason for o in omitted] == ["no row of the table prints its points"]


def test_a_table_printing_x_y_and_z_down_labelled_rows_places_each_column_s_point(tmp_path):
    """Sites one per column, x, y and z in rows (kooolohylxrg, hsxignjugdv4)."""
    rows = [["x", "47 ± 3", "42 ± 6"], ["y", "-62 ± 4", "10 ± 2"], ["z", "40 ± 5", "50 ± 6"]]
    parse, omitted = _decorated_parse(_html_grid(tmp_path, rows), [(47, -62, 40), (42, 10, 50)])
    assert omitted == []
    assert {c.row for c in parse.analyses[0].cells} == {0}


def test_labelled_rows_with_a_block_per_hemisphere_place_each_block_s_point(tmp_path):
    """Two label columns per row, a block each (hsxignjugdv4 Table 2)."""
    rows = [["ASD", "X", "-50.66", "5.89", "X", "53.53", "3.84"],
            ["", "Y", "-21.29", "7.77", "Y", "-11.06", "4.46"],
            ["", "Z", "6.27", "4.22", "Z", "3.37", "3.02"]]
    points = [(-50.66, -21.29, 6.27), (53.53, -11.06, 3.37)]
    parse, omitted = _decorated_parse(_html_grid(tmp_path, rows), points)
    assert omitted == []
    assert len(parse.analyses[0].points) == 2


def test_rows_not_labelled_as_axes_print_no_point_down_a_column(tmp_path):
    rows = [["Age", "47"], ["Score", "-62"], ["IQ", "40"]]
    parse, omitted = _decorated_parse(_html_grid(tmp_path, rows), [(47, -62, 40)])
    assert parse.analyses == []


def test_a_point_the_cell_readers_place_keeps_its_cell_when_a_decorated_copy_is_printed_too(
    tmp_path,
):
    """A row printing one peak twice (ngprwem7jhqy, Table 1): the triple cell the cell readers
    find stays the point's cell, not the decorated copy the new readers would find first."""
    from types import SimpleNamespace

    from ingestion_workflow.services.paper_parse import _candidates

    row = ["Left pars triangularis", "-52", "34", "4 (6.0)", "-52 34 4 (5.4)"]
    grid = _html_grid(tmp_path, [row])
    assert _candidates(SimpleNamespace(x=-52, y=34, z=4), grid) == [(0, 4)]


def test_two_names_on_the_same_cells_are_both_kept_and_only_a_true_duplicate_is_omitted(tmp_path):
    collection = _collection(
        [
            Analysis(name="A > B", coordinates=[Coordinate(x=22, y=-4, z=-20)]),
            Analysis(name="a > b", coordinates=[Coordinate(x=22, y=-4, z=-20)]),
            Analysis(name="C > D", coordinates=[Coordinate(x=22, y=-4, z=-20)]),
            Analysis(name="Unprinted", coordinates=[Coordinate(x=1, y=1, z=1)]),
        ]
    )
    parse, omitted = _parse(
        tmp_path, SHARED, {"tbl1": collection}, readings={"tbl1": "coordinates"}
    )
    kept, other = parse.analyses
    assert [a.name for a in parse.analyses] == ["A > B", "C > D"]
    # One point, two names: the name keeps them two analyses.
    assert kept.key != other.key
    assert [str(o) for o in omitted] == [
        "tbl1: 'Unprinted': no row of the table prints its points",
        f"tbl1: 'a > b': it repeats a kept analysis (the same key): {kept.key}, 'A > B' "
        "read from table tbl1",
    ]
    (reading,) = parse.tables
    assert reading.reading == "coordinates"
    assert "omitted 'a > b'" in reading.reason and "omitted 'Unprinted'" in reading.reason


def test_a_placeholder_analysis_with_no_points_is_recorded_as_omitted(tmp_path):
    collection = _collection(
        [
            Analysis(name="UNKNOWN", coordinates=[]),
            Analysis(name="A > B", coordinates=[Coordinate(x=22, y=-4, z=-20)]),
        ]
    )
    parse, omitted = _parse(tmp_path, SHARED, {"tbl1": collection})
    assert [a.name for a in parse.analyses] == ["A > B"]
    assert [str(o) for o in omitted] == ["tbl1: 'UNKNOWN': a placeholder analysis with no points"]


def test_the_split_is_read_from_the_declaration_never_the_name(tmp_path):
    point = [Coordinate(x=22, y=-4, z=-20, statistic_value=-3.0, statistic_type="T")]
    inverse = {"split": {"half": "inverse", "original_index": 0}}
    collection = _collection(
        [
            Analysis(name="Fear > Neutral", coordinates=[Coordinate(x=36, y=20, z=4)],
                     metadata={"split": {"half": "original", "index": 0}}),
            Analysis(name="Other", coordinates=[Coordinate(x=-10, y=-39, z=44)]),
            # Declared, so paired by its original's index though not adjacent.
            Analysis(name="Fear > Neutral", coordinates=point, metadata=inverse),
            # Named like a half but declared as none: not a split, name kept.
            Analysis(name="Other (inverse)", coordinates=[Coordinate(x=36, y=20, z=4)]),
        ]
    )
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": collection})
    fear, other, half, lookalike = parse.analyses
    assert half.name == "Fear > Neutral"
    assert (fear.split.half, half.split.half) == ("original", "inverse")
    assert fear.split.original_analysis is None and half.split.original_analysis == fear.key
    assert other.split is None and lookalike.split is None
    assert lookalike.name == "Other (inverse)"


def test_a_half_whose_original_is_not_in_the_table_is_declared_on_its_own(tmp_path):
    point = [Coordinate(x=22, y=-4, z=-20, statistic_value=-3.0, statistic_type="T")]
    collection = _collection(
        [Analysis(name="Fear > Neutral", coordinates=point,
                  metadata={"split": {"half": "inverse", "original_index": 7}})]
    )
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": collection})
    (half,) = parse.analyses
    assert half.split.half == "inverse" and half.split.original_analysis is None
    assert half.name == "Fear > Neutral"


def test_an_inverse_half_with_no_original_is_declared_on_its_own(tmp_path):
    point = [Coordinate(x=22, y=-4, z=-20, statistic_value=-3.0, statistic_type="T")]
    collection = _collection(
        [Analysis(name="AD vs. NC", coordinates=point,
                  metadata={"split": {"half": "inverse", "original_index": None}})]
    )
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": collection})
    (half,) = parse.analyses
    assert half.split.half == "inverse" and half.split.original_analysis is None
    assert half.name == "AD vs. NC"


def test_an_original_whose_inverse_is_not_in_the_parse_is_still_declared(tmp_path):
    collection = _collection(
        [Analysis(name="Fear > Neutral", coordinates=[Coordinate(x=36, y=20, z=4)],
                  metadata={"split": {"half": "original", "index": 0}})]
    )
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": collection})
    (original,) = parse.analyses
    assert original.split.half == "original" and original.split.original_analysis is None
    assert original.name == "Fear > Neutral"


def test_a_nan_statistic_gives_a_point_no_value():
    assert point_values(float("nan"), "T") == []


def test_spm_s_inf_statistic_gives_a_point_no_value(tmp_path):
    """SPM prints Z = Inf past its precision; the reader takes it as infinity, which JSON
    writes as null and the parse then refuses (6CcBmf9G5kpF, Z = Inf at -44 22 24)."""
    assert point_values(float("-inf"), "T") == [{"kind": "t", "value": float("-inf")}]
    point = Coordinate(x=22, y=-4, z=-20, statistic_value=float("inf"), statistic_type="Z")
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": _collection(
        [Analysis(name="Fear > Neutral", coordinates=[point])])})
    (analysis,) = parse.analyses
    assert not analysis.points[0].values
    type(parse).model_validate_json(parse.model_dump_json())


def test_a_minus_inf_point_is_split_into_the_inverse_half_with_no_value(tmp_path):
    """-Inf is still negative: the split places it by its sign, and only the parse drops it."""
    from ingestion_workflow.services.create_analyses import split_by_sign

    points = [Coordinate(x=36, y=20, z=4, statistic_value=4.1, statistic_type="Z"),
              Coordinate(x=-44, y=22, z=24, statistic_value=float("-inf"), statistic_type="Z"),
              Coordinate(x=22, y=-4, z=-20, statistic_value=-3.2, statistic_type="Z")]
    assert [c.sign for c in points] == ["positive", "negative", "negative"]
    (name, original, _), (inverse_name, inverse, _) = split_by_sign("A > B", points)
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": _collection([
        Analysis(name=name, coordinates=original,
                 metadata={"split": {"half": "original", "index": 0}}),
        Analysis(name=inverse_name, coordinates=inverse,
                 metadata={"split": {"half": "inverse", "original_index": 0}})])})
    a, b = parse.analyses
    assert [p.coordinates for p in a.points] == [[36, 20, 4]]
    assert [p.coordinates for p in b.points] == [[-44, 22, 24], [22, -4, -20]]
    assert b.points[0].values is None and b.points[1].values[0].value == 3.2
    type(parse).model_validate_json(parse.model_dump_json())


def test_halves_pair_by_the_stages_index_after_an_analysis_is_dropped(tmp_path):
    point = [Coordinate(x=22, y=-4, z=-20, statistic_value=-3.0, statistic_type="T")]
    stage = _collection(
        [
            Analysis(name="Left", coordinates=[Coordinate(x=-10, y=-39, z=44)]),
            Analysis(name="Fear > Neutral", coordinates=[Coordinate(x=36, y=20, z=4)],
                     metadata={"split": {"half": "original", "index": 1}}),
            Analysis(name="Fear > Neutral", coordinates=point,
                     metadata={"split": {"half": "inverse", "original_index": 1}}),
        ]
    )
    stage.analyses.pop(0)
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": stage})
    original, inverse = parse.analyses
    assert inverse.split.original_analysis == original.key
    assert (original.split.half, inverse.split.half) == ("original", "inverse")


def test_two_originals_of_one_name_each_pair_with_their_own_inverse(tmp_path):
    table = """<table>
<tr><th>Region</th><th>x</th><th>y</th><th>z</th></tr>
<tr><td>A</td><td>1</td><td>2</td><td>3</td></tr>
<tr><td>B</td><td>4</td><td>5</td><td>6</td></tr>
<tr><td>C</td><td>7</td><td>8</td><td>9</td></tr>
<tr><td>D</td><td>10</td><td>11</td><td>12</td></tr>
</table>"""

    def half(coordinate, split, name="P > C"):
        return Analysis(
            name=name, coordinates=[Coordinate(**coordinate)], metadata={"split": split}
        )

    def inverse(i, **c):
        return half(c, {"half": "inverse", "original_index": i})

    collection = _collection(
        [
            half(dict(x=1, y=2, z=3), {"half": "original", "index": 0}),
            half(dict(x=4, y=5, z=6), {"half": "original", "index": 1}),
            inverse(0, x=7, y=8, z=9, statistic_value=-3.0, statistic_type="T"),
            inverse(1, x=10, y=11, z=12, statistic_value=-3.0, statistic_type="T"),
        ]
    )
    parse, omitted = _parse(tmp_path, table, {"tbl1": collection})
    o1, o2, i1, i2 = parse.analyses
    assert omitted == []
    assert i1.split.original_analysis == o1.key
    assert i2.split.original_analysis == o2.key


def _prose_parse(passage, names_and_points):
    """Entries are (name, points, passages[, set_role]); a point is (x, y, z) or a Coordinate."""
    text = f"Results\n\n{passage}\n"
    collection = _collection(
        [
            Analysis(
                name=name,
                table_id="prose",
                metadata={"source": "prose", "passages": passages,
                          **({"set_role": extra[0]} if extra else {})},
                coordinates=[p if isinstance(p, Coordinate) else Coordinate(x=p[0], y=p[1], z=p[2])
                             for p in points],
            )
            for name, points, passages, *extra in names_and_points
        ]
    )
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[],
    )
    return paper_parse.coordinate_parse(
        paper,
        text,
        {},
        {"prose": collection},
        _inputs(prose=_prose(text, passage)),
    )


def test_a_parse_names_its_extractor_and_the_same_analyses_keep_one_parse_id():
    """James 2026-12-13: the parse names its extractor; parse_id is content-based, so two
    extractors that read the same analyses give the same parse."""
    passage = "The left amygdala responded to fear (x = -22, y = -4, z = -18)."
    text = f"Results\n\n{passage}\n"
    paper = SimpleNamespace(header=SimpleNamespace(identifiers=IDENTIFIERS),
                            text_sha256="0" * 64, tables=[])

    def parse(model):
        collection = _collection([Analysis(
            name="fear", table_id="prose", metadata={"source": "prose", "passages": [0]},
            coordinates=[Coordinate(x=-22, y=-4, z=-18)])])
        return paper_parse.coordinate_parse(
            paper, text, {}, {"prose": collection},
            _inputs(prose=_prose(text, passage), model=model))[0]

    v23, v24, again = parse("nu-v23"), parse("nu-v24"), parse("nu-v24")
    assert [a.name for a in v23.analyses] == [a.name for a in v24.analyses] == ["fear"]
    assert [a.key for a in v23.analyses] == [a.key for a in v24.analyses]
    assert v23.parse_id == v24.parse_id == again.parse_id
    assert (v23.header.producer.model, v24.header.producer.model) == ("nu-v23", "nu-v24")


def test_one_sentence_naming_four_analyses_on_two_point_sets_keeps_all_four():
    passage = (
        "Relative to silence, PO and PC both activated the right insula (12, -2, 8), "
        "and NO and NC both activated the left putamen (14, -6, -4)."
    )
    parse, omitted = _prose_parse(
        passage,
        [
            ("PO > Sil", [(12, -2, 8)], [0]),
            ("PC > Sil", [(12, -2, 8)], [0]),
            ("NO > Sil", [(14, -6, -4)], [0]),
            ("NC > Sil", [(14, -6, -4)], [0]),
        ],
    )
    assert [a.name for a in parse.analyses] == ["PO > Sil", "PC > Sil", "NO > Sil", "NC > Sil"]
    assert len({a.key for a in parse.analyses}) == 4
    assert omitted == [] and parse.omitted_analyses is None


def test_a_prose_duplicate_is_omitted_and_recorded_with_its_reason():
    passage = "The poor reader group had a peak in the left fusiform (-42, -55, -18)."
    parse, omitted = _prose_parse(
        passage,
        [
            ("poor reader", [(-42, -55, -18)], [0]),
            ("Poor  Reader", [(-42, -55, -18)], [0]),
            ("ASD group", [(-42, -55, -18)], [0]),
        ],
    )
    first, second = parse.analyses
    assert (first.name, second.name) == ("poor reader", "ASD group")
    assert [o.name for o in parse.omitted_analyses] == ["Poor  Reader"]
    reason = parse.omitted_analyses[0].reason
    assert reason == (
        f"it repeats a kept analysis (the same key): {first.key}, 'poor reader' read from the text"
    )
    assert parse.omitted_analyses[0].text_spans == first.text_spans
    assert [str(o) for o in omitted] == [f"text: 'Poor  Reader': {reason}"]


def test_the_restated_points_of_a_kept_text_analysis_are_among_the_parse_s_omissions():
    passage = "Craving correlated with the amygdala (-22, -4, -18) and the insula (36, 20, 2)."
    text = f"Results\n\n{passage}\n"
    collection = _collection([Analysis(
        name="negative correlation with craving", table_id="prose",
        metadata={"source": "prose", "passages": [0]}, coordinates=[Coordinate(x=36, y=20, z=2)])])
    restated = [{"passages": [0], "analysis": "negative correlation with craving", "restatement": False,
                 "points": [{"x": -22.0, "y": -4.0, "z": -18.0, "restates": [
                     {"table": "t1", "analysis": "patients > controls"},
                     {"table": "t2", "analysis": "craving"}]}]}]
    paper = SimpleNamespace(header=SimpleNamespace(identifiers=IDENTIFIERS),
                            text_sha256="0" * 64, tables=[])
    parse, _ = paper_parse.coordinate_parse(
        paper, text, {}, {"prose": collection},
        _inputs(prose=_prose(text, passage), restatements=restated))
    assert [a.name for a in parse.analyses] == ["negative correlation with craving"]
    (omission,) = parse.omitted_analyses
    assert omission.name == "negative correlation with craving"
    assert omission.reason == (
        "its other points are kept; these restate a table's result: "
        "table t1's 'patients > controls' at (-22, -4, -18); table t2's 'craving' at (-22, -4, -18)")
    (span,) = omission.text_spans
    assert text[span.start_char:span.end_char] == "-22, -4, -18"


def test_a_prose_analysis_whose_passage_is_missing_is_recorded_as_omitted():
    parse, _ = _prose_parse(
        "A sentence with a peak (1, 2, 3).",
        [("kept", [(1, 2, 3)], [0]), ("lost", [(40, 41, 42)], [7])],
    )
    assert [a.name for a in parse.analyses] == ["kept"]
    assert [o.name for o in parse.omitted_analyses] == ["lost"] and parse.omitted_analyses[
        0
    ].text_spans is None


def test_an_inlined_table_has_text_spans_for_it_and_its_rows():
    from ingestion_workflow.services.paper_parse import _inlined, _Table, _Text

    grid = _Table(
        ["Region", "x", "y", "z"],
        [
            [("Amygdala", 0), ("22", 1), ("-4", 2), ("-20", 3)],
            [("Insula", 0), ("36", 1), ("20", 2), ("4", 3)],
        ],
    )
    text = (
        "The amygdala (22, -4, -20) was active.\n"
        "Region\tx\ty\tz\nAmygdala\t22\t\u22124\t\u221220\nInsula\t36\t20\t4\n"
    )
    spans = _inlined(grid, _Text(text))
    # Its first copy is mid-sentence; the row is the one starting a line.
    assert text[slice(*spans[0])] == "Amygdala\t22\t\u22124\t\u221220"
    assert text[slice(*spans[1])] == "Insula\t36\t20\t4"
    assert spans["table"] == (spans[0][0], spans[1][1])


def test_tables_sharing_a_header_row_each_find_it_in_their_own_block():
    from ingestion_workflow.services.paper_parse import _inlined_tables, _Table, _Text

    def grid(*rows):
        return _Table([], [[(c, i) for i, c in enumerate(r)] for r in rows])

    header = ("", "Simple condition", "Difficult condition")
    grids = {
        # Its last row is not printed with it, but the next table prints one like it.
        "tbl2": grid(
            header, ("G. front. med. r", "38", "4", "33"), ("ant. Cing.", "6", "22", "32")
        ),
        "tbl3": grid(header, ("G. front. med. r", "39", "1", "37")),
    }
    tables = [
        SimpleNamespace(table_id="tbl2", table_number=2, caption="Results of discrimination task"),
        SimpleNamespace(table_id="tbl3", table_number=3, caption="Results of labeling task"),
    ]
    text = (
        "Signal changes are given in Tables 2 and 3\n"
        "Table 2\nResults of discrimination task\n"
        "\tSimple condition\tDifficult condition\nG. front. med. r\t38\t4\t33\n\n"
        "Table 3\nResults of labeling task\n"
        "\tSimple condition\tDifficult condition\nG. front. med. r\t39\t1\t37\n"
        "ant. Cing.\t6\t22\t32\n"
    )
    two, three = _inlined_tables(tables, grids, _Text(text))
    block = text.index("Table 3")
    assert two["table"][1] < block and 2 not in two
    # tbl3's header row is the second copy of the line, not tbl2's.
    assert three[0][0] > block and three["table"] == (three[0][0], three[1][1])
    assert text[slice(*three[1])] == "G. front. med. r\t39\t1\t37"


ROWS = """<table>
<tr><th>Region</th><th>x</th><th>y</th><th>z</th></tr>
<tr><td>Cuneus</td><td>2</td><td>-80</td><td>10</td></tr>
<tr><td>Insula</td><td>36</td><td>20</td><td>4</td></tr>
<tr><td>Caudate</td><td>12</td><td>14</td><td>8</td></tr>
<tr><td>Faces &gt; Houses</td><td></td><td></td><td></td></tr>
<tr><td>Precuneus</td><td>-10</td><td>-39</td><td>44</td></tr>
<tr><td>Insula</td><td>36</td><td>20</td><td>4</td></tr>
<tr><td>Putamen</td><td>-24</td><td>6</td><td>2</td></tr>
</table>"""


def test_a_repeated_point_goes_to_the_row_nearest_its_analysis_own(tmp_path):
    collection = _collection(
        [
            Analysis(
                name="Words > Rest",
                coordinates=[
                    Coordinate(x=-10, y=-39, z=44),
                    Coordinate(x=36, y=20, z=4),
                    Coordinate(x=-24, y=6, z=2),
                ],
            ),
        ]
    )
    parse, _ = _parse(tmp_path, ROWS, {"tbl1": collection})
    # No row names it; row 5 sits between its own rows 4 and 6, row 1 does not.
    assert [(c.row, c.column_group) for c in parse.analyses[0].cells] == [(4, 0), (5, 0), (6, 0)]


def test_a_repeated_point_avoids_a_row_another_analysis_took(tmp_path):
    collection = _collection(
        [
            # Placed first, by the row naming it: row 5.
            Analysis(name="Faces > Houses", coordinates=[Coordinate(x=36, y=20, z=4)]),
            Analysis(
                name="Words > Rest",
                coordinates=[
                    Coordinate(x=-10, y=-39, z=44),
                    Coordinate(x=36, y=20, z=4),
                    Coordinate(x=-24, y=6, z=2),
                ],
            ),
        ]
    )
    parse, omitted = _parse(tmp_path, ROWS, {"tbl1": collection})
    # Row 5 is nearer its own rows, but the first analysis holds it.
    assert [[c.row for c in a.cells] for a in parse.analyses] == [[5], [1, 4, 6]]
    assert omitted == []


def test_a_repeated_point_stays_in_its_analysis_column_block(tmp_path):
    markup = """<table>
    <tr><th>Region</th><th>x</th><th>y</th><th>z</th><th>x</th><th>y</th><th>z</th></tr>
    <tr><td>Cuneus</td><td>2</td><td>-80</td><td>10</td><td>1</td><td>-70</td><td>3</td></tr>
    <tr><td>Insula</td><td>14</td><td>-8</td><td>6</td><td>36</td><td>20</td><td>4</td></tr>
    <tr><td>Caudate</td><td>12</td><td>14</td><td>8</td><td>9</td><td>11</td><td>7</td></tr>
    <tr><td>Putamen</td><td>-24</td><td>6</td><td>2</td><td>-22</td><td>5</td><td>1</td></tr>
    <tr><td>Insula</td><td>36</td><td>20</td><td>4</td><td>30</td><td>18</td><td>-2</td></tr>
    </table>"""
    collection = _collection(
        [
            Analysis(
                name="Words > Rest",
                coordinates=[
                    Coordinate(x=2, y=-80, z=10),
                    Coordinate(x=14, y=-8, z=6),
                    Coordinate(x=36, y=20, z=4),
                ],
            ),
        ]
    )
    parse, _ = _parse(tmp_path, markup, {"tbl1": collection})
    # Row 1 is nearer, but in the other contrast's columns.
    assert [(c.row, c.column_group) for c in parse.analyses[0].cells] == [(0, 0), (1, 0), (4, 0)]


def test_write_refuses_two_files_that_disagree(tmp_path, monkeypatch):
    real = paper_parse.coordinate_parse

    def other_text(*args, **kwargs):
        parse, omitted = real(*args, **kwargs)
        return parse.model_copy(update={"text_sha256": "f" * 64}), omitted

    monkeypatch.setattr(paper_parse, "coordinate_parse", other_text)
    with pytest.raises(ValueError, match="different text"):
        _written(tmp_path)
    assert not list(tmp_path.rglob("coordinate_parse.json"))


def test_a_table_both_rejected_and_excluded_reads_as_excluded():
    paper = SimpleNamespace(
        tables=[SimpleNamespace(table_id="t", triage=pp.TableTriage(passes=False, route="gate"))]
    )
    inputs = _inputs(excluded={"t": {"reason": "not_coordinates"}})
    (reading,) = paper_parse._readings(paper, {}, inputs)
    assert (reading.reading, reading.reason) == ("excluded_by_hand", "not_coordinates")


def test_a_full_passage_list_is_truncated():
    from ingestion_workflow.pipeline.stages.passages import MAX_PASSAGES

    passages = {"passages": [{"text": "p"}] * MAX_PASSAGES}
    full = _inputs(prose=passages, passages_kept=MAX_PASSAGES)
    assert paper_parse._text_sweep(full).truncated is True
    short = _inputs(prose=passages, passages_kept=MAX_PASSAGES - 1)
    assert paper_parse._text_sweep(short).truncated is False


def test_a_recorded_cut_says_whether_the_passages_were_truncated():
    from ingestion_workflow.pipeline.stages.passages import MAX_PASSAGES

    passages = {"passages": [{"text": "p"}] * MAX_PASSAGES}
    whole = _inputs(prose=passages, passages_kept=MAX_PASSAGES, passages_omitted=0)
    assert paper_parse._text_sweep(whole).truncated is False
    cut = paper_parse._text_sweep(
        _inputs(prose=passages, passages_kept=MAX_PASSAGES, passages_omitted=3))
    assert (cut.truncated, cut.passages_found) == (True, MAX_PASSAGES + 3)


def test_a_point_names_its_space_only_when_it_differs_from_its_analysis():
    collection = _collection([])
    same = paper_parse._point(
        Coordinate(x=1, y=2, z=3, space=CoordinateSpace.MNI), collection, None
    )
    other = paper_parse._point(
        Coordinate(x=1, y=2, z=3, space=CoordinateSpace.TALAIRACH), collection, None
    )
    assert (same.space, other.space) == (None, "TAL")


def test_a_stated_other_space_is_written_as_other_and_validates():
    collection = AnalysisCollection(
        slug="t",
        coordinate_space=CoordinateSpace.OTHER,
        analyses=[
            Analysis(
                name="a",
                metadata={"source": "prose", "passages": [0], "set_role": _decided(origin="text"),
                          "held": False},
                coordinates=[Coordinate(x=40, y=-52, z=-18)],
            )
        ],
    )
    text = "Peak at 40, -52, -18."
    inputs = _inputs(prose=_prose(text, text))
    built = paper_parse._prose_analysis(
        collection.analyses[0], collection, paper_parse._Text(text), inputs, _roles(text)
    )
    assert built.coordinate_space == "OTHER"
    pp.ParsedAnalysis.model_validate(built.model_dump())
    point = paper_parse._point(
        Coordinate(x=1, y=2, z=3, space=CoordinateSpace.OTHER), _collection([]), None
    )
    assert point.space == "OTHER"


def test_a_set_the_roles_stage_puts_in_other_space_is_keyed_in_other_space():
    # 6qi3mkqyf34h (PMID 15219579): pig-brain peaks in a figure legend, in a prose collection
    # headed MNI; the roles stage decided space "other". Sync refused the parse because the
    # key was minted from MNI while `coordinate_space` said OTHER.
    passage = (
        "For pig, the pB of [11C]NNC 112 for dopamine D1 sites (B) and the pB of "
        "[11C]raclopride dopamine D2/3 sites (D) are shown co-registered to the corresponding "
        "MR slices (grey scale), as defined according the MR standard stereotaxic coordinate "
        "system (Watanabe et al., 2001): [x = 12, y = \u22125, z = 18] (A) and "
        "[x = 5, y = \u22128, z = 20] (C)"
    )
    text = f"Results\n\n{passage}\n"
    set_role = {
        "anchor_kind": None, "coordinate_source": "this_study", "from_prior_study": False,
        "prior_study_evidence": [], "role": "result", "role_confidence": 0.98,
        "role_origin": "text", "role_source": "role-decision@v1+eb7ad21cbdab", "space": "other",
    }
    collection = AnalysisCollection(
        slug="15219579-10-1016-j-neuroimage-2004-03-004",
        coordinate_space=CoordinateSpace.MNI,
        analyses=[
            Analysis(
                name=name,
                table_id="prose",
                metadata={"source": "prose", "passages": [0], "ordinal": i, "held": True,
                          "set_role": set_role},
                coordinates=[Coordinate(x=x, y=y, z=z, space=CoordinateSpace.MNI)],
            )
            for i, (name, (x, y, z)) in enumerate(
                [("dopamine D1 sites (pig)", (12, -5, 18)),
                 ("dopamine D2/3 sites (pig)", (5, -8, 20))]
            )
        ],
    )
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS), text_sha256="0" * 64, tables=[]
    )
    parse, _ = paper_parse.coordinate_parse(
        paper, text, {}, {"prose": collection}, _inputs(prose=_prose(text, passage))
    )
    assert [a.coordinate_space for a in parse.analyses] == ["OTHER", "OTHER"]
    assert [a.key for a in parse.analyses] == [keys.key_for(a) for a in parse.analyses]
    assert layouts._check_keys(parse, "the parse") == []


def test_the_meta_analysis_basis_names_what_said_so():
    basis = paper_parse._meta_basis
    assert basis("A meta-analysis of fear", ["Journal Article"]) == "title"
    assert basis("A meta-analysis of fear", ["Meta-Analysis"]) == "title"
    # a narrative review: the type says Review, and the abstract confirms it
    assert basis("The amygdala theory of autism", ["Review"],
                 "In this paper we review the evidence for a social function of the amygdala."
                 ) == "publication_type"


def test_side_by_side_contrasts_differ_by_column_group(tmp_path):
    from ingestion_workflow.services.paper_parse import _grid, _table_analyses

    markup = """<table>
    <tr><th>Region</th><th>x</th><th>y</th><th>z</th><th>x</th><th>y</th><th>z</th></tr>
    <tr><td>Insula</td><td>36</td><td>20</td><td>4</td><td>-34</td><td>18</td><td>2</td></tr>
    </table>"""
    (tmp_path / "t.html").write_text(markup, encoding="utf-8")
    collection = _collection(
        [
            Analysis(name="A > B", coordinates=[Coordinate(x=36, y=20, z=4)]),
            Analysis(name="C > D", coordinates=[Coordinate(x=-34, y=18, z=2)]),
        ]
    )
    built = _table_analyses(
        "tbl1", collection.analyses, collection, _grid(tmp_path / "t.html"), _roles()
    )
    assert [[(c.row, c.column_group) for c in a.cells] for a in built] == [[(0, 0)], [(0, 1)]]
    assert built[0].key == keys.key_for(built[0]) != built[1].key


def test_a_null_coordinate_space_leaves_the_parse_space_unset():
    # Built directly: the model's space is not nullable until #72 merges.
    collection = AnalysisCollection(
        slug="t", coordinate_space=CoordinateSpace.MNI, analyses=[]
    )
    object.__setattr__(collection, "coordinate_space", None)
    assert paper_parse._space_value(collection.coordinate_space) is None
    # With no table space, a point states only its own.
    bare = paper_parse._point(Coordinate(x=1, y=2, z=3), collection, None)
    named = paper_parse._point(
        Coordinate(x=1, y=2, z=3, space=CoordinateSpace.TALAIRACH), collection, None
    )
    assert (bare.space, named.space) == (None, "TAL")


def test_two_entries_of_one_name_on_one_passage_with_other_points_are_two_analyses():
    """Neither point is printed, so both fall back to the passage; their points differ."""
    passage = "Group differences in the left and right hippocampus survived correction (Table S2)."
    parse, omitted = _prose_parse(
        passage,
        [
            ("patients > controls", [(-24, -20, -14)], [0]),
            ("Patients > controls", [(26, -18, -16), (-24, -20, -14)], [0]),
        ],
    )
    first, second = parse.analyses
    assert first.text_spans == second.text_spans and first.key != second.key
    assert [len(a.points) for a in (first, second)] == [1, 2]
    assert omitted == [] and parse.omitted_analyses is None


def test_one_point_printed_twice_for_two_same_named_analyses_is_kept_once_and_recorded():
    passage = (
        "In Experiment 1, patients > controls peaked at (-24, -20, -14); in Experiment 2, "
        "patients > controls also peaked at (-24, -20, -14)."
    )
    parse, omitted = _prose_parse(
        passage,
        [("patients > controls", [(-24, -20, -14)], [0])] * 2,
    )
    # One name, space and points: one key, so the second copy is the first's repeat.
    (kept,) = parse.analyses
    at = len("Results\n\n")
    assert kept.points[0].text_span.start_char - at == passage.index("-24")
    (repeat,) = parse.omitted_analyses
    assert repeat.reason.startswith(f"it repeats a kept analysis (the same key): {kept.key}")
    assert repeat.text_spans[0].start_char - at == passage.rindex("-24")
    assert [o.kept for o in omitted] == [False]


def test_the_same_point_with_other_statistic_values_is_two_analyses():
    passage = "Group differences in the left hippocampus survived correction (Table S2)."
    parse, omitted = _prose_parse(
        passage,
        [
            ("patients > controls", [Coordinate(x=-24, y=-20, z=-14)], [0]),
            ("patients > controls",
             [Coordinate(x=-24, y=-20, z=-14, statistic_value=4.1, statistic_type="T")], [0]),
        ],
    )
    bare, valued = parse.analyses
    assert bare.key != valued.key
    assert (bare.points[0].values, valued.statistic) == (None, "t")
    assert omitted == []


def _copies_with_roles(first, second):
    """Two prose copies of one key, `first` and then `second` deciding their roles."""
    passage = "Group differences in the left and right hippocampus survived correction (Table S2)."
    return _prose_parse(
        passage,
        [("p > c", [(-24, -20, -14)], [0], first), ("p > c", [(-24, -20, -14)], [0], second)],
    )


RESULT = _decided("result", origin="text", source="model-a@1")
ANCHOR = _decided("anchor", origin="text", anchor_kind="seed", source="model-b@2")
REFERENCE = _decided("reference", origin="text", prior=True, source="model-c@3")


@pytest.mark.parametrize("order", [(RESULT, ANCHOR), (ANCHOR, RESULT)], ids=["first", "second"])
def test_copies_of_one_key_where_either_is_a_result_keep_one_result(order):
    parse, omitted = _copies_with_roles(*order)
    [kept] = parse.analyses
    assert (kept.role, kept.anchor_kind, kept.role_source) == ("result", None, "model-a@1")
    [note] = omitted
    assert not note.kept
    assert note.reason == (
        f"it repeats a kept analysis (the same key): {kept.key}, 'p > c' read from the text; "
        f"the copies' roles differ: {order[0]['role']!r} ({order[0]['role_source']}) and "
        f"{order[1]['role']!r} ({order[1]['role_source']}), kept 'result'"
    )


def test_copies_of_one_key_with_no_result_keep_the_first_copy_s_role():
    parse, omitted = _copies_with_roles(ANCHOR, REFERENCE)
    [kept] = parse.analyses
    assert (kept.role, kept.anchor_kind, kept.from_prior_study, kept.role_source) == (
        "anchor", "seed", False, "model-b@2",
    )
    assert omitted[0].reason.endswith(
        "the copies' roles differ: 'anchor' (model-b@2) and 'reference' (model-c@3), "
        "kept 'anchor'"
    )


def test_copies_of_one_role_with_another_anchor_kind_differ_and_keep_the_first():
    parse, omitted = _copies_with_roles(
        ANCHOR, _decided("anchor", origin="text", anchor_kind="roi", source="model-d@4")
    )
    assert parse.analyses[0].anchor_kind == "seed"
    assert omitted[0].reason.endswith(
        "the copies' roles differ: 'anchor' (model-b@2) and 'anchor' (model-d@4), kept 'anchor'"
    )


def test_copies_of_one_role_are_no_conflict():
    _, omitted = _copies_with_roles(RESULT, _decided("result", origin="text", source="x@9"))
    assert omitted[0].reason.endswith("'p > c' read from the text")


def _two_tables(tmp_path, markup, per_table):
    """coordinate_parse over the tables of `per_table`, each read from `markup`."""
    from ingestion_workflow.services.paper_parse import _grid

    (tmp_path / "t.html").write_text(markup, encoding="utf-8")
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[_bare_table(t) for t in per_table],
    )
    return paper_parse.coordinate_parse(
        paper,
        "Results\n",
        {t: _grid(tmp_path / "t.html") for t in per_table},
        per_table,
        _inputs(readings={t: "coordinates" for t in per_table}),
    )


def test_one_analysis_read_from_a_table_and_its_html_copy_is_kept_once(tmp_path):
    def read():
        return _collection(
            [
                Analysis(
                    name="Fear > Neutral",
                    coordinates=[Coordinate(x=22, y=-4, z=-20, statistic_value=5.8,
                                            statistic_type="T"),
                                 Coordinate(x=36, y=20, z=4)],
                ),
                Analysis(name="Surprise > Neutral", coordinates=[Coordinate(x=-10, y=-39, z=44)]),
            ]
        )

    parse, omitted = _two_tables(tmp_path, SHARED, {"1": read(), "html-table-1": read()})
    assert [(a.table_id, a.name) for a in parse.analyses] == [
        ("1", "Fear > Neutral"), ("1", "Surprise > Neutral"),
    ]
    fear, surprise = parse.analyses
    assert [str(o) for o in omitted] == [
        f"html-table-1: 'Fear > Neutral': it repeats a kept analysis (the same key): "
        f"{fear.key}, 'Fear > Neutral' read from table 1",
        f"html-table-1: 'Surprise > Neutral': it repeats a kept analysis (the same key): "
        f"{surprise.key}, 'Surprise > Neutral' read from table 1",
    ]
    readings = {r.table_id: r for r in parse.tables}
    assert readings["1"].reason is None
    assert readings["html-table-1"].reason.count("it repeats a kept analysis") == 2


def test_differently_named_analyses_with_identical_points_in_two_tables_get_two_keys(tmp_path):
    def read(name):
        return _collection(
            [Analysis(name=name, coordinates=[Coordinate(x=22, y=-4, z=-20),
                                              Coordinate(x=36, y=20, z=4)])]
        )

    parse, omitted = _two_tables(
        tmp_path, SHARED, {"1": read("PM > HC"), "2": read("PM > baseline")}
    )
    hc, baseline = parse.analyses
    assert [p.coordinates for p in hc.points] == [p.coordinates for p in baseline.points]
    assert hc.key != baseline.key
    assert omitted == []


def test_a_point_repeated_for_differently_named_analyses_listed_out_of_print_order():
    passage = (
        "Patients > controls peaked at (-24, -20, -14). Activity there, (-24, -20, -14), "
        "also correlated with age."
    )
    at = len("Results\n\n")
    for names in (("patients > controls", "correlation with age"),
                  ("correlation with age", "patients > controls")):
        parse, _ = _prose_parse(passage, [(n, [(-24, -20, -14)], [0]) for n in names])
        got = {a.name: a.points[0].text_span.start_char - at for a in parse.analyses}
        assert got == {"patients > controls": passage.index("-24"),
                       "correlation with age": passage.index("-24")}


def test_a_kept_analysis_s_note_is_not_among_the_parse_s_omissions():
    passage = "The peak is marked in Figure 2 (40, -52, -18)."
    collection = _collection([
        Analysis(
            name="marked peak",
            table_id="prose",
            metadata={
                "source": "prose",
                "passages": [0],
                "set_role": _decided("reference", origin="text", prior=True,
                                     evidence=[{"text": "A sentence printed nowhere at all here."}]),
            },
            coordinates=[Coordinate(x=40, y=-52, z=-18)],
        )
    ])
    paper = SimpleNamespace(header=SimpleNamespace(identifiers=IDENTIFIERS),
                            text_sha256="0" * 64, tables=[])
    parse, omitted = paper_parse.coordinate_parse(
        paper, f"Results\n\n{passage}\n", {}, {"prose": collection},
        _inputs(prose=_prose(f"Results\n\n{passage}\n", passage)),
    )
    assert [a.name for a in parse.analyses] == ["marked peak"]
    assert [o.kept for o in omitted] == [True] and parse.omitted_analyses is None


def test_a_citing_sentence_printed_with_other_spaces_and_minus_signs_is_placed():
    printed = "As in Lee et al.,  the seed sat at (40, \u221252, \u221218)."
    cited = "As in Lee et al., the seed sat at (40, -52, -18)."
    built, roles = _one_prose(
        {"set_role": _decided("reference", origin="text", prior=True, evidence=[{"text": cited}])},
        printed,
    )
    at = len("Results\n\n")
    assert [(s.start_char, s.end_char) for s in built.prior_study_evidence] == [
        (at, at + printed.rindex("18") + 2)
    ]
    assert roles.omitted == []


def test_only_a_placeholder_name_is_marked_not_printed():
    passage = "The peak is marked in Figure 2 (40, -52, -18)."
    text = paper_parse._Text(f"Results\n\n{passage}\n")
    inputs = _inputs(prose=_prose(text.text, passage))
    printed = []
    for name in ("marked peak", "UNKNOWN"):
        collection = _collection([
            Analysis(name=name, table_id="prose", metadata={"source": "prose", "passages": [0]},
                     coordinates=[Coordinate(x=40, y=-52, z=-18)]),
        ])
        built = paper_parse._prose_analysis(collection.analyses[0], collection, text, inputs, _roles())
        printed.append(built.name_is_printed)
    assert printed == [None, False]


@pytest.mark.parametrize(
    "metadata",
    [
        {"set_role": _decided()},  # no `held`
        {"set_role": {k: v for k, v in _decided().items() if k != "role_origin"}, "held": False},
        {"set_role": _decided("figure"), "held": False},
        {"set_role": {**_decided(), "from_prior_study": "yes"}, "held": False},
    ],
)
def test_the_parse_checks_a_role_as_upload_and_sync_do(metadata):
    analysis = Analysis(name="x", table_id="t1", metadata=metadata, coordinates=[])
    with pytest.raises(paper_parse.MissingRole):
        _roles().of(analysis, "t1")


def test_a_table_in_a_stated_other_space_parses_and_validates(tmp_path):
    collection = AnalysisCollection(
        slug="t",
        coordinate_space=CoordinateSpace.OTHER,
        analyses=[Analysis(name="A > B", table_id="tbl1",
                           metadata={"set_role": _decided(), "held": False},
                           coordinates=[Coordinate(x=22, y=-4, z=-20)])],
    )
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": collection})
    (analysis,) = parse.analyses
    assert analysis.coordinate_space == "OTHER"
    pp.CoordinateParse.model_validate(parse.model_dump())


NO_POINTS = """<table>
<tr><th>Region</th><th>x</th><th>y</th><th>z</th></tr>
<tr><td>Children &gt; Adults</td><td colspan="3">n.s.</td></tr>
</table>"""


def test_same_named_analyses_with_no_points_in_two_tables_are_one_analysis(tmp_path):
    """Two tables each reporting a contrast with no peaks: the second is the first's repeat."""
    def read():
        return _collection([Analysis(name="Children > Adults", coordinates=[])])

    parse, omitted = _two_tables(tmp_path, NO_POINTS, {"tbl0015": read(), "tbl0020": read()})
    [kept] = parse.analyses
    assert (kept.table_id, kept.name, kept.points) == ("tbl0015", "Children > Adults", [])
    assert [str(o) for o in omitted] == [
        f"tbl0020: 'Children > Adults': it repeats a kept analysis (the same key): "
        f"{kept.key}, 'Children > Adults' read from table tbl0015"
    ]
    readings = {r.table_id: r for r in parse.tables}
    assert readings["tbl0015"].reason is None
    assert readings["tbl0020"].reason == f"omitted 'Children > Adults': {omitted[0].reason}"


def _table_and_text(tmp_path, order):
    """`Fear > Neutral` read from table 1 and from the sentence restating it, in `order`."""
    from ingestion_workflow.services.paper_parse import _grid

    passage = "Fear > Neutral activated the amygdala (22, -4, -20) and the insula (36, 20, 4)."
    text = f"Results\n\n{passage}\n"
    (tmp_path / "t.html").write_text(SHARED, encoding="utf-8")

    def points():
        return [Coordinate(x=22, y=-4, z=-20), Coordinate(x=36, y=20, z=4)]

    read = {
        "1": _collection([Analysis(name="Fear > Neutral", coordinates=points())]),
        "prose": _collection([Analysis(
            name="Fear > Neutral", table_id="prose",
            metadata={"source": "prose", "passages": [0]}, coordinates=points(),
        )]),
    }
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[_bare_table("1")],
    )
    return paper_parse.coordinate_parse(
        paper,
        text,
        {"1": _grid(tmp_path / "t.html")},
        {t: read[t] for t in order},
        _inputs(readings={"1": "coordinates"}, prose=_prose(text, passage)),
    )


def test_a_table_analysis_and_the_sentence_restating_it_are_one_analysis(tmp_path):
    parse, omitted = _table_and_text(tmp_path, ["1", "prose"])
    [kept] = parse.analyses
    assert (kept.origin, kept.table_id) == ("table", "1")
    [repeat] = parse.omitted_analyses
    assert repeat.reason == (
        f"it repeats a kept analysis (the same key): {kept.key}, 'Fear > Neutral' "
        "read from table 1"
    )
    assert repeat.text_spans and [o.table_id for o in omitted] == [None]


def test_a_text_analysis_and_the_table_restating_it_are_one_analysis(tmp_path):
    parse, omitted = _table_and_text(tmp_path, ["prose", "1"])
    [kept] = parse.analyses
    assert (kept.origin, kept.table_id) == ("text", None)
    assert parse.omitted_analyses is None
    [repeat] = omitted
    assert str(repeat) == (
        f"1: 'Fear > Neutral': it repeats a kept analysis (the same key): {kept.key}, "
        "'Fear > Neutral' read from the text"
    )
    assert parse.tables[0].reason == f"omitted 'Fear > Neutral': {repeat.reason}"


def _point(x=22.0, space=None, kind="T", value=4.1, other=()):
    return Coordinate(x=x, y=-4, z=-20, space=space, statistic_value=value, statistic_type=kind,
                      other_statistics=list(other))


@pytest.mark.parametrize(
    "first, second",
    [
        pytest.param([_point(), _point(x=36)], [_point(), _point(x=38)], id="second-point"),
        pytest.param([_point()], [_point(space=CoordinateSpace.TALAIRACH)], id="own-space"),
        pytest.param([_point(kind="T")], [_point(kind="Z")], id="statistic-kind"),
        pytest.param(
            [_point()], [_point(other=[{"statistic_type": "p", "statistic_value": 0.01}])],
            id="p-value",
        ),
        pytest.param([_point(x=22.0)], [_point(x=22.5)], id="half-a-millimetre"),
        pytest.param([_point(x=22.01)], [_point(x=22.02)], id="hundredth-of-a-millimetre"),
    ],
)
def test_same_named_analyses_differing_in_one_point_detail_are_two_analyses(first, second):
    passage = "Group differences in the left hippocampus survived correction (Table S2)."
    parse, omitted = _prose_parse(passage, [("p > c", first, [0]), ("p > c", second, [0])])
    one, two = parse.analyses
    assert one.key != two.key
    assert (one.key, two.key) == (keys.key_for(one), keys.key_for(two))
    assert omitted == []


def test_points_in_another_order_and_another_spelling_of_the_name_are_one_analysis():
    passage = "Relative to silence, PO activated the insula and the putamen (Table S2)."
    parse, omitted = _prose_parse(
        passage,
        [
            ("PO - Sil", [_point(x=12), _point(x=14, kind="Z")], [0]),
            ("po\u2212\u00a0SIL", [_point(x=14, kind="Z"), _point(x=12)], [0]),
        ],
    )
    [kept] = parse.analyses
    [repeat] = omitted
    assert repeat.name == "po\u2212\u00a0SIL"
    assert repeat.reason.startswith(f"it repeats a kept analysis (the same key): {kept.key}")


def test_an_analysis_whose_points_mix_t_and_z_states_no_statistic():
    passage = "Group differences in the left hippocampus survived correction (Table S2)."
    parse, _ = _prose_parse(
        passage,
        [
            ("mixed", [_point(x=12, kind="T"), _point(x=14, kind="Z")], [0]),
            ("t only", [_point(x=12, kind="T"), _point(x=14, kind="T", value=0.01),
                        _point(x=16, kind="p", value=0.01)], [0]),
        ],
    )
    mixed, t_only = parse.analyses
    assert (mixed.statistic, t_only.statistic) == (None, "t")


def test_the_parse_is_stamped_with_the_version_that_keys_analyses_by_content(written):
    """Stored parses from before content keys carry location keys, so they must re-parse."""
    paper, parse, _ = written
    assert paper_parse.PAPER_PARSE_VERSION == 18
    assert {paper["header"]["producer"]["version"], parse["header"]["producer"]["version"]} == {
        "paper_parse.18"
    }


# PMC4366046 table 2 (PMID 25789862): seeds placed in rat, positions from bregma.
BREGMA_TABLE = """<table>
<tr><th>Network</th><th>Brain region</th><th>Coordinates in Bregma (in mm) M-L; D-V; A-P</th></tr>
<tr><td>DMN</td><td>Rostral Anterior Cingulate Cortex</td><td>0.5; 2.5; 1.7</td></tr>
<tr><td>Motor Network</td><td>Primary Motor Cortex</td><td>3.0; 1.5; 1.7</td></tr>
</table>"""
# The same paper's table 1: the human seeds, in Talairach.
TALAIRACH_TABLE = """<table>
<tr><th>Network</th><th>Brain region</th><th>Coordinates in Talairach (in mm) X; Y; Z</th></tr>
<tr><td>DMN</td><td>Posterior Cingulate Cortex</td><td>0; -47; 29</td></tr>
</table>"""
BREGMA_HEADINGS = ["Network", "Brain region", "Coordinates in Bregma (in mm) M-L; D-V; A-P"]
RAT_CAPTION = "Table 2. Seed placement in rat for; DMN, motor network."
HUMAN_CAPTION = "Table 1. Seed placement in humans for; DMN, motor network."


def _seeds():
    return _collection(
        [
            Analysis(name="DMN", coordinates=[Coordinate(x=0.5, y=2.5, z=1.7)]),
            Analysis(name="Motor Network", coordinates=[Coordinate(x=3.0, y=1.5, z=1.7)]),
        ]
    )


def test_a_bregma_table_is_left_out_with_its_reason(tmp_path):
    parse, omitted = _parse(tmp_path, BREGMA_TABLE, {"tbl1": _seeds()}, caption=RAT_CAPTION)
    assert parse.analyses == []
    assert [(o.name, o.table_id, o.reason) for o in omitted] == [
        ("DMN", "tbl1", paper_parse.RODENT_ATLAS_REASON),
        ("Motor Network", "tbl1", paper_parse.RODENT_ATLAS_REASON),
    ]
    [reading] = parse.tables
    assert (reading.reading, reading.reason) == ("no_coordinates", paper_parse.RODENT_ATLAS_REASON)


def test_a_set_the_roles_stage_gave_no_role_is_left_out_with_its_reason(tmp_path):
    refused = {**_decided(), "role": None, "role_source": "geometry@1",
               "role_reason": "most points lie outside a template brain"}
    analyses = _collection([
        Analysis(name="DMN", coordinates=[Coordinate(x=0, y=-47, z=29)]),
        Analysis(name="FA1", coordinates=[Coordinate(x=82, y=99, z=35)],
                 metadata={"set_role": refused, "held": True}),
    ])
    parse, omitted = _parse(tmp_path, TALAIRACH_TABLE, {"tbl1": analyses}, caption=HUMAN_CAPTION)
    assert [a.name for a in parse.analyses] == ["DMN"]
    assert [(o.name, o.table_id, o.reason) for o in omitted] == [
        ("FA1", "tbl1", f"{paper_parse.NOT_BRAIN_REASON} (geometry@1: "
                        "most points lie outside a template brain)"),
    ]


def test_a_set_the_roles_stage_put_in_another_frame_is_written_in_other_space(tmp_path):
    """Its role stands (a seed is a seed), its space is OTHER, and its key is minted in OTHER."""
    other = _decided("anchor", anchor_kind="seed", space="other")
    for set_role, space in ((_decided("anchor", anchor_kind="seed"), "MNI"), (other, "OTHER")):
        analyses = _collection([Analysis(name="DMN", coordinates=[Coordinate(x=0, y=-47, z=29)],
                                         metadata={"set_role": set_role, "held": True})])
        parse, _ = _parse(tmp_path, TALAIRACH_TABLE, {"tbl1": analyses}, caption=HUMAN_CAPTION)
        (seed,) = parse.analyses
        assert (seed.coordinate_space, seed.role, seed.anchor_kind) == (space, "anchor", "seed")
        assert seed.key == keys.analysis_key("DMN", space, seed.points) == keys.key_for(seed)


def test_a_bregma_table_overrides_the_analyses_stage_s_reading(tmp_path):
    parse, _ = _parse(
        tmp_path, BREGMA_TABLE, {"tbl1": _seeds()}, caption=RAT_CAPTION,
        readings={"tbl1": "coordinates"},
    )
    assert [t.reading for t in parse.tables] == ["no_coordinates"]


def test_a_talairach_table_is_still_read(tmp_path):
    parse, omitted = _parse(
        tmp_path, TALAIRACH_TABLE, {"tbl1": _collection(
            [Analysis(name="DMN", coordinates=[Coordinate(x=0, y=-47, z=29)])]
        )}, caption=HUMAN_CAPTION,
    )
    assert [a.name for a in parse.analyses] == ["DMN"]
    assert omitted == []


def _rodent(caption=None, headings=None, footer=None):
    return paper_parse.is_rodent_atlas_table(_bare_table("t", caption, headings, footer))


XYZ = ["Region", "x", "y", "z"]


@pytest.mark.parametrize(
    "caption, headings, footer",
    [
        ("Seed placement in rat", ["Coordinates in Bregma (mm)"], None),
        ("Injection sites in mice (Franklin and Paxinos)", XYZ, None),
        ("Rat brain regions, Paxinos & Watson", XYZ, None),
        ("Sites", XYZ, "Coordinates in the atlas of Paxinos and Watson"),
        ("Coordinates, Franklin & Paxinos", XYZ, None),
        ("Electrode sites in mice", ["Region", "AP", "ML", "DV"], None),
        ("Electrode sites in mice", ["Region", "A-P", "M/L", "D V"], None),
        ("Sites", XYZ, "Rats; coordinates relative to bregma"),
        ("Wistar rats: tracer sites", ["Region", "mm from bregma"], None),
        ("Sprague-Dawley recording sites", ["Region", "Interaural (mm)"], None),
        ("Sites in the C57BL/6 mouse brain", ["Region", "Bregma"], None),
        ("RAT TARGETS, PAXINOS", XYZ, None),
        ("Rat targets, paxinos atlas", XYZ, None),
        ("Mouse targets, Franklin atlas; mice n=4", XYZ, None),
        ("Rat targets", ["Region", "interaural"], None),
    ],
)
def test_what_marks_a_table_as_rodent_stereotaxic(caption, headings, footer):
    assert _rodent(caption, headings, footer)


@pytest.mark.parametrize(
    "caption, headings, footer",
    [
        ("Activation in humans, MNI coordinates", XYZ, None),
        ("Peaks in the Mai and Paxinos atlas", XYZ, None),
        ("Participants used a mouse to respond; Mai and Paxinos atlas", XYZ, None),
        ("Mouse-click task; DBS targets", ["Region", "AP", "ML", "DV"], None),
        ("TMS targets, distance from bregma", XYZ, None),
        ("Interaural time difference sites", XYZ, None),
        ("Rated confidence", XYZ, "ratio of 3 to 1; a pirate task; Paxinos"),
        ("Bregmatic suture sites", XYZ, "Rats"),
        ("Electrode sites in mice", ["Region", "AP", "ML"], None),
        ("Electrode sites in rat", ["Region", "MAP", "XML", "DVD"], None),
        ("Electrode sites in rat", ["Region", "MAP", "ML", "DV"], None),
        ("Electrode sites in rat", ["Region", "AP", "XML", "DV"], None),
        ("Electrode sites in rat", ["Region", "AP", "ML", "DVD"], None),
        ("Targets in humans", ["Region", "AP", "ML", "DV"], None),
        ("Peaks in the Paxinos atlas", XYZ, None),
        ("Seeds in Paxinos and Mai", XYZ, "rated"),
    ],
)
def test_what_does_not_mark_a_table_as_rodent_stereotaxic(caption, headings, footer):
    assert not _rodent(caption, headings, footer)


def test_a_rodent_word_only_in_a_body_row_does_not_leave_a_table_out(tmp_path):
    markup = TALAIRACH_TABLE.replace("Posterior Cingulate Cortex", "Rat bregma Paxinos")
    parse, omitted = _parse(
        tmp_path, markup, {"tbl1": _collection(
            [Analysis(name="DMN", coordinates=[Coordinate(x=0, y=-47, z=29)])]
        )}, caption=HUMAN_CAPTION,
    )
    assert [a.name for a in parse.analyses] == ["DMN"] and omitted == []


def test_a_footer_alone_leaves_a_table_out(tmp_path):
    parse, omitted = _parse(
        tmp_path, TALAIRACH_TABLE, {"tbl1": _collection(
            [Analysis(name="DMN", coordinates=[Coordinate(x=0, y=-47, z=29)])]
        )}, caption="Seeds", footer="Rats; positions from bregma",
    )
    assert parse.analyses == [] and omitted[0].reason == paper_parse.RODENT_ATLAS_REASON


def _paper_parse(tmp_path, tables, per_table, **inputs):
    """coordinate_parse over several tables: {table_id: (markup, parsed table)}."""
    from ingestion_workflow.services.paper_parse import _grid

    grids = {}
    for table_id, (markup, _) in tables.items():
        (tmp_path / f"{table_id}.html").write_text(markup, encoding="utf-8")
        grids[table_id] = _grid(tmp_path / f"{table_id}.html")
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[table for _, table in tables.values()],
    )
    return paper_parse.coordinate_parse(
        paper, "Results\n", grids, per_table, _inputs(**inputs)
    )


def _dmn():
    return _collection([Analysis(name="DMN", coordinates=[Coordinate(x=0, y=-47, z=29)])])


def test_a_paper_with_a_rodent_table_and_a_human_one_keeps_the_human_analyses(tmp_path):
    rat, human = _seeds(), _dmn()
    parse, omitted = _paper_parse(
        tmp_path,
        {
            "rat": (BREGMA_TABLE, _bare_table("rat", RAT_CAPTION, BREGMA_HEADINGS)),
            "human": (TALAIRACH_TABLE, _bare_table("human", HUMAN_CAPTION)),
        },
        {"rat": rat, "human": human},
    )
    assert [a.name for a in parse.analyses] == ["DMN"]
    assert [(o.table_id, o.name) for o in omitted] == [("rat", "DMN"), ("rat", "Motor Network")]
    assert len(parse.analyses) + len(omitted) == len(rat.analyses) + len(human.analyses)
    assert {t.table_id: t.reading for t in parse.tables} == {
        "rat": "no_coordinates",
        "human": "coordinates",
    }


def test_a_rodent_table_a_person_excluded_or_triage_rejected_keeps_that_reason(tmp_path):
    rejected = pp.TableTriage(passes=False, route="gate")
    parse, _ = _paper_parse(
        tmp_path,
        {
            "hand": (BREGMA_TABLE, _bare_table("hand", RAT_CAPTION, BREGMA_HEADINGS)),
            "gate": (BREGMA_TABLE, _bare_table("gate", RAT_CAPTION, BREGMA_HEADINGS, triage=rejected)),
        },
        {"hand": _seeds(), "gate": _seeds()},
        excluded={"hand": {"reason": "not_coordinates", "note": "a design matrix"}},
    )
    got = {t.table_id: (t.reading, t.reason) for t in parse.tables}
    assert got == {
        "hand": ("excluded_by_hand", "not_coordinates; a design matrix"),
        "gate": ("rejected_by_triage", "gate"),
    }


def test_an_elife_paper_with_its_versions_and_its_preprint_is_published(tmp_path):
    # 10.7554/eLife.106070: PMID 42663321, PMC13524378; `.1`-`.3` are its other versions
    identifier = Identifier(
        pmid="42663321", pmcid="PMC13524378", doi="10.7554/eLife.106070",
        alternative_dois=["10.7554/eLife.106070.3", "10.7554/eLife.106070.1",
                          "10.7554/eLife.106070.2"],
        preprint_dois=["10.1101/2025.02.05.636581"])
    paper, _, _ = _written(tmp_path, identifier)
    assert paper["header"]["identifiers"] == {
        "pmid": "42663321", "pmcid": "PMC13524378", "doi": "10.7554/elife.106070",
        "alternative_dois": ["10.7554/elife.106070.1", "10.7554/elife.106070.2",
                             "10.7554/elife.106070.3"],
        "preprint_dois": [{"doi": "10.1101/2025.02.05.636581", "server": "biorxiv"}],
        "publication_status": "published"}


def test_a_reviewed_preprint_with_no_version_of_record_is_eLife_s_preprint(tmp_path):
    # 10.7554/eLife.112197: Crossref types the base DOI posted-content, `.1` is its first
    # version, and PsyArXiv holds the preprint it reviews.
    identifier = Identifier(preprint_dois=["10.7554/eLife.112197", "10.7554/eLife.112197.1",
                                           "10.31234/osf.io/edaxh_v3"])
    paper, _, _ = _written(tmp_path, identifier)
    assert paper["header"]["identifiers"] == {
        "preprint_dois": [{"doi": "10.7554/elife.112197", "server": "elife"},
                          {"doi": "10.7554/elife.112197.1", "server": "elife"},
                          {"doi": "10.31234/osf.io/edaxh_v3", "server": "psyarxiv"}],
        "publication_status": "preprint"}


def test_a_doi_filed_as_a_preprint_s_on_an_unlisted_server_is_named_by_its_prefix(tmp_path):
    # 10.31237 is Thesis Commons, an OSF member study_schema does not list.
    paper, _, _ = _written(tmp_path, Identifier(pmid="1", preprint_dois=["10.31237/osf.io/8nvb9"]))
    assert paper["header"]["identifiers"]["preprint_dois"] == [
        {"doi": "10.31237/osf.io/8nvb9", "server": "10.31237"}]


def test_a_duplicate_pubmed_record_goes_up_as_an_alternative(tmp_path):
    # PubMed holds two records of 10.3934/Neuroscience.2018.2.97: 32341955 (PMC7181890) and 32341954
    identifier = Identifier(pmid="32341955", pmcid="PMC7181890", doi="10.3934/Neuroscience.2018.2.97",
                            alternative_pmids=["32341954"])
    paper, parse, _ = _written(tmp_path, identifier)
    for header in (paper["header"], parse["header"]):
        assert header["identifiers"]["alternative_pmids"] == ["32341954"]
        assert header["identifiers"]["pmid"] == "32341955"


def test_the_header_holds_each_id_in_one_slot_only(tmp_path):
    """The parse is checked by study_schema's `check_paper` as it is written, which refuses a
    DOI in two slots, whatever the case Crossref returned it in."""
    identifier = Identifier(pmid="42663321", doi="10.7554/eLife.106070",
                            alternative_dois=["10.7554/eLife.106070", "10.7554/elife.106070.1"],
                            preprint_dois=["10.1101/2025.02.05.636581"])
    paper, parse, _ = _written(tmp_path, identifier)
    for header in (paper["header"], parse["header"]):
        assert header["identifiers"]["alternative_dois"] == ["10.7554/elife.106070.1"]


SUSPECT = Path(__file__).resolve().parents[1] / "data" / "suspect_extractions"


def _read_back(name):
    """A table as production stored it, and the collection nu-v23 read from it (2026-11-23)."""
    stored = json.loads((SUSPECT / f"{name}.json").read_text())
    markup = next(p for p in SUSPECT.glob(f"{name}.*") if p.suffix != ".json").read_text()
    collection = _collection([
        Analysis(name=a["name"], coordinates=[
            Coordinate(x=x, y=y, z=z, statistic_type=t, statistic_value=v) for x, y, z, t, v in a["points"]
        ])
        for a in stored["analyses"]
    ])
    return markup, collection, stored


def _reading(tmp_path, name):
    markup, collection, stored = _read_back(name)
    parse, _ = _parse(tmp_path, markup, {"tbl1": collection},
                      caption=stored["caption"], footer=stored["footer"])
    return parse.tables[0]


def test_factor_loadings_read_as_points_are_flagged_as_statistics(tmp_path):
    markup, collection, stored = _read_back("factor_loadings")
    grid = _grid_of(tmp_path, markup)
    reason = paper_parse._suspect(_bare_table("tbl1", stored["caption"], None, stored["footer"]),
                                  collection, grid)
    assert "suspect extraction: 37 of 37 points look like statistics" in reason
    # The table names no coordinates, so it is read as holding none.
    reading = _reading(tmp_path, "factor_loadings")
    assert (reading.reading, reading.reason) == ("no_coordinates", paper_parse.STATISTICS_REASON)


def _grid_of(tmp_path, markup):
    (tmp_path / "g.html").write_text(markup, encoding="utf-8")
    return paper_parse._grid(tmp_path / "g.html")


def test_placeholder_points_on_a_table_with_no_coordinates_are_flagged(tmp_path):
    # Every point is (0, 0, 0): no row prints a 0, so none is printed, and each repeats one number.
    reason = _reading(tmp_path, "regions_only").reason
    assert "9 of 9 points have an x, y or z the table does not print" in reason
    assert "9 of 9 points repeat one number as x, y and z" in reason


def test_statistics_moved_up_a_row_are_flagged(tmp_path):
    # A blank T cell: v23 gave its point the next row's T, and every later point the one after.
    reason = _reading(tmp_path, "statistic_shifted").reason
    assert "points carry a statistic printed only in another point's row" in reason


def test_decimal_coordinates_near_the_midline_are_not_suspect(tmp_path):
    # Read correctly: (-27.3, -1.9, -2.3) is a putamen peak, not a statistic.
    assert _reading(tmp_path, "decimal_coordinates").reason is None


def _parse_read_back(tmp_path, name):
    """coordinate_parse over a stored table, its grid read with its caption and footer as
    production reads it."""
    markup, collection, stored = _read_back(name)
    source = next(p for p in SUSPECT.glob(f"{name}.*") if p.suffix != ".json")
    path = tmp_path / f"t{source.suffix}"
    path.write_text(markup, encoding="utf-8")
    grid = paper_parse._grid(path, [stored["caption"], stored["footer"]])
    paper = SimpleNamespace(
        header=SimpleNamespace(identifiers=IDENTIFIERS),
        text_sha256="0" * 64,
        tables=[_bare_table("tbl1", stored["caption"], grid.headings, stored["footer"])],
    )
    return paper_parse.coordinate_parse(paper, "Results\n", {"tbl1": grid}, {"tbl1": collection},
                                        _inputs())


@pytest.mark.parametrize(
    "name, sets",
    [
        # PMC7267982 table 4 (base study UqYRE5RtvSoD): tractography correlations, effect
        # sizes and percentages read as x, y, z, one point per set.
        ("dmri_tract_statistics", 2),
        # PMC12891825 supplementary table 6 (nosQayjxXEQK): principal component scores of
        # dogs and cats by age, in a sheet whose headings were lost.
        ("pca_scores", 2),
    ],
)
def test_statistics_read_as_points_from_a_table_naming_no_coordinates_are_left_out(
    tmp_path, name, sets
):
    parse, omitted = _parse_read_back(tmp_path, name)
    assert parse.analyses == []
    assert [o.reason for o in omitted] == [paper_parse.STATISTICS_REASON] * sets
    [reading] = parse.tables
    assert (reading.reading, reading.reason) == ("no_coordinates", paper_parse.STATISTICS_REASON)


@pytest.mark.parametrize(
    "name",
    [
        # Rat ROIs on AP, DV and ML axes in mm, most of them fractions.
        "rat_stereotaxic_rois",
        # Structures' centres of mass under `X COM`, `Y COM`, `Z COM`, to three decimals.
        "centres_of_mass",
        # MNI peaks to three decimals in a supplement table whose headings were lost.
        "decimal_coordinates_headerless",
        # A meta-analysis's foci clusters, centres packed under `Cluster Centers` (doi
        # 10.1155/2018/3506794 table 6).
        "cluster_centres",
    ],
)
def test_decimal_coordinates_in_a_table_naming_no_coordinates_are_kept(tmp_path, name):
    parse, _ = _parse_read_back(tmp_path, name)
    assert parse.analyses
    assert parse.tables[0].reading == "coordinates"


def test_a_table_read_right_is_not_suspect(tmp_path):
    collection = _collection([
        Analysis(name="Fear > Neutral", coordinates=[Coordinate(x=22, y=-4, z=-20), Coordinate(x=36, y=20, z=4)]),
        Analysis(name="Surprise > Neutral", coordinates=[Coordinate(x=-10, y=-39, z=44), Coordinate(x=36, y=20, z=4)]),
    ])
    parse, _ = _parse(tmp_path, SHARED, {"tbl1": collection})
    assert parse.tables[0].reason is None
