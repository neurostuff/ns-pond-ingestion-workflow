"""Searching Europe PMC, paged by cursor to the end."""

import ingestion_workflow.clients.europepmc as europepmc
import pytest
from ingestion_workflow.catalog import Catalog
from ingestion_workflow.clients.europepmc import EuropePmcClient
from ingestion_workflow.config import Settings
from ingestion_workflow.services.query_dialect import parse, to_europepmc
from ingestion_workflow.services.search import EuropePmcSearchService

# 8 records on 2026-11-28, one from Agricola with no PMID, PMCID or DOI
PANDA = to_europepmc(parse('"giant panda" AND neonate AND calls'))
# 45 records on 2026-11-28, two of them bioRxiv preprints
TONOTOPIC = to_europepmc(parse('tonotopic AND reorganisation AND "auditory cortex"'))


@pytest.mark.vcr()
def test_a_europepmc_search_follows_the_cursor_to_the_last_page(monkeypatch):
    monkeypatch.setattr(europepmc, "EUROPEPMC_SEARCH_PAGE_SIZE", 3)
    found = EuropePmcClient().search(PANDA)

    assert len(found.identifiers) == 8  # pages of 3 + 3 + 2
    assert len({i.slug for i in found}) == 8

PAGED = "test_a_europepmc_search_follows_the_cursor_to_the_last_page.yaml"


@pytest.mark.vcr(PAGED)
def test_a_europepmc_record_without_any_id_is_kept_with_its_europepmc_id(monkeypatch):
    monkeypatch.setattr(europepmc, "EUROPEPMC_SEARCH_PAGE_SIZE", 3)
    found = EuropePmcClient().search(PANDA)

    bare = [i for i in found if not (i.doi or i.pmid or i.pmcid or i.preprint_dois)]
    assert [i.other_ids for i in bare] == [{"europepmc": "AGR:IND609039913"}]


@pytest.mark.vcr()
def test_a_europepmc_preprint_registers_as_an_article_known_by_its_preprint_doi(
    tmp_path, evidence
):
    found = EuropePmcClient().search(TONOTOPIC)
    (preprint,) = [i for i in found if "10.1101/2025.04.17.649364" in i.preprint_dois]

    assert preprint.preprint_dois == ("10.1101/2025.04.17.649364",)
    assert preprint.doi is None and preprint.publication_status == "preprint"
    with Catalog.open(tmp_path / "catalog") as catalog:
        catalog.register_many(found.identifiers, evidence)
        assert catalog.resolve(preprint) is not None
        # the 45th record, an EThOS thesis, has no PMID, PMCID or DOI
        assert catalog.count_articles() == 44


@pytest.mark.vcr()
@pytest.mark.parametrize(
    "text, found",
    [
        ("table: MNI OR Talairach", "23,389 found"),
        (
            'methods: "MNI space" OR "Talairach space" OR "MNI template" OR "Talairach atlas" '
            'OR "stereotaxic space"',
            "35,090 found",
        ),
        (
            '"MNI coordinates" OR "Talairach coordinates" OR "peak coordinates" '
            'OR "stereotaxic coordinates"',
            "41,075 found",
        ),
    ],
    ids=["table", "methods", "coordinates"],
)
def test_the_europepmc_plan_counts_the_target_queries(text, found):
    service = EuropePmcSearchService(parse(text), Settings.model_construct())
    said = []
    service.plan(said.append)
    assert said == [found]
