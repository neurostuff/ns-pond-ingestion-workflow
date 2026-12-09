"""A paper's species from its metadata: MeSH when indexed, else its title."""

import pytest
from ingestion_workflow.services.species import non_human


def _mesh(*terms):
    return {"raw_metadata": {"pubmed": {"MedlineCitation": {"MeshHeadingList": {"MeshHeading": [
        {"DescriptorName": {"#text": t, "@MajorTopicYN": "N"}} for t in terms]}}}}}


@pytest.mark.parametrize("payload, expected", [
    # e2o5kx2zwks3 and oc6mgy3ukdwr, nu-v24 dry run 2026-12-09.
    pytest.param({**_mesh("Animals", "Rats, Sprague-Dawley", "Female"),
                  "title": "Resting-state functional magnetic resonance imaging reveals ..."},
                 "MeSH: Animals, not Humans", id="mesh animals"),
    pytest.param(_mesh("Animals", "Behavior, Animal", "Brain"),
                 "MeSH: Animals, not Humans", id="mesh primate"),
    pytest.param({**_mesh("Animals", "Humans", "Brain"), "title": "Rats and humans"}, None,
                 id="mesh both"),
    pytest.param({**_mesh("Humans", "Female"), "title": "Mice"}, None, id="mesh trumps title"),
    # 324blqp4s2io: not yet indexed.
    pytest.param({"title": "Alteration of brain functional networks induced by electroacupuncture "
                           "stimulation in rats with ischemic stroke"},
                 "title names 'rats' and no human participants", id="title rats"),
    pytest.param({"title": "Cortical thickness in adult rhesus macaques"},
                 "title names 'rhesus' and no human participants", id="adult is not a person"),
    pytest.param({"title": "Translating mouse models to patients with depression"}, None,
                 id="title with people"),
    pytest.param({"title": "Default mode network in schizophrenia",
                  "abstract": "We scanned 20 rats"}, None, id="abstract not read"),
    pytest.param({"title": "Computer mouse use and motor cortex"}, None, id="a computer mouse"),
    pytest.param(None, None, id="no metadata"),
])
def test_non_human(payload, expected):
    assert non_human(payload) == expected
