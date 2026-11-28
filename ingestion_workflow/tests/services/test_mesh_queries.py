"""The MeSH queries of the 2026-11-28 ingest, written in the search syntax, are PubMed's own."""

import os

import pytest
from ingestion_workflow.clients.pubmed import PubMedClient
from ingestion_workflow.services.query_dialect import parse, to_pubmed

# As run against PubMed by hand for that ingest (count on 2026-11-28 in the comment).
_NOREV = (
    ' NOT ("Review"[pt] OR "Systematic Review"[pt] OR "Meta-Analysis"[pt] OR "Comment"[pt] '
    'OR "Editorial"[pt] OR "Case Reports"[pt])'
)
_HUMANS = ' AND "Humans"[Mesh]'
PUBMED = {
    # 49,645
    "fmri": '("Brain Mapping"[Mesh] OR "Functional Neuroimaging"[Mesh]) AND '
    '"Magnetic Resonance Imaging"[Mesh] AND "Brain"[Mesh]' + _HUMANS + _NOREV,
    # 11,609
    "pet": '"Positron-Emission Tomography"[Mesh] AND ("Brain"[Mesh] OR "Brain Mapping"[Mesh])'
    + _HUMANS + _NOREV,
    # 5,752
    "spect": '"Tomography, Emission-Computed, Single-Photon"[Mesh] AND ("Brain"[Mesh] OR '
    '"Brain Mapping"[Mesh])' + _HUMANS + _NOREV,
    # 14,407
    "vbm_smri": '("Gray Matter"[Mesh] OR "voxel-based morphometry"[tiab] OR '
    '"cortical thickness"[tiab]) AND "Magnetic Resonance Imaging"[Mesh]' + _HUMANS + _NOREV,
    # 17,683
    "dwi": '("Diffusion Tensor Imaging"[Mesh] OR "Diffusion Magnetic Resonance Imaging"[Mesh]) '
    'AND ("Brain"[Mesh] OR "White Matter"[Mesh])' + _HUMANS + _NOREV,
    # 3,446
    "perfusion_asl": '("Spin Labels"[Mesh] OR "arterial spin labeling"[tiab] OR '
    '"Perfusion Imaging"[Mesh]) AND ("Cerebrovascular Circulation"[Mesh] OR "Brain"[Mesh])'
    + _HUMANS + _NOREV,
    # 1,471
    "meg_eeg_source": '("Magnetoencephalography"[Mesh] OR "Electroencephalography"[Mesh]) AND '
    '"Brain Mapping"[Mesh] AND ("source localization"[tiab] OR "source reconstruction"[tiab] '
    'OR "beamformer"[tiab] OR "sLORETA"[tiab] OR "LORETA"[tiab])' + _HUMANS + _NOREV,
}

NOREV = (
    ' NOT (pubtype:Review OR pubtype:"Systematic Review" OR pubtype:"Meta-Analysis" '
    'OR pubtype:Comment OR pubtype:Editorial OR pubtype:"Case Reports")'
)
HUMANS = " AND mesh:Humans"
SEARCH = {
    "fmri": '(mesh:"Brain Mapping" OR mesh:"Functional Neuroimaging") AND '
    'mesh:"Magnetic Resonance Imaging" AND mesh:Brain' + HUMANS + NOREV,
    "pet": 'mesh:"Positron-Emission Tomography" AND (mesh:Brain OR mesh:"Brain Mapping")'
    + HUMANS + NOREV,
    "spect": 'mesh:"Tomography, Emission-Computed, Single-Photon" AND (mesh:Brain OR '
    'mesh:"Brain Mapping")' + HUMANS + NOREV,
    "vbm_smri": '(mesh:"Gray Matter" OR "voxel-based morphometry" OR "cortical thickness") '
    'AND mesh:"Magnetic Resonance Imaging"' + HUMANS + NOREV,
    "dwi": '(mesh:"Diffusion Tensor Imaging" OR mesh:"Diffusion Magnetic Resonance Imaging") '
    'AND (mesh:Brain OR mesh:"White Matter")' + HUMANS + NOREV,
    "perfusion_asl": '(mesh:"Spin Labels" OR "arterial spin labeling" OR '
    'mesh:"Perfusion Imaging") AND (mesh:"Cerebrovascular Circulation" OR mesh:Brain)'
    + HUMANS + NOREV,
    "meg_eeg_source": "(mesh:Magnetoencephalography OR mesh:Electroencephalography) AND "
    'mesh:"Brain Mapping" AND ("source localization" OR "source reconstruction" OR beamformer '
    "OR sLORETA OR LORETA)" + HUMANS + NOREV,
}

# What every PubMed search adds to the query.
LIMITS = ' AND "journal article"[pt] AND 1990:3000[dp]'


@pytest.mark.parametrize("name", PUBMED)
def test_each_mesh_query_renders_to_its_pubmed_query_with_mh_for_mesh(name):
    expected = "(" + PUBMED[name].replace("[Mesh]", "[mh]") + ")" + LIMITS
    assert to_pubmed(parse(SEARCH[name])) == expected


@pytest.mark.vcr()
@pytest.mark.parametrize("name", PUBMED)
def test_each_mesh_query_finds_what_its_pubmed_query_finds(name):
    # [mh] is [Mesh]: both take the narrower headings too
    client = PubMedClient("test@example.com", os.environ.get("PUBMED_API_KEY", "replay"))
    rendered = to_pubmed(parse(SEARCH[name]))
    assert client.count(rendered) == client.count(f"({PUBMED[name]})" + LIMITS) > 0
