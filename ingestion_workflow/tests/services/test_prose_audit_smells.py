"""The prose audit's smells, each on a real passage that has it.

`prose_audit/smells.json` holds passages of the 2026-12-09 Qwen4 prose audit pilot and of the
production catalog (CC BY or CC BY-NC), each as the prose audit builds its item: the passage, its
heading, the text around it and nu-prose-v3's answer. `pilot_outcome` is what the pilot's auditor
made of it, where it read it.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from ingestion_workflow.services.prose_audit import smells

FIXTURE = json.loads((Path(__file__).parents[1] / "data" / "prose_audit"
                      / "smells.json").read_text())["passages"]
BY_SMELL = {p["smell"]: p for p in FIXTURE}


def _item(smell):
    return dict(BY_SMELL[smell]["item"])


@pytest.mark.parametrize("smell", [p["smell"] for p in FIXTURE if p["smell"]])
def test_each_smell_is_found_on_a_passage_that_has_it(smell):
    assert smell in smells.smells(_item(smell))


def test_a_passage_with_no_smell_is_not_chosen():
    found = smells.smells(_item(None))
    assert found == [] and not smells.chosen(found)


def test_every_smell_has_a_passage_but_the_brain_range():
    assert set(BY_SMELL) - {None} == set(smells.ALL) - {smells.OUTSIDE_BRAIN}


def test_a_point_outside_the_brain():
    # The table row "Frontal pole right | +30 +52 +26 | 732" with its "+" read as a 1.
    item = _item(smells.GENERIC_NAME)
    answer = json.loads(item["candidate"])
    assert answer["analyses"][0]["points"][0][:3] == [30, 52, 26]
    answer["analyses"][0]["points"][0][0] = 130
    found = smells.smells({**item, "candidate": json.dumps(answer)})
    assert {smells.OUTSIDE_BRAIN, smells.POINT_NOT_PRINTED} <= set(found)
    assert smells.OUTSIDE_BRAIN not in smells.smells(item)


def test_the_space_conflict_is_read_from_the_text_around_the_passage():
    # The pilot's auditor set this passage's MNI to null: the text before it names SUIT space.
    item = _item(smells.SPACE_CONFLICT)
    assert "SUIT" in item["before"] and "SUIT" not in item["passage"]
    assert smells.SPACE_CONFLICT not in smells.smells({**item, "before": "", "after": ""})


def test_a_null_result_already_read_as_an_empty_analysis_is_no_smell():
    item = _item(smells.NULL_RESULT_UNREAD)
    answer = json.loads(item["candidate"])
    answer["analyses"].append({"name": "no correlation between MD and CAPS", "measure": None,
                               "points": []})
    assert smells.NULL_RESULT_UNREAD not in smells.smells(
        {**item, "candidate": json.dumps(answer)})


def test_a_heading_used_as_a_name_is_generic_only_when_it_names_no_effect():
    assert smells._generic("Imaging", "Imaging")
    assert not smells._generic("Genotypic differences in lrFCD", "Genotypic differences in lrFCD")
    assert not smells._generic("BD > Control Subjects", "BD > Control Subjects")


@pytest.mark.parametrize("smell", [smells.METHODS_PASSAGE, smells.CITED_COORDINATES,
                                   smells.CONTRASTS_MERGED])
def test_the_smells_set_on_many_unchanged_passages_are_kept_but_do_not_choose(smell):
    assert smell not in smells.SELECTING
    assert not smells.chosen([smell])
    assert smells.chosen([smell, smells.SPACE_CONFLICT])


def test_a_slice_thickness_is_no_slice_position():
    passage = ("High-resolution MRI (1 mm slice thickness) was acquired; the caudate ROI was "
               "centred at x = -12, y = 16, z = 8.")
    item = {"passage": passage, "candidate": json.dumps({"space": "MNI", "analyses": [
        {"name": "left caudate ROI", "points": [[-12, 16, 8, None, None, None]]}]})}
    assert smells.SLICE_POSITION not in smells.smells(item)
    sliced = passage.replace("the caudate ROI was centred at", "slices are shown at")
    assert smells.SLICE_POSITION in smells.smells({**item, "passage": sliced})
