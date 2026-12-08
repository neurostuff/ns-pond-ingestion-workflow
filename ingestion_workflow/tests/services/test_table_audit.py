"""The audit's selection, reply reading and gate, on real tables and real Qwen4 replies.

`table_audit/qwen4_eval_replies.jsonl` holds 14 tables of the audit eval v2 (beast
auditor-bakeoff-20261205/eval_v2_src.jsonl) with Qwen4's reply to each from the LS6 run of
2026-12-08 (auditor-pilot/runs/qwen4-modular-v2.jsonl), chosen to cover every outcome. Each
`expect` is what the bake-off's own code (gate.py, score.py, audit_select.py) made of it, so these
tests hold the ported code to the code the pilot results were measured with.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from ingestion_workflow.services.table_audit import gate, prompt, reply, selector

ITEMS = [json.loads(line) for line in
         (Path(__file__).parents[1] / "data" / "table_audit" / "qwen4_eval_replies.jsonl").open()]


def outcome(item):
    """What the audit stage makes of a reply, in the bake-off's labels."""
    if item["finish"] == "length":
        return "cut off"
    obj = reply.final_object(item["reply"])
    if obj is None:
        return "no verdict"
    if obj.get("verdict") != "fixed":
        return "unchanged"
    fixed = reply.as_target(obj["target_json"])
    if reply.canon(fixed) == reply.canon(item["candidate"]):
        return "same answer"
    why = gate.gate(item["table_serialised"], item["candidate"], fixed)
    return f"rejected: {why}" if why else "accepted"


@pytest.mark.parametrize("item", ITEMS, ids=[i["id"] for i in ITEMS])
def test_each_reply_comes_to_what_the_bake_off_made_of_it(item):
    assert outcome(item) == item["expect"]["outcome"]


def test_the_items_cover_every_outcome():
    assert {i["expect"]["outcome"] for i in ITEMS} == {
        "accepted", "unchanged", "same answer", "cut off", "no verdict",
        "rejected: point not on the table", "rejected: dropped a printed point",
        "rejected: nulled a printed value"}


@pytest.mark.parametrize("item", ITEMS, ids=[i["id"] for i in ITEMS])
def test_the_selector_scores_and_smells_as_the_bake_off_did(item):
    found = selector.features(item)
    assert selector.score(found) == pytest.approx(item["expect"]["score"], abs=1e-4)
    assert selector.smelly(found) == item["expect"]["smells"]


def test_an_accepted_fix_that_matches_gold_and_one_the_gate_refused():
    """The gate keeps some exact fixes and refuses some: both happen on real replies."""
    accepted = [i for i in ITEMS if i["expect"]["outcome"] == "accepted"]
    assert any(i["expect"]["exact_after"] for i in accepted)
    refused = [i for i in ITEMS if i["expect"]["outcome"].startswith("rejected")]
    assert {i["expect"]["outcome"].split(": ")[1] for i in refused} == {
        gate.OFF_TABLE, gate.DROPPED, gate.NULLED}


def test_a_point_moved_to_another_row_s_statistic_is_off_the_table():
    table = "#Region | #x | #y | #z | #T\nA | -42 | 10 | 8 | 5.1\nB | 30 | -60 | 44 | 4.2"
    cand = json.dumps({"space": None, "analyses": [{"name": "a", "points": [
        [-42, 10, 8, "T", 5.1, None], [30, -60, 44, "T", 4.2, None]]}]})
    swapped = json.dumps({"space": None, "analyses": [{"name": "a", "points": [
        [-42, 10, 8, "T", 4.2, None], [30, -60, 44, "T", 5.1, None]]}]})
    assert gate.gate(table, cand, swapped) == gate.OFF_TABLE
    split = json.dumps({"space": None, "analyses": [
        {"name": "a", "points": [[-42, 10, 8, "T", 5.1, None]]},
        {"name": "b", "points": [[30, -60, 44, "T", 4.2, None]]}]})
    assert gate.gate(table, cand, split) is None


def test_json_drafted_in_the_reasoning_does_not_count_when_the_reply_was_cut_off():
    cut = next(i for i in ITEMS if i["expect"]["outcome"] == "cut off")
    # Whatever JSON it holds, the stage never reads a reply cut off at its limit.
    assert outcome(cut) == "cut off"


def test_the_prompt_routes_modules_by_shape_and_source():
    item = next(i for i in ITEMS if i["source"] == "elsevier")
    system, modules = prompt.system_prompt(item)
    assert system.startswith(prompt.CORE)
    assert "SRC_ELSEVIER" in modules and system.endswith(prompt.PROCEDURE)
    assert prompt.user_message(item).endswith(item["candidate"])


# Six tables nu-v24 read on 2026-12-08 (production catalog, read-only): three with an analysis
# the sign split divided, one whose answer said TAL where the extraction's own reading did not,
# and two plain ones. The round trip held on all 3,640 tables of that day's first articles.
TABLES = [json.loads(line) for line in
          (Path(__file__).parents[1] / "data" / "table_audit" / "tables_nu_v24.jsonl").open()]


@pytest.mark.parametrize("row", TABLES, ids=[f"{r['article_id']}-{r['table_id']}" for r in TABLES])
def test_an_answer_left_unchanged_rebuilds_the_stored_collection(row):
    from ingestion_workflow.config import Settings
    from ingestion_workflow.models import ExtractedTable
    from ingestion_workflow.models.ids import Identifier
    from ingestion_workflow.services.create_analyses import CreateAnalysesService
    from ingestion_workflow.services.table_audit import answer

    stored = row["stored"]
    built = answer.collection(answer.candidate(stored), ExtractedTable.from_dict(row["table"]),
                              stored, Identifier(**stored["identifier"]), row["table_id"],
                              CreateAnalysesService.without_client(Settings()))
    assert json.loads(json.dumps(built.to_dict())) == stored


def test_the_candidate_undoes_the_sign_split_so_statistics_read_as_printed():
    from ingestion_workflow.services.table_audit import answer

    row = next(r for r in TABLES if r["kind"] == "split")
    analyses = row["stored"]["analyses"]
    inverse = [a for a in analyses if a["metadata"].get("split", {}).get("half") == "inverse"]
    cand = json.loads(answer.candidate(row["stored"]))
    assert len(cand["analyses"]) == len(analyses) - len(inverse)
    negatives = [p[4] for a in cand["analyses"] for p in a["points"]
                 if isinstance(p[4], (int, float)) and p[4] < 0]
    assert len(negatives) == sum(len(a["coordinates"]) for a in inverse)


def test_the_candidate_carries_the_answer_s_space_not_the_extraction_s():
    from ingestion_workflow.services.table_audit import answer

    row = next(r for r in TABLES if r["kind"] == "tal")
    assert row["stored"]["coordinate_space"] != "TAL"
    assert json.loads(answer.candidate(row["stored"]))["space"] == "TAL"
