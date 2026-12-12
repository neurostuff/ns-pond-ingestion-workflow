"""The audit's selection, reply reading and gate, on real tables and real Qwen4 replies.

`table_audit/qwen4_eval_replies.jsonl` holds 14 tables of the audit eval v2 (beast
auditor-bakeoff-20261205/eval_v2_src.jsonl) with Qwen4's reply to each from the LS6 run of
2026-12-08 (auditor-pilot/runs/qwen4-modular-v2.jsonl), chosen to cover every outcome. Each
`expect` is what the bake-off's own code (gate.py, score.py, audit_select.py) made of it, so these
tests hold the ported code to the code the pilot results were measured with, but where the gate has
changed since (an item's `expect.gate_changed` says how).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from ingestion_workflow.catalog import Status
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
    # The eval's only "point not on the table" refusals were of unchanged points (tokwydr4ilqz,
    # `expect.gate_changed`); that refusal is held by the tests built for it below.
    assert {i["expect"]["outcome"] for i in ITEMS} == {
        "accepted", "unchanged", "same answer", "cut off", "no verdict",
        "rejected: dropped a printed point", "rejected: nulled a printed value"}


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
    assert {i["expect"]["outcome"].split(": ")[1] for i in refused} == {gate.DROPPED, gate.NULLED}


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



def test_a_point_the_fix_keeps_as_the_candidate_gave_it_is_not_checked_again():
    """4jlc6ofkkeku table I (2026-12-09): the cluster size is printed in the block's banner, not on
    its peak's line, so the candidate's own first point is off the table by rule 1. A fix that
    keeps every point and only clears the space was refused for it; a point it changes is still
    held to the table."""
    table = ("R100>R30 peak location | Side | x (mm) | y (mm) | z (mm) | t-Value\n"
             "<6:Cluster # 1 (272 voxels)\n"
             "^3:Inf. Par. Lobule (BA 40) | L | -43 | -43 | 40 | 6.81\n"
             "~ | L | -55 | -31 | 31 | 6.62")
    points = [[-43, -43, 40, "T", 6.81, 272], [-55, -31, 31, "T", 6.62, None]]
    cand = json.dumps({"space": "MNI", "analyses": [{"name": "R100>R30", "points": points}]})
    # The candidate's first point fails rule 1 itself: its size, 272, is on the banner line.
    assert gate.point_line(gate.table_lines(table), points[0]) is None
    space_only = json.dumps({"space": None, "analyses": [{"name": "R100>R30", "points": points}]})
    assert gate.gate(table, cand, space_only) is None
    moved = json.dumps({"space": None, "analyses": [{"name": "R100>R30", "points": [
        points[0], [-55, -31, 31, "T", 6.81, None]]}]})
    assert gate.gate(table, cand, moved) == gate.OFF_TABLE  # a changed point is checked
    twice = json.dumps({"space": None, "analyses": [  # the given point once, not twice
        {"name": "a", "points": points}, {"name": "b", "points": [points[0]]}]})
    assert gate.gate(table, cand, twice) == gate.OFF_TABLE


# 2w2mvonoeux4 table 1 (2026-12-09): nu read y, z and the cluster size as x, y, z.
SHIFTED_ROW = "<3:right anterior cingulate | 33 | 3 | 17 | 16 | 1972 | 5.104"


def _answer(*points):
    return json.dumps({"space": None, "analyses": [{"name": "a", "points": [list(p) for p in points]}]})


def test_a_fix_that_reads_a_shifted_line_again_may_drop_nu_s_point_there():
    table = "#Region | #BA | #Coordinates | #Voxels | #Peak\n" + SHIFTED_ROW
    nu = _answer([17, 16, 1972, "Z", 5.104, None])
    assert gate.gate(table, nu, _answer([3, 17, 16, "Z", 5.104, 1972])) is None
    # Out of the brain's range, a re-reading stands for nothing: a size is not a coordinate.
    assert gate.gate(table, nu, _answer([16, 1972, 5.104, None, None, None])) == gate.DROPPED
    # One new point stands for one dropped point.
    two = _answer([33, 3, 17, "Z", 5.104, None], [17, 16, 1972, "Z", 5.104, None])
    assert gate.gate(table, two, _answer([3, 17, 16, "Z", 5.104, 1972])) == gate.DROPPED


# pppra223j7gf Table 3 (2026-12-11): the row is one cell short of its header, so the x/y/z
# columns hold y, z and the T value; nu read them, the fix reads the row's x, y, z.
SHORT_ROW = ("#Side | #^2:Areas | #<3:Coordinates | # | # | #T value*\n"
             "# | ~ | # | #x | #y | #z | #\n"
             "R | Rostral anterior cingulate gyrus | 16 | 50 | 12 | 4.99")


def test_a_re_read_point_is_not_held_to_the_x_y_z_columns_found():
    nu = _answer([50, 12, 4.99, "T", None, None])
    assert gate.gate(SHORT_ROW, nu, _answer([16, 50, 12, "T", 4.99, None])) is None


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


# James's examples of tables split by region or side (2026-12-08 spot checks in Compose), as the
# catalog copy holds them: nu's answers, captions and the 27B records trimmed to these tables.
REGION = json.loads((Path(__file__).parents[1] / "data" / "table_audit"
                     / "region_split.json").read_text())
REGION_TABLES = {(t["article_id"], t["table_id"]): t for t in REGION["tables"]}


@pytest.mark.parametrize("key, split, as_asked", [
    (("zdrdt4rgilue", "1"), True, True),           # six regions of one motor-task map
    (("zbmalruzivdm", "s1-table-3"), True, True),  # eight regions, supplementary table
    (("in5kmve24qup", "s1-table-009"), True, True),  # a headerless page piece, 18 analyses
    # Right / Left / Bilateral banners: three analyses, under the four James named.
    (("nlojiduhek62", "tab4"), True, False),
    # Lobes, under a caption that calls the peaks "regions of interest".
    (("nxlcpezmrzdf", "tbl0005"), True, False),
    (("nxlcpezmrzdf", "tbl0020"), False, False),   # one analysis
    (("zbmalruzivdm", "s1-table-001"), False, False),  # three analyses, not sides
])
def test_the_region_rule_picks_james_s_examples(key, split, as_asked):
    from ingestion_workflow.services.table_audit import context

    t = REGION_TABLES[key]
    assert context.region_split(t["candidate"], t["caption"], t["footer"]) is split
    assert context.region_split_as_asked(t["candidate"], t["caption"], t["footer"]) is as_asked


def test_a_seed_anywhere_or_an_roi_named_analysis_keeps_the_rule_off():
    from ingestion_workflow.services.table_audit import context

    t = REGION_TABLES[("zdrdt4rgilue", "1")]
    assert not context.region_split(t["candidate"], t["caption"] + " Seed: left amygdala.", "")
    cand = json.loads(t["candidate"])
    cand["analyses"][0]["name"] = "ROI 1: left putamen"
    assert not context.region_split(json.dumps(cand), t["caption"], t["footer"])


@pytest.mark.parametrize("name, placed", [
    ("Right", True), ("Left hemisphere", True), ("Cluster 3", True),
    ("Primary motor cortex (BA 4)", True), ("L insula", True),
    ("Left > Right", False), ("Patients vs. controls", False), ("2-back", False),
])
def test_a_name_places_an_analysis_unless_it_is_a_contrast(name, placed):
    from ingestion_workflow.services.table_audit import context

    assert context.region_named(name) is placed


@pytest.mark.parametrize("key, label", [
    (("zdrdt4rgilue", "1"), "1"),               # "Table 1. Coordinates ..."
    (("zbmalruzivdm", "s1-table-3"), "3"),      # "Supplementary file 1 (...): ... Table 3."
    (("in5kmve24qup", "s1-table-009"), None),   # a supplement piece with no label
    (("nlojiduhek62", "tab4"), "4"),            # no label in the caption: its table_number
])
def test_a_table_s_label_comes_from_its_caption_else_its_number(key, label):
    from ingestion_workflow.services.table_audit import context

    t = REGION_TABLES[key]
    supplement = t["table_id"].startswith("s1-")
    assert context.label(t["caption"], t["table_number"], supplement) == label


def test_citing_sentences_name_the_table_outside_its_caption():
    from ingestion_workflow.services.table_audit import context

    caption = "Table 2. Regions more active in the elderly group than in the young group."
    text = (f"{caption} See tables 1 and 2 for coordinates. Table 12 lists the covariates. "
            "Greater activation was found (Supplementary Table S2). Table 2 shows the rest.")
    sents = context.sentences(text, [caption])
    assert context.citing("2", sents) == [
        "See tables 1 and 2 for coordinates.", "Table 2 shows the rest."]
    assert context.citing("s2", sents) == ["Greater activation was found (Supplementary Table S2)."]
    assert context.citing(None, sents) == []


def test_methods_sentences_come_from_the_methods_section_when_it_has_one():
    from ingestion_workflow.services.table_audit import context

    text = ("Abstract\nThe left hand was faster.\n2. Materials and methods\nSubjects were "
            "right-handed. Seeds were placed in the left amygdala. Scans lasted 8 minutes.\n"
            "3. Results\nIpsilateral cerebellum was active.\n")
    assert context.methods(text) == [
        "Subjects were right-handed.", "Seeds were placed in the left amygdala."]
    assert context.methods("Subjects tapped with the right hand. Nothing else.") == [
        "Subjects tapped with the right hand."]


def test_the_record_s_analyses_of_a_table_by_local_id_else_by_label():
    from ingestion_workflow.services.table_audit import context

    by_id = context.record_analyses(REGION["records"]["zbmalruzivdm"], "s1-table-3", "3")
    assert len(by_id) == 8 and all(" | " in line for line in by_id)
    # ACE table "1": the record's analyses are tied to its table "Table 1", not by local id.
    by_label = context.record_analyses(REGION["records"]["zdrdt4rgilue"], "1", "1")
    assert len(by_label) == 6 and by_label[0].startswith("Primary motor cortex (BA 4) | ")
    assert context.record_analyses(None, "1", "1") == []
    assert context.record_analyses(REGION["records"]["zdrdt4rgilue"], "9", None) == []


def test_only_an_item_with_context_gets_the_context_module():
    from ingestion_workflow.services.table_audit import context

    item = dict(next(i for i in ITEMS if i["source"] == "elsevier"))
    plain, mods = prompt.system_prompt(item)
    block = context.user_context(["See Table 2."], [], [])
    item["context"] = block
    system, with_mods = prompt.system_prompt(item)
    assert with_mods == [*mods, "CONTEXT"] and context.MODULE in system
    assert system.endswith(prompt.PROCEDURE) and plain.endswith(prompt.PROCEDURE)
    user = prompt.user_message(item)
    assert user.index("- See Table 2.") < user.index("table_serialised:")
    assert "(none found)" in user


# --- The auditor's servers: several LS6 jobs, each dropped before it ends ----------------------

class _Engine:
    """Stands in for one vLLM engine's OpenAI client: answers, or has gone away."""

    max_retries = 2

    def __init__(self, base, up=True):
        import types

        self.base, self.up, self.asked = base, up, 0
        self.chat = types.SimpleNamespace(completions=types.SimpleNamespace(create=self._create))
        self.models = types.SimpleNamespace(list=self._list)

    def with_options(self, **_):
        return self

    def _create(self, **request):
        import types

        import httpx
        import openai

        self.asked += 1
        self.models_asked = getattr(self, "models_asked", []) + [request.get("model")]
        self.formats = getattr(self, "formats", []) + [request.get("response_format")]
        if not self.up:
            raise openai.APIConnectionError(request=httpx.Request("POST", self.base))
        message = types.SimpleNamespace(content='{"verdict": "unchanged"}')
        return types.SimpleNamespace(
            choices=[types.SimpleNamespace(message=message, finish_reason="stop")],
            usage=types.SimpleNamespace(completion_tokens=10))

    def _list(self):
        import types

        if not self.up:
            raise ConnectionError(self.base)
        return types.SimpleNamespace(data=[types.SimpleNamespace(id="qwen4-audit")])


def _servers(tmp_path, rows, **kw):
    import os
    import time

    from ingestion_workflow.config import Settings
    from ingestion_workflow.services.table_audit.client import AuditClient

    path = tmp_path / "servers.txt"

    def write(rows):
        path.write_text("".join(f"{base} {time.time() + minutes * 60:.0f}\n"
                                for base, minutes in rows))
        os.utime(path, ns=(time.time_ns(), time.time_ns()))

    write(rows)
    client = AuditClient(Settings(audit_model="qwen4-audit", audit_servers_file=path, **kw))
    engines = {}
    client._client = lambda base: engines.setdefault(base, _Engine(base))
    return client, engines, write


def test_an_engine_whose_job_ends_within_the_margin_gets_no_new_request(tmp_path):
    client, engines, write = _servers(tmp_path, [("http://localhost:28500/v1", 10),
                                                 ("http://localhost:28510/v1", 600)])
    for _ in range(4):
        client.ask("system", "user")
    assert {b: e.asked for b, e in engines.items()} == {"http://localhost:28510/v1": 4}
    # A job that starts mid-run joins it when the runner rewrites the file.
    write([("http://localhost:28510/v1", 600), ("http://localhost:28520/v1", 1440)])
    for _ in range(4):
        client.ask("system", "user")
    assert engines["http://localhost:28520/v1"].asked == 2


def test_an_engine_that_stops_answering_is_dropped_and_the_next_takes_its_request(tmp_path):
    from ingestion_workflow.clients.model_server import ModelUnavailable

    client, engines, _ = _servers(tmp_path, [("http://localhost:28500/v1", 600),
                                             ("http://localhost:28510/v1", 600)])
    engines["http://localhost:28500/v1"] = _Engine("http://localhost:28500/v1", up=False)
    for _ in range(3):
        assert client.ask("system", "user").finish == "stop"
    assert engines["http://localhost:28500/v1"].asked == 1
    assert client.live() == ["http://localhost:28510/v1"]
    engines["http://localhost:28510/v1"].up = False
    with pytest.raises(ModelUnavailable, match="no qwen4-audit engine left with 15 minutes"):
        client.ask("system", "user")


def test_a_guest_engine_is_asked_by_the_name_it_serves_with_its_own_key(tmp_path):
    """The contrast agent's LS6 job serves the auditor's weights (Tech2wild W4A16 @ ee8dacf4) as
    qwen4-agent behind an API key (2026-12-09): its line names both, and only its requests use
    them."""
    import time

    from ingestion_workflow.config import Settings
    from ingestion_workflow.services.table_audit.client import AuditClient

    key = tmp_path / "guest.key"
    key.write_text("s3cret\n")
    path = tmp_path / "servers.txt"
    end = time.time() + 600 * 60
    path.write_text(f"http://localhost:28500/v1 {end:.0f}\n"
                    f"http://localhost:28700/v1 {end:.0f} qwen4-agent {key}\n")
    client = AuditClient(Settings(audit_model="qwen4-audit", audit_servers_file=path))
    assert client.live() == ["http://localhost:28500/v1", "http://localhost:28700/v1"]
    assert client._client("http://localhost:28700/v1").api_key == "s3cret"
    assert client._client("http://localhost:28500/v1").api_key == "none"
    engines = {}
    client._client = lambda base: engines.setdefault(base, _Engine(base))
    for _ in range(4):
        client.ask("system", "user")
    assert engines["http://localhost:28700/v1"].models_asked == ["qwen4-agent"] * 2
    assert engines["http://localhost:28500/v1"].models_asked == ["qwen4-audit"] * 2
    # What the reply is keyed and recorded under stays the auditor's name.
    assert client.request("system", "user")["model"] == "qwen4-audit"


def test_the_audit_s_replies_are_held_to_the_reply_schema_outside_the_request_key(tmp_path):
    """7 of the first 11,900 tables of the nspond re-audit came back "fixed" with no answer
    object (2026-12-12): the table audit's requests carry the reply schema, the prose audit's do
    not, and neither request (what a reply is keyed by) changes."""
    from ingestion_workflow.config import Settings
    from ingestion_workflow.pipeline.stages.audit import AuditStage
    from ingestion_workflow.services.table_audit.client import REPLY_SCHEMA, AuditClient

    base = "http://localhost:28500/v1"
    settings = Settings(audit_model="qwen4-audit", audit_api_base=base)
    table, plain = AuditStage(settings).client(), AuditClient(settings)
    engine = _Engine(base)
    for client in (table, plain):
        client._client = lambda _: engine
        client.ask("system", "user")
    schema, none = engine.formats
    assert schema["json_schema"]["schema"] is REPLY_SCHEMA and schema["json_schema"]["strict"]
    assert none is None
    assert table.request("system", "user") == plain.request("system", "user")
    assert "response_format" not in table.request("system", "user")


def test_a_guest_s_cap_holds_this_process_to_its_requests_in_flight_there(tmp_path):
    import threading
    import time

    from ingestion_workflow.config import Settings
    from ingestion_workflow.services.table_audit.client import AuditClient

    key = tmp_path / "guest.key"
    key.write_text("s3cret")
    path = tmp_path / "servers.txt"
    path.write_text(f"http://localhost:28700/v1 {time.time() + 36000:.0f} qwen4-agent {key} 2\n")
    client = AuditClient(Settings(audit_model="qwen4-audit", audit_servers_file=path))
    engine = _Engine("http://localhost:28700/v1")
    inside, most, lock = [0], [0], threading.Lock()
    answer = engine._create

    def slow(**request):
        with lock:
            inside[0] += 1
            most[0] = max(most[0], inside[0])
        time.sleep(0.05)
        with lock:
            inside[0] -= 1
        return answer(**request)

    engine.chat.completions.create = slow
    client._client = lambda base: engine
    workers = [threading.Thread(target=client.ask, args=("system", "user")) for _ in range(6)]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    assert (engine.asked, most[0]) == (6, 2)

def test_a_request_goes_to_the_engine_with_fewest_in_flight(tmp_path):
    """Taken in turn, a slow engine got every other request and queued them while the other
    sat idle (2026-12-10: 93 waiting on one small-node engine, 7 free slots on another)."""
    import threading
    import time

    slow, fast = "http://localhost:28500/v1", "http://localhost:28510/v1"
    client, engines, _ = _servers(tmp_path, [(slow, 600), (fast, 600)])
    release = threading.Event()
    stuck = _Engine(slow)
    answer = stuck._create
    entered = [0]

    def hang(**request):
        entered[0] += 1
        release.wait(5)
        return answer(**request)

    stuck.chat.completions.create = hang
    engines[slow] = stuck

    def reached():
        return entered[0] + (engines[fast].asked if fast in engines else 0)

    workers = []
    for i in range(5):
        w = threading.Thread(target=client.ask, args=("system", "user"))
        w.start()
        workers.append(w)
        deadline = time.time() + 5  # one request at a time: this one has reached an engine
        while reached() <= i and time.time() < deadline:
            time.sleep(0.01)
    release.set()
    for w in workers:
        w.join()
    assert (stuck.asked, engines[fast].asked) == (1, 4)
    assert client._busy == {slow: 0, fast: 0}


def test_with_no_engine_left_to_run_the_stage_stops(tmp_path):
    from ingestion_workflow.clients.model_server import ModelUnavailable

    client, engines, _ = _servers(tmp_path, [("http://localhost:28500/v1", 14)])
    with pytest.raises(ModelUnavailable, match="15 minutes"):
        client.ask("system", "user")
    assert not engines


# --- The fallback through codex exec ------------------------------------------------------------
#
# `codex_events_fixed.jsonl` is codex-cli 0.161.0's `exec --json` stream for gpt-6-luna on beast's
# codex login account (2026-12-08), asked about mj2uliejecmb s1-table-010, a table Qwen4 ran out
# of room on in the pilot. `codex_events_refused.jsonl` is codex 0.144.3's answer for the same
# model on that account: not in its catalog.

DATA = Path(__file__).parents[1] / "data" / "table_audit"


def _codex(tmp_path, stream, monkeypatch):
    """A codex that lists two of the tools and replays `stream` for `exec`, noting its call."""
    from ingestion_workflow.config import Settings
    from ingestion_workflow.services.table_audit.client import CodexFallbackClient

    binary = tmp_path / "codex"
    binary.write_text(
        "#!/bin/sh\n"
        'if [ "$1" = features ]; then printf "shell_tool  stable  true\\nplugins  beta  false\\n"; '
        "exit 0; fi\n"
        f'printf "%s\\n" "$@" > {tmp_path}/args; cat > {tmp_path}/stdin; env > {tmp_path}/env\n'
        f'cp "$(sed -n "s/^model_instructions_file=//p" {tmp_path}/args | tr -d \'"\')" '
        f"{tmp_path}/instructions\n"
        f"cat {DATA / stream}\n")
    binary.chmod(0o755)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-not-sent")
    return CodexFallbackClient(Settings(
        audit_model="qwen4-audit", audit_fallback_model="@psyc-aid338-ope-333f18/gpt-6-luna",
        audit_fallback_route="codex", audit_codex_binary=str(binary)))


def test_codex_asks_luna_with_the_audit_prompt_and_its_schema(tmp_path, monkeypatch):
    client = _codex(tmp_path, "codex_events_fixed.jsonl", monkeypatch)
    got = client.ask("SYSTEM PROMPT", "USER MESSAGE")
    obj = reply.final_object(got.content)
    assert obj["verdict"] == "fixed" and got.completion_tokens == 1346 and got.finish == "stop"
    args = (tmp_path / "args").read_text().splitlines()
    assert args[:2] == ["exec", "--json"] and args[args.index("-m") + 1] == "gpt-6-luna"
    assert "--output-schema" in args and args[-1] == "-"
    # Only the tools this codex lists are named, so an unknown name never fails the call.
    disabled = [args[i + 1] for i, a in enumerate(args) if a == "--disable"]
    assert disabled == ["plugins", "shell_tool"]
    assert (tmp_path / "stdin").read_text() == "USER MESSAGE"
    assert (tmp_path / "instructions").read_text() == "SYSTEM PROMPT"
    assert "OPENAI_API_KEY" not in (tmp_path / "env").read_text()  # the login account is billed


def test_a_model_the_codex_account_does_not_offer_is_asked_once_per_run(tmp_path, monkeypatch):
    from ingestion_workflow.services.table_audit.client import FallbackUnavailable

    client = _codex(tmp_path, "codex_events_refused.jsonl", monkeypatch)
    with pytest.raises(FallbackUnavailable, match="not supported when using Codex"):
        client.ask("SYSTEM PROMPT", "USER MESSAGE")
    (tmp_path / "args").unlink()
    with pytest.raises(FallbackUnavailable, match="not supported"):
        client.ask("SYSTEM PROMPT", "USER MESSAGE")
    assert not (tmp_path / "args").exists()


def test_the_stage_takes_the_fallback_route_its_settings_name(tmp_path):
    from ingestion_workflow.config import Settings
    from ingestion_workflow.pipeline.stages.audit import AuditStage
    from ingestion_workflow.services.table_audit.client import CodexFallbackClient, FallbackClient

    base = dict(audit_model="qwen4-audit", audit_fallback_model="@p/gpt-6-luna")
    assert isinstance(AuditStage(Settings(**base)).fallback(), CodexFallbackClient)
    portkey = AuditStage(Settings(**base, audit_fallback_route="portkey"))
    assert isinstance(portkey.fallback(), FallbackClient)
    codex, gateway = AuditStage(Settings(**base)), portkey
    assert codex.fingerprint_for(_Parent()) != gateway.fingerprint_for(_Parent())


class _Parent:
    fingerprint = "an-1"
    summary = None
    status = Status.OK
    error = None


# Tables nu-v24 left empty (production catalog, 2026-12-09): four that print MNI or Talairach
# peaks (one under packed "(x, y, z)" cells, one nu's answer to which could not be read), and six
# whose numbers only look like coordinates: head motion and acceleration under x/y/z, a
# meta-analysis's study list with Foci counts, Brodmann area lists, tonalness, correlations.
# Then seven the audit passed over in CogSynth papers (2026-12-11): four coordinate tables whose
# axes the bake-off's parser missed (a spanned "Talairach Coordinates" naming no axes, a
# "Coordinates" over "(X, Y, Z)", unmarked x | y | z rows, axis cells spanning two columns),
# one whose caption names no coordinates (za2ruew2gtou: read as an unreadable answer instead),
# and two of voxel counts and BOLD percentages.
EMPTY_TABLES = json.loads((Path(__file__).parents[1] / "data" / "table_audit"
                           / "empty_tables.json").read_text())


@pytest.mark.parametrize("row", EMPTY_TABLES, ids=[f"{r['article_id']}-{r['table_id']}"
                                                   for r in EMPTY_TABLES])
def test_an_empty_table_is_read_only_when_it_looks_like_a_coordinate_table(row):
    from ingestion_workflow.services.table_audit import context

    looks = context.coordinate_table(row["table_serialised"], row["caption"], row["footer"])
    assert looks is row["coordinate_table"]


# Tables nu-v24 left empty that print null results (reprocess-20261208/check/nocoord-qwen, rows
# Qwen3.8 read as reporting null results), serialised as the audit reads them: each also reports
# results without coordinates, so none reports only null results. The last is written here.
RESULTS_AND_NONE = {
    "rziduqciuj4d-html-table-21": (
        "# | #Cluster size | #Maximum t-value | #Maximum P-value | #Cluster P-value | "
        "#Anatomical regions\n<6:Males\nCAG | 104 | 3.82 | 0.0001 | 0.0002 | "
        "Supp_Motor_Area_L (102) Frontal_Sup_Medial_L (2)\nLeft 2D:4D | <5:None\n"
        "Right 2D:4D | <5:None\n<6:Females\nCAG | 139 | 4.80 | <0.0001 | <0.0001 | "
        "Temporal_Inf_R (113) Fusiform_R (19) Temporal_Mid_R (7)\nLeft 2D:4D | <5:None\n"
        "Right 2D:4D | <5:None",
        "Table 6 Positive associations between testosterone exposure and local GM volumes within "
        "regions where males are greater than females"),
    "gtednsfeb5pn-t2": (
        " |  |  | <2:P\nSeed | Locus Region | Peak T | Uncorrected | FDR corrected\n"
        "R. IFG | L. PHG | 4.39 | 0.0000 | 0.0033\n | L. Amygdala | 3.89 | 0.0002 | 0.0100\n"
        "L. IFG | <2:None | - | -",
        "Group Differences in ROI-to-ROI functional connectivity (PSU<CON)"),
    "my7c74skn4bn-jnr25069-tbl-0004": (
        "#Seed ROI | #Connected region | #t-value | #p-value\n<4:Early stage > Late stage\n"
        "None |  |  | \n<4:Early stage < Late stage\nL-BA4 | L-BA29 | -2.184 | .039",
        "Differences of FC between motor cortex (BA4, BA6) and cingulate cortex (BA29, BA30)"),
}
NULL_ONLY = (
    "#Contrast | #Region | #x | #y | #z | #T\n<6:Patients\n"
    "Patients > Controls | <5:No significant clusters\nControls > Patients | <5:None",
    "Regions of activation (MNI coordinates)")


@pytest.mark.parametrize("key", sorted(RESULTS_AND_NONE))
def test_a_table_with_result_rows_beside_its_null_rows_does_not_report_only_null_results(key):
    from ingestion_workflow.services.table_audit import context

    table, caption = RESULTS_AND_NONE[key]
    assert not context.null_only(table, caption, "")


def test_a_table_whose_rows_are_all_null_markers_reports_only_null_results():
    from ingestion_workflow.services.table_audit import context

    table, caption = NULL_ONLY
    assert context.null_only(table, caption, "")
    # Not an imaging result table: a demographics table of "none" rows.
    assert not context.null_only("#Characteristic | #Patients\nMedication | none\n"
                                 "Comorbidity | none", "Demographics", "")
    # A row of numbers makes it a result table, coordinates or not.
    assert not context.null_only(table + "\nAge | 34 | 12", caption, "")


@pytest.mark.parametrize("name, printed", [
    ("Patients > Controls", True), ("patients>controls", True),
    ("Patients: Controls > Patients", True),  # banner joined to its row label
    ("Patients > Healthy volunteers", False), ("None", False), ("n.s.", False), ("", False),
])
def test_a_null_analysis_is_named_as_the_table_prints_it(name, printed):
    from ingestion_workflow.services.table_audit import context

    assert context.printed_name(name, *NULL_ONLY) is printed


def test_only_an_empty_null_only_item_gets_the_null_only_module_in_place_of_the_empty_one():
    from ingestion_workflow.services.table_audit import context

    item = {"title": "", "caption": NULL_ONLY[1], "footer": "", "table_serialised": NULL_ONLY[0],
            "candidate": '{"space": null, "analyses": []}', "source": "elsevier",
            "table_id": "t1"}
    plain, mods = prompt.system_prompt(item)
    empty, empty_mods = prompt.system_prompt({**item, "empty": "no coordinates"})
    null, null_mods = prompt.system_prompt({**item, "empty": "no coordinates",
                                            "null_only": True})
    assert empty_mods == [*mods, "EMPTY"] and null_mods == [*mods, "NULL_ONLY"]
    assert context.NULL_ONLY_MODULE in null and context.EMPTY_MODULE not in null
    assert context.EMPTY_MODULE in empty and context.NULL_ONLY_MODULE not in empty
    # "null_only" alone (a table with analyses) changes nothing.
    assert prompt.system_prompt({**item, "null_only": True}) == (plain, mods)


@pytest.mark.parametrize("names, short", [
    (["A", "B"], True), (["(a)", "Patients > Controls"], True), (["[c]"], True), (["2"], True),
    (["05)"], True), (["II"], True), (["P1"], True), (["60%"], True), (["45°"], True),
    (["Patients > Controls"], False), (["Left", "Right"], False), (["L", "R"], False),
    (["(L)", "R."], False), (["[R]"], False), (["Cluster 1"], False), (["A — regions correlating positively"], False), ([""], False),
])
def test_an_analysis_named_by_a_bare_label_is_short_named(names, short):
    from ingestion_workflow.services.table_audit import context

    cand = json.dumps({"space": "MNI", "analyses": [{"name": n, "points": [[1, 2, 3, None, None, None]]}
                                                    for n in names]})
    assert context.short_named(cand) is short


def test_a_bare_label_on_an_analysis_without_points_is_not_short_named():
    from ingestion_workflow.services.table_audit import context

    assert not context.short_named(json.dumps({"analyses": [{"name": "A", "points": []}]}))


def test_only_a_short_named_item_gets_the_bare_label_module():
    from ingestion_workflow.services.table_audit import context

    item = {"title": "", "caption": "(A) positively and (B) negatively correlated regions",
            "footer": "", "table_serialised": "#Region | x | y | z\nInsula | 1 | 2 | 3",
            "candidate": '{"space": null, "analyses": []}', "source": "elsevier", "table_id": "t1"}
    plain, mods = prompt.system_prompt(item)
    short, short_mods = prompt.system_prompt({**item, "short_named": True})
    assert short_mods == [*mods, "SHORT_NAME"]
    assert context.SHORT_NAME_MODULE in short and context.SHORT_NAME_MODULE not in plain
    assert short.endswith(prompt.PROCEDURE)


def test_a_table_states_the_points_under_named_axes_and_in_packed_cells():
    from ingestion_workflow.services.table_audit.table import parse

    # qxo62jp67h4b sheet 6 (decimal MNI under x | y | z) and jjmbo5oyh6kk table 1 (a centroid
    # column of packed triples), 2026-12-11: fills of both were refused as off the columns.
    table = ("#x | #y | #z | #Centroid (linear)\n"
             "20.4919825034 | -32.4229334996 | -20.9197695872 | -58,-18,14 (3.29)")
    assert parse(table).stated == {(20.5, -32.4, -20.9), (-58.0, -18.0, 14.0)}
