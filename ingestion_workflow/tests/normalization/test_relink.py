"""normalize's `relink` on a real record: lvxjjjen5yyi (data/relink/), a 27B record made against
a parse that was revised before normalize. `record.json` is the record as the model wrote it,
trimmed to its links, with the keys of the parse it read; `coordinate_parse.json` the current
parse's keys and roles; `upload_revisions.json` the upload's `revisions` (each step's old key ->
new keys map)."""
import json
from pathlib import Path

from ingestion_workflow.catalog import Artifact, Status
from ingestion_workflow.services import normalize_assign as na
from pondie.formats import record_links

DATA = Path(__file__).parent / "data" / "relink"
HELD = json.loads((DATA / "record.json").read_text())
PARSE = json.loads((DATA / "coordinate_parse.json").read_text())
REVISIONS = json.loads((DATA / "upload_revisions.json").read_text())


def upload(revisions):
    return Artifact(article_id="lvxjjjen5yyi", stage="upload", source="", status=Status.OK,
                    summary={"revisions": revisions})


def test_revisions_compose_oldest_first():
    two = [{"map": {"analysis#0": ["analysis#1"]}},
           {"map": {"analysis#1": ["analysis#2", "analysis#3"]}}]
    assert na.revision_map(upload(two)) == {"analysis#0": ["analysis#2", "analysis#3"],
                                            "analysis#1": ["analysis#2", "analysis#3"]}
    assert na.revision_map(None) == {}


def test_a_record_made_against_an_earlier_parse_ends_on_the_current_keys():
    record = json.loads(json.dumps(HELD["record"]))
    key_map = na.revision_map(upload(REVISIONS))
    na.relink(record, PARSE, HELD["parse_keys"], key_map)
    current = {a["key"] for a in PARSE["analyses"]}
    assert {c["local_id"] for c in record["coordinate_sets"]} == current
    for analysis, old in zip(record["analyses"], HELD["record"]["analyses"]):
        was = old["source_table_analysis"]["value"]
        assert record_links.analysis_keys(analysis, record) == key_map[was]
    assert not any(record_links.OLD_LINK in a for a in record["analyses"])
