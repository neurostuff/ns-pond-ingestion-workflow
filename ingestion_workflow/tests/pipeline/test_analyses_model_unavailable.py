"""A model server that goes away under a running analyses stage stops the stage.

On 2026-12-08 the LS6 job serving nu-v24 ended under a running stage. The ssh forward
on beast kept accepting connections and closed each one without an answer, and the
SDK raised `APIConnectionError: Connection error.` for every article asked after,
16,764 of them. Each was recorded failed, which replaced its earlier OK analyses and
held it back a day.

The server here is a real one on localhost that does the same: it answers the first
article, then closes every connection without a response. Nothing in the client or
the stage is replaced.
"""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from ingestion_workflow.catalog import Catalog, Outcome, Status
from ingestion_workflow.config import Settings
from ingestion_workflow.models import DownloadSource, ExtractedContent, ExtractedTable
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.pipeline import Context
from ingestion_workflow.pipeline.scheduler import run_stages
from ingestion_workflow.pipeline.stages.analyses import AnalysesStage

TABLE = ("<table><tr><th>Region</th><th>x</th><th>y</th><th>z</th><th>t</th></tr>"
         "<tr><td>Left amygdala</td><td>-22</td><td>-4</td><td>-18</td><td>4.1</td></tr>"
         "</table>")
#: nu-v24's answer for TABLE, in the template's positional form.
ANSWER = {"space": "MNI", "analyses": [
    {"name": "faces > houses", "measure": None, "points": [[-22, -4, -18, "T", 4.1, None]]}]}


class GoesAway:
    """Answers `answers` chat requests, then closes every connection unanswered."""

    def __init__(self, answers: int = 1):
        self.asked: list = []
        stub = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def _gone(self):
                self.close_connection = True

            def do_GET(self):
                stub.asked.append(("GET", self.path))
                self._gone()

            def do_POST(self):
                self.rfile.read(int(self.headers["Content-Length"]))
                stub.asked.append(("POST", self.path))
                answered = sum(1 for m, p in stub.asked[:-1] if p.endswith("/chat/completions"))
                if not self.path.endswith("/chat/completions") or answered >= answers:
                    # /tokenize, which this server never served, and everything once gone.
                    return self._gone()
                data = json.dumps({
                    "id": "c", "object": "chat.completion", "created": 0, "model": "nu-v24",
                    "choices": [{"index": 0, "finish_reason": "stop", "message": {
                        "role": "assistant", "content": json.dumps(ANSWER)}}],
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_port}/v1"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


@pytest.fixture()
def env(tmp_path):
    gate = tmp_path / "gate.joblib"
    gate.write_bytes(b"a fitted gate")
    server = GoesAway()
    settings = Settings(
        data_root=tmp_path / "d", cache_root=tmp_path / "c", catalog_root=tmp_path / "k",
        coordinate_gate_path=gate, llm_api_key="k", llm_api_base=server.url,
        llm_model="nu-v24", llm_native_schema=True, llm_max_retries=1,
        # One at a time, so the first article is the one answered.
        n_llm_workers=1,
    )
    with Catalog.open(settings.catalog_root) as catalog:
        yield settings, catalog, server
    server.server.shutdown()


def _article(catalog, tmp_path, pmid, evidence, *, earlier=None):
    """An article whose triage passed its one table; `earlier`, an OK analyses
    artifact from a reading the plan no longer makes."""
    ref = catalog.register(Identifier(pmid=pmid), evidence)
    path = tmp_path / f"{pmid}.html"
    path.write_text(TABLE, encoding="utf-8")
    content = ExtractedContent(slug=pmid, source=DownloadSource.PUBGET, tables=[
        ExtractedTable(table_id="t1", raw_content_path=path, caption="Faces > houses",
                       footer="", contains_coordinates=True)])
    rows = [
        Outcome(ref.id, "extract", "pubget", Status.OK, f"ex-{pmid}", content.to_dict(),
                summary={"tables": 1}),
        Outcome(ref.id, "triage", "", Status.OK, f"tr-{pmid}",
                {"source": "pubget", "tables": [{"table_id": "t1", "passes": True}]},
                summary={"source": "pubget", "passed": 1, "passed_tables": ["t1"]}),
    ]
    if earlier:
        rows.append(Outcome(ref.id, "analyses", "", Status.OK, "an-earlier", earlier,
                            summary={"tables": 1, "coordinates": 1}))
    catalog.record(rows)
    return ref


def test_a_server_gone_mid_run_stops_the_stage_and_records_nothing_after(env, tmp_path, evidence):
    settings, catalog, server = env
    earlier = {"t1": {"earlier": "reading"}}
    answered = _article(catalog, tmp_path, "1", evidence)
    left = [_article(catalog, tmp_path, pmid, evidence, earlier=earlier) for pmid in ("2", "3")]
    refs = [answered, *left]

    report = run_stages(Context(settings, catalog), [AnalysesStage(settings)], refs)

    stage = report.for_stage("analyses")
    assert stage.stopped == (f"nu-v24 at {server.url} did not answer in 2 tries: "
                             "APIConnectionError: Connection error.")
    assert (stage.ok, stage.failed, stage.left_pending) == (1, 0, 2)
    ids = [ref.id for ref in refs]
    found = catalog.artifacts(ids, "analyses")
    # The article answered before the outage keeps its outcome.
    first = found[answered.id][""]
    assert first.status is Status.OK
    assert first.summary["coordinates"] == 1
    (point,) = catalog.payload(first)["t1"]["analyses"][0]["coordinates"]
    assert (point["x"], point["y"], point["z"], point["statistic_value"]) == (-22, -4, -18, 4.1)
    # The ones it did not answer keep their earlier analyses, and no failed attempt.
    for ref in left:
        kept = found[ref.id][""]
        assert (kept.status, kept.fingerprint) == (Status.OK, "an-earlier")
        assert catalog.payload(kept) == earlier
    assert catalog.attempt_counts(ids, "analyses", "") == {}
    # The second article was asked twice (the SDK's retry), then the model listing; the
    # third only had its prompt counted, and no chat was sent for it.
    chat, tokenize = ("POST", "/v1/chat/completions"), ("POST", "/tokenize")
    assert server.asked == [tokenize, chat,
                            tokenize, chat, chat, ("GET", "/v1/models"),
                            tokenize]
