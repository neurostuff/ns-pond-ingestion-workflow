"""cluster/job.py, the script one shard runs on a cluster node: the adapter merge, the vLLM
command it starts, a rerun's resume, and how a request's failure is recorded.

The job is standard library only and runs where ns-pond is not installed, so these tests
drive it with real processes and a local HTTP server in place of the cluster's: the
machine's train python is this one, running a stand-in merge script.
"""

from __future__ import annotations

import hashlib
import json
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from nspond_offload.cluster import job

ADAPTER = b"adapter weights"
ADAPTER_SHA = hashlib.sha256(ADAPTER).hexdigest()
#: A merge script that records its arguments in the merged directory, or fails with
#: MERGE_FAILS's code.
MERGE = """import json, os, sys
code = int(os.environ.get("MERGE_FAILS", "0"))
if code:
    sys.exit(code)
os.makedirs(sys.argv[3], exist_ok=True)
open(os.path.join(sys.argv[3], "args.json"), "w").write(json.dumps(sys.argv[1:]))
"""


@pytest.fixture
def node(tmp_path, monkeypatch):
    """An adapter on the node and the cluster.json `ingest offload push` writes for it."""
    monkeypatch.setattr(job.shutil, "which", lambda name: None)   # no numactl here
    adapter = tmp_path / "adapters" / "rev"
    adapter.mkdir(parents=True)
    (adapter / "adapter_model.safetensors").write_bytes(ADAPTER)
    (tmp_path / "merge.py").write_text(MERGE)
    cluster = {"adapter_dir": str(adapter), "merged_dir": str(tmp_path / "merged" / "rev"),
               "base_dir": str(tmp_path / "base"), "train_python": sys.executable,
               "merge_script": str(tmp_path / "merge.py")}
    return cluster, {"adapter_sha256": ADAPTER_SHA}


def test_an_adapter_is_merged_once_and_marked_with_its_sha256(node, monkeypatch):
    cluster, spec = node
    merged = job.merged_model(cluster, spec)

    assert str(merged) == cluster["merged_dir"]
    assert json.loads((merged / "args.json").read_text()) == [
        cluster["base_dir"], cluster["adapter_dir"], cluster["merged_dir"], "cpu"]
    assert (merged / ".ok").read_text() == ADAPTER_SHA
    assert not merged.with_name("rev.lock").exists()
    monkeypatch.setenv("MERGE_FAILS", "1")   # a second shard does not merge again
    assert job.merged_model(cluster, spec) == merged


def test_an_adapter_whose_sha256_differs_from_the_bundles_is_not_merged(node):
    cluster, spec = node
    with pytest.raises(SystemExit, match=f"sha256 {ADAPTER_SHA}, the bundle names wrong"):
        job.merged_model(cluster, {"adapter_sha256": "wrong"})


def test_a_failed_merge_stops_the_shard_and_releases_the_lock(node, monkeypatch):
    cluster, spec = node
    monkeypatch.setenv("MERGE_FAILS", "3")
    with pytest.raises(SystemExit, match="merge failed rc=3"):
        job.merged_model(cluster, spec)
    merged = job.Path(cluster["merged_dir"])
    assert not (merged / ".ok").exists() and not merged.with_name("rev.lock").exists()


def test_a_shard_waits_for_another_shards_merge_of_the_same_adapter(node, monkeypatch):
    cluster, spec = node
    merged = job.Path(cluster["merged_dir"])
    merged.with_name("rev.lock").mkdir(parents=True)
    merged.mkdir()

    def the_other_shard_finishes(_seconds):
        (merged / ".ok").write_text(ADAPTER_SHA)

    monkeypatch.setattr(job.time, "sleep", the_other_shard_finishes)
    assert job.merged_model(cluster, spec) == merged
    assert not (merged / "args.json").exists()


def test_a_shard_stops_waiting_for_a_merge_that_never_finishes(node, monkeypatch):
    cluster, spec = node
    job.Path(cluster["merged_dir"]).with_name("rev.lock").mkdir(parents=True)
    monkeypatch.setattr(job, "MERGE_WAIT_S", 0)
    with pytest.raises(SystemExit, match="remove the lock if its job died"):
        job.merged_model(cluster, spec)


def test_merged_weights_are_used_only_when_their_index_matches_the_bundle(tmp_path):
    merged = tmp_path / "weights"
    merged.mkdir()
    (merged / "model.safetensors.index.json").write_text("{}")
    cluster = {"merged_dir": str(merged), "adapter_dir": str(tmp_path / "none")}
    index = hashlib.sha256(b"{}").hexdigest()

    assert job.merged_model(cluster, {"weights": "w", "weights_sha256": index}) == merged
    with pytest.raises(SystemExit, match="the bundle names other"):
        job.merged_model(cluster, {"weights": "w", "weights_sha256": "other"})


def _bundle(tmp_path, *, tp=1, rows=(), vllm_args=()):
    """A pushed bundle whose spec names merged weights."""
    root, weights = tmp_path / "bundle", tmp_path / "weights"
    (root / "inputs").mkdir(parents=True)
    weights.mkdir()
    (weights / "model.safetensors.index.json").write_text("{}")
    (weights / "model-00001.safetensors").write_bytes(b"shard")
    serve = {"tp": tp, "max_len": 4096, "gpu_mem": 0.9, "workers": 2,
             "vllm_args": list(vllm_args), "response_format": "json_object"}
    spec = {"weights": str(weights), "weights_sha256": hashlib.sha256(b"{}").hexdigest(),
            "serve": serve}
    (root / "bundle.json").write_text(json.dumps({"spec": spec}))
    (root / "cluster.json").write_text(json.dumps({"merged_dir": str(weights),
                                                   "adapter_dir": str(tmp_path / "none")}))
    (root / "inputs" / "s000.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows))
    return root, weights


def _main(monkeypatch, root, *, served=True):
    """job.main on shard s000 with vLLM's start and the requests stood in for: what it
    started, what it ran, and what it stopped."""
    seen = {}

    def start(cmd, env, port, log_stem, cache):
        seen.update(cmd=cmd, port=port, log_stem=log_stem, cache=cache)
        cache.mkdir(parents=True)
        return "server" if served else None

    monkeypatch.setattr(job, "start_with_retry", start)
    monkeypatch.setattr(job, "run", lambda *args: seen.update(ran=args))
    monkeypatch.setattr(job, "stop", lambda srv: seen.update(stopped=srv))
    monkeypatch.setattr(job.sys, "argv", ["job.py", str(root), "s000"])
    monkeypatch.setenv("SLURM_LOCALID", "2")
    monkeypatch.setenv("SLURM_JOB_ID", "1172207")
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    return seen


def test_the_job_serves_the_merged_model_as_the_spec_says_then_stops_it(tmp_path, monkeypatch):
    root, weights = _bundle(tmp_path, tp=2, vllm_args=["--enforce-eager"])
    seen = _main(monkeypatch, root)

    job.main()

    cmd = seen["cmd"]
    assert cmd[0] == str(job.Path(sys.executable).parent / "vllm")
    assert cmd[1:3] == ["serve", str(weights)]
    def flag(name):
        return cmd[cmd.index(name) + 1]

    assert flag("--port") == "8393" and seen["port"] == 8393   # 8391 + SLURM_LOCALID
    assert [flag(f) for f in ("--max-model-len", "--gpu-memory-utilization", "--max-num-seqs",
                              "--tensor-parallel-size")] == ["4096", "0.9", "2", "2"]
    assert "--language-model-only" in cmd
    assert cmd[-1] == "--enforce-eager"   # the spec's own vLLM arguments come last
    assert seen["log_stem"] == root / "logs" / "vllm-s000-1172207"
    assert seen["ran"] == (root, "s000", "http://127.0.0.1:8393/v1/chat/completions")
    assert seen["stopped"] == "server"
    assert not seen["cache"].exists()   # the node's caches go with the job


def test_a_job_whose_server_never_starts_stops_and_leaves_no_caches(tmp_path, monkeypatch):
    root, _ = _bundle(tmp_path)
    seen = _main(monkeypatch, root, served=False)

    with pytest.raises(SystemExit, match="vllm did not start"):
        job.main()
    assert "ran" not in seen and "stopped" not in seen
    assert not seen["cache"].exists()


def test_a_job_given_fewer_gpus_than_its_tensor_parallelism_stops_first(tmp_path, monkeypatch):
    root, _ = _bundle(tmp_path, tp=2)
    seen = _main(monkeypatch, root)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")

    with pytest.raises(SystemExit, match="tp 2 needs 2 GPUs; CUDA_VISIBLE_DEVICES='0'"):
        job.main()
    assert "cmd" not in seen


class _Model(BaseHTTPRequestHandler):
    """A chat endpoint answering each request with `answers[content]`: (status, body)."""

    answers: dict = {}
    asked: list = []

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        content = body["messages"][0]["content"]
        type(self).asked.append(content)
        status, out = type(self).answers[content]
        out = out.encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *args):
        pass


def _answer(content):
    choice = {"finish_reason": "stop", "message": {"content": content}}
    return 200, json.dumps({"choices": [choice],
                            "usage": {"prompt_tokens": 3, "completion_tokens": 4}})


@pytest.fixture
def model():
    _Model.answers, _Model.asked = {}, []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Model)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield _Model, f"http://127.0.0.1:{server.server_port}/v1/chat/completions"
    server.shutdown()


def _row(name, tokens=10):
    return {"article_id": name, "key": f"{name}-k", "text_sha256": "t", "content": name,
            "max_tokens": 64, "chat_template_kwargs": {}, "n_input_tokens": tokens,
            "response_schema": None, "retry_schema": None}


def test_a_rerun_keeps_the_answered_rows_and_asks_the_rest_again(tmp_path, model):
    server, url = model
    rows = [_row("a"), _row("b"), _row("c", tokens=99)]
    root, _ = _bundle(tmp_path, rows=rows)
    (root / "results").mkdir()
    answered = {"article_id": "a", "key": "a-k", "finish_reason": "stop", "prediction": {"a": 1}}
    failed = {"article_id": "b", "key": "b-k", "finish_reason": None, "error": "exc: reset"}
    (root / "results" / "s000.jsonl").write_text(
        json.dumps(answered) + "\n" + json.dumps(failed) + "\n")
    server.answers = {"b": _answer('{"b": 2}'), "c": _answer('{"c": 3}')}

    job.run(root, "s000", url)

    assert sorted(server.asked) == ["b", "c"]
    written = (root / "results" / "s000.jsonl").read_text()
    results = [json.loads(line) for line in written.splitlines()]
    assert results[0] == answered
    assert {r["key"]: r["prediction"] for r in results[1:]} == {"b-k": {"b": 2}, "c-k": {"c": 3}}
    assert all(r["attempts"] == 1 and r["completion_tokens"] == 4 for r in results[1:])


def test_a_request_the_server_refuses_records_its_status_and_body(model):
    server, url = model
    server.answers = {"x": (500, "engine dead")}
    res = {}
    job.ask(url, job.request_body(_row("x"), {}), res)
    assert res["error"] == "http 500: engine dead" and res["prediction"] is None


def test_an_answer_that_is_not_json_is_recorded_as_such(model):
    server, url = model
    server.answers = {"x": _answer("not json")}
    res = {}
    job.ask(url, job.request_body(_row("x"), {}), res)
    assert res["content"] == "not json" and res["error"].startswith("invalid_json: ")
    assert job.not_json(res)


def test_a_request_that_cannot_reach_the_server_records_why(tmp_path):
    import socket

    with socket.socket() as s:   # a port nothing listens on
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    res = {}
    job.ask(f"http://127.0.0.1:{port}/v1/chat/completions", job.request_body(_row("x"), {}), res)
    assert res["error"].startswith("exc: ") and res["finish_reason"] is None


#: A stand-in for `vllm serve`: it records the caches it was given and that they started
#: empty, dies on its first start as the 11-26 shards did, and on the next one serves
#: /v1/models from `serve_dir` on the port it is given.
FLAKY_SERVER = """#!/bin/sh
for var in VLLM_CACHE_ROOT TRITON_CACHE_DIR TORCHINDUCTOR_CACHE_DIR FLASHINFER_WORKSPACE_BASE; do
  eval dir=\\$$var
  echo "$var=$dir $(ls -A "$dir" | wc -l)" >> "$CALLS"
  touch "$dir/written"
done
echo start >> "$CALLS"
if [ ! -e "$CALLS.failed" ] || [ -n "$ALWAYS_FAIL" ]; then
  touch "$CALLS.failed"; echo "OSError: [Errno 116] Stale file handle"; exit 1
fi
exec python3 -m http.server "$1" --bind 127.0.0.1 --directory "$SERVE_DIR"
"""


@pytest.fixture
def flaky_server(tmp_path, monkeypatch):
    import socket
    import time

    script = tmp_path / "vllm"
    script.write_text(FLAKY_SERVER)
    script.chmod(0o755)
    (tmp_path / "serve" / "v1").mkdir(parents=True)
    (tmp_path / "serve" / "v1" / "models").write_text("{}")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    sleep = time.sleep
    monkeypatch.setattr(job.time, "sleep", lambda _s: sleep(0.2))
    env = {"PATH": "/usr/bin:/bin", "CALLS": str(tmp_path / "calls"),
           "SERVE_DIR": str(tmp_path / "serve")}
    return job, [str(script), str(port)], env, port, tmp_path


def test_a_server_that_fails_to_start_is_started_again_from_empty_caches(flaky_server):
    job, cmd, env, port, tmp = flaky_server
    srv = job.start_with_retry(cmd, env, port, tmp / "logs-vllm-s011-1172207", tmp / "cache")
    try:
        assert srv is not None and srv.poll() is None
    finally:
        job.stop(srv)
    assert srv.poll() is not None
    calls = (tmp / "calls").read_text().split("start\n")[:-1]
    assert len(calls) == 2
    for call in calls:   # every cache under the job's own directory, and empty at each start
        given = dict(line.split("=") for line in call.splitlines())
        assert set(given) == set(job.CACHE_DIRS)
        assert all(v == f"{tmp / 'cache' / job.CACHE_DIRS[k]} 0" for k, v in given.items())
    assert "Stale file handle" in (tmp / "logs-vllm-s011-1172207.log").read_text()
    assert (tmp / "logs-vllm-s011-1172207-try2.log").exists()


def test_a_server_that_never_starts_gives_up_after_its_attempts(flaky_server, capsys):
    job, cmd, env, port, tmp = flaky_server
    env["ALWAYS_FAIL"] = "1"
    assert job.start_with_retry(cmd, env, port, tmp / "vllm-s000-1", tmp / "cache") is None
    assert (tmp / "calls").read_text().count("start\n") == job.SERVE_ATTEMPTS
    assert "vllm did not start (attempt 2 of 2)" in capsys.readouterr().out
