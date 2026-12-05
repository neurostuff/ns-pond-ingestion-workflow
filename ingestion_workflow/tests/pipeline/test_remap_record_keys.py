"""The one-off remap of records to the current parse's keys, on the real paper 26klegjq7mhi.

Its record and evidence are the ones its 2026-10-31 run made; the request the record read is
built by the real export, as the bundle the 27B was sent. Its later parses rename the one
analysis (as v23 prefixed a table's section) or read statistics for its points, each giving it
a new key.
"""

from __future__ import annotations

import copy
import importlib.util
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
from ingestion_workflow.pipeline.stages.offloaded import (
    AWAITS_IMPORT,
    EvidenceStage,
    NormalizeStage,
    RecordStage,
)
from ingestion_workflow.services.offload.contract import load_spec
from ingestion_workflow.services.offload.export import export
from ingestion_workflow.services.offload.importer import import_run
from pondie_astra import prompt
from test_record_upload import ARTICLE, PARSE, RECORD, RECORD_RUN, _chain, _plan, ctx, neurostore  # noqa: F401
from test_upload_revision import _rekeyed, _renamed, _resynced_text, _study, _synced, _text

SCRIPT = Path(__file__).resolve().parents[3] / "scripts" / "remap_record_keys.py"
loaded = importlib.util.spec_from_file_location("remap_record_keys", SCRIPT)
remap = importlib.util.module_from_spec(loaded)
sys.modules[loaded.name] = remap
loaded.loader.exec_module(remap)

SPEC = load_spec(Path(__file__).resolve().parents[3] / "configs" / "offload" / "ns-27b-e.json")
SUPPLEMENT = "\n\nSupplementary material\n\nTable S1 ...\n"
KEY_OF = PARSE["analyses"][0]["key"]


@pytest.fixture()
def fake_tokens(monkeypatch):
    """A stand-in token count (characters / 4), so the tests need no tokenizer."""
    monkeypatch.setattr(prompt, "ntok", lambda s: len(s) // 4)


def _requested(ctx):
    """The record request the export builds for the paper, kept in the catalog's bundles, and
    the record and evidence made from it."""
    export(ctx, SPEC, "vista", workers=1, now=datetime(2026, 11, 4, 15, 0, tzinfo=timezone.utc))
    _chain(ctx)


def _restated(parse=PARSE):
    """The analysis with Z values read for its points: the same name and points, a new key."""
    out = copy.deepcopy(parse)
    for k, point in enumerate(out["analyses"][0]["points"]):
        point["values"] = [{"kind": "Z", "value": 3.1 + k}]
    return _rekeyed(out, "restated")


def _remap(ctx, kept=()):
    return remap.remap(ctx.catalog, [ARTICLE], list(kept))


def _keys(ctx, stage):
    artifact = ctx.catalog.artifact(ARTICLE, stage, "ns-27b")
    return artifact.summary["parse_keys"], remap.parse_keys(ctx.catalog.payload(artifact))


def test_a_renamed_set_is_remapped_and_the_chain_is_fresh(ctx, neurostore, fake_tokens):
    """The record's request printed the set; the parse now names it otherwise, over a text a
    supplement extends. Record and evidence name the new key and are fresh; normalize has its
    input and runs again."""
    _requested(ctx)
    renamed = _resynced_text(ctx, _text(ctx) + SUPPLEMENT, parse=_renamed())
    new_key = renamed["analyses"][0]["key"]
    assert _plan(ctx, RecordStage(ctx.settings)).reasons == {AWAITS_IMPORT: 1}

    counts = _remap(ctx)
    assert (counts["remapped"], counts["evidence rewritten"]) == (1, 1)
    for stage in ("record", "evidence"):
        assert _keys(ctx, stage) == ([new_key], {new_key})
    assert _plan(ctx, RecordStage(ctx.settings)).fresh == 1
    assert _plan(ctx, EvidenceStage(ctx.settings)).fresh == 1
    held = NormalizeStage(ctx.settings).inputs(
        ctx, [ARTICLE], ctx.catalog.artifacts([ARTICLE], "evidence"))
    assert set(held[ARTICLE]["evidence"]) == {"ns-27b"}
    assert _remap(ctx)["nothing to remap"] == 1


def test_a_set_whose_statistics_were_read_again_keeps_its_name(ctx, neurostore, fake_tokens):
    _requested(ctx)
    restated = _restated()
    _resynced_text(ctx, _text(ctx), parse=restated)
    assert _remap(ctx)["remapped"] == 1
    assert _keys(ctx, "record")[1] == {restated["analyses"][0]["key"]}
    assert _plan(ctx, RecordStage(ctx.settings)).fresh == 1


def test_the_kept_parse_stands_in_for_a_record_made_without_a_bundle(ctx, neurostore, tmp_path):
    _chain(ctx)
    tree = tmp_path / "kept" / _study(ctx).name / "parse"
    tree.mkdir(parents=True)
    (tree / "coordinate_parse.json").write_text(json.dumps(PARSE))
    renamed = _resynced_text(ctx, _text(ctx), parse=_renamed())
    assert _remap(ctx)["refused"] == 1
    assert _remap(ctx, kept=[tmp_path / "kept"])["remapped"] == 1
    assert _keys(ctx, "record")[1] == {renamed["analyses"][0]["key"]}


def test_a_set_renamed_and_read_again_or_matched_twice_is_refused(ctx, neurostore, fake_tokens,
                                                                     capsys):
    """Neither its name nor its statistics say it is the set the record read; and of two sets
    with its points and statistics, neither is."""
    _requested(ctx)
    before = ctx.catalog.artifact(ARTICLE, "record", "ns-27b")
    _resynced_text(ctx, _text(ctx), parse=_restated(_renamed()))
    assert _remap(ctx)["refused"] == 1
    twice = _renamed()
    twin = copy.deepcopy(twice["analyses"][0])
    twin["name"] = "Prior meta-analysis — Laird et al. (2011), replication"
    twice["analyses"].append(twin)
    _resynced_text(ctx, _text(ctx), parse=_rekeyed(twice, "twice"))
    assert _remap(ctx)["refused"] == 1
    out = capsys.readouterr().out
    assert remap.NO_MATCH.format(KEY_OF) in out and remap.MATCHES.format(KEY_OF, 2) in out
    after = ctx.catalog.artifact(ARTICLE, "record", "ns-27b")
    assert (after.fingerprint, after.blob) == (before.fingerprint, before.blob)


def test_a_text_changed_inside_is_refused(ctx, neurostore, fake_tokens, capsys):
    _requested(ctx)
    _resynced_text(ctx, _text(ctx).replace(" ", "  ", 1) + SUPPLEMENT, parse=_renamed())
    assert _remap(ctx)["refused"] == 1
    assert remap.TEXT_CHANGED in capsys.readouterr().out


def test_a_set_now_in_another_space_is_refused(ctx, neurostore, fake_tokens, capsys):
    _requested(ctx)
    moved = _renamed()
    moved["analyses"][0]["coordinate_space"] = "TAL"
    _resynced_text(ctx, _text(ctx), parse=_rekeyed(moved, "moved"))
    assert _remap(ctx)["refused"] == 1
    assert remap.NO_MATCH.format(KEY_OF) in capsys.readouterr().out


def _read(ctx, parse, record):
    """`parse` synced, its request exported, and `record` imported as made from it."""
    _synced(ctx, parse)
    export(ctx, SPEC, "vista", workers=1, now=datetime(2026, 11, 4, 15, 0, tzinfo=timezone.utc))
    import_run(ctx.catalog, RECORD_RUN, [{"article_id": ARTICLE, "status": "ok",
                                          "text_sha256": parse["text_sha256"], "record": record}])


def test_a_set_without_points_matches_by_name_only(ctx, neurostore, fake_tokens, capsys):
    """A null result: no points and no statistics say which set it is."""
    null = copy.deepcopy(PARSE)
    null["analyses"][0]["points"] = []
    _read(ctx, null, RECORD)
    _resynced_text(ctx, _text(ctx), parse=_renamed(null))
    assert _remap(ctx)["refused"] == 1
    assert remap.NO_MATCH.format(KEY_OF) in capsys.readouterr().out


def test_two_sets_read_as_one_are_refused(ctx, neurostore, fake_tokens, capsys):
    """Two sets of the record's parse with the same points became one set: the record's two
    descriptions cannot both be of it."""
    two = copy.deepcopy(PARSE)
    twin = copy.deepcopy(two["analyses"][0])
    twin["name"] = "Laird et al. (2011), the same clusters"
    two["analyses"].append(twin)
    two = _rekeyed(two, "two")
    record = copy.deepcopy(RECORD)
    record["coordinate_sets"][0]["local_id"] = two["analyses"][0]["key"]
    record["analyses"][0]["source_table_analysis"]["value"] = two["analyses"][0]["key"]
    record["coordinate_sets"].append(
        dict(copy.deepcopy(record["coordinate_sets"][0]), local_id=two["analyses"][1]["key"]))
    _read(ctx, two, record)
    one = copy.deepcopy(two)
    one["analyses"] = one["analyses"][:1]
    one["analyses"][0]["name"] = "Prior meta-analysis — Laird et al. (2011)"
    _resynced_text(ctx, _text(ctx), parse=_rekeyed(one, "one"))
    assert _remap(ctx)["refused"] == 1
    out = capsys.readouterr().out
    assert remap.SHARED.format(_rekeyed(one, "one")["analyses"][0]["key"]) in out
