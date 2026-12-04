"""Point records at the current parse's keys where the sets they name are the same sets under
new keys.

A parse key hashes a set's name, space and points with their statistics, so a set renamed or
with its statistics read again gets a new key, and a record naming the old one goes stale.
For each listed article, each record whose parse lacks keys it names is rewritten to name the
current keys instead, where each such set matches exactly one set of the current parse that the
record does not name: the same space and points, and the same statistics or the same name, as
the record's request prints them (pondie-astra's `parse_block`; a cluster size is not
compared). A set without points matches by name only. The record's evidence, when it was made
on that record, is rewritten the same way; nothing else in either changes. Both are then fresh
(`offloaded.reaches`), and normalize, which reads them, runs again.

The sets a record read come from the request that made it (the record bundles' inputs under
the catalog's `offload/`), else from the earlier parse trees `--kept` names: a key names one
set wherever it is found. An article is refused, printed with why, and left as it is when its
text is neither the record's nor an extension of it (`Parse.extends`), a set it read is not
found, or a set matches no set or more than one.

    python scripts/remap_record_keys.py --config settings.yaml --articles ids.txt \\
        --kept <tree> [--kept <tree> ...]

It writes to the catalog: back the catalog up first. A second run finds nothing to remap.
"""

from __future__ import annotations

import argparse
import copy
import json
import re
import sys
from collections import Counter
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Set, Tuple

REPO = Path(__file__).resolve().parents[1]
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from ingestion_workflow.catalog import Artifact, Catalog, Outcome, Status  # noqa: E402
from ingestion_workflow.config import load_settings  # noqa: E402
from ingestion_workflow.pipeline.stages.offloaded import (  # noqa: E402
    Parse,
    evidence_fingerprint,
    parse_keys,
    record_digest,
    record_fingerprint,
)
from ingestion_workflow.services.parse_revision import loose_name  # noqa: E402
from pondie_astra.prompt import TEMPLATE_SUFFIX, parse_block  # noqa: E402

LISTING = "\n\nCoordinate sets:\n"
SET = re.compile(r"^Coordinate set: (\S+)$", re.M)
POINTS = re.compile(r"^Points: (\d+)$")
ARTICLE = re.compile(r'"article_id": "([^"]+)"')

TEXT_CHANGED = "its text is neither the record's nor an extension of it"
NOT_FOUND = "the set {} it read is not in its request or a kept parse"
NO_MATCH = "the set {} matches no set of the parse"
MATCHES = "the set {} matches {} sets of the parse"
SHARED = "two sets it read match the set {}"


@dataclass(frozen=True)
class Shown:
    """A set as a record request prints it: its name, space, and points, each its coordinates
    and with its statistics. A cluster size, also printed, is neither."""

    name: str
    space: Optional[str]
    coordinates: Tuple[Tuple[str, ...], ...]
    rows: Tuple[Tuple[Tuple[str, ...], str], ...]

    @classmethod
    def of(cls, block: str) -> "Shown":
        lines = block.rstrip("\n").split("\n")
        at = max(i for i, line in enumerate(lines) if POINTS.match(line))
        rows = []
        for line in lines[at + 1:at + 1 + int(POINTS.match(lines[at]).group(1))]:
            xyz, _, extra = line.partition("  [")
            values = [part for part in extra.rstrip("]").split("; ") if part and
                      not part.startswith("k=")]
            rows.append((tuple(xyz.split(" ")), "; ".join(values)))
        space = next((line[len("Coordinate space: "):] for line in lines[3:at]
                      if line.startswith("Coordinate space: ")), None)
        return cls(lines[2][len("Name: "):], space, tuple(sorted(xyz for xyz, _ in rows)),
                   tuple(sorted(rows)))

    def same_set(self, other: "Shown") -> bool:
        if self.space != other.space or self.coordinates != other.coordinates:
            return False
        return (bool(self.rows) and self.rows == other.rows) or \
            loose_name(self.name) == loose_name(other.name)


def listed(content: str) -> Dict[str, str]:
    """{key: its block} of the coordinate sets a record request lists."""
    listing = content[content.rfind(LISTING) + len(LISTING):].split(TEMPLATE_SUFFIX)[0]
    marks = list(SET.finditer(listing))
    return {m.group(1): listing[m.start():marks[k + 1].start() if k + 1 < len(marks) else None]
            for k, m in enumerate(marks)}


def requested(catalog_root: Path, ids: Set[str]) -> Dict[str, List[dict]]:
    """{article: the record requests of it in the catalog's bundles}."""
    out: Dict[str, List[dict]] = {}
    for manifest in sorted((catalog_root / "offload").glob("*/bundle.json")):
        if json.loads(manifest.read_text("utf-8"))["run"]["stage"] != "record":
            continue
        for shard in sorted((manifest.parent / "inputs").glob("*.jsonl")):
            with open(shard, encoding="utf-8") as rows:
                for line in rows:
                    named = ARTICLE.search(line[:80])
                    if named and named.group(1) in ids:
                        row = json.loads(line)
                        out.setdefault(row["article_id"], []).append(row)
    return out


def read_sets(record: Artifact, requests: Sequence[dict], kept: Iterable[Path],
              keys: Set[str]) -> Dict[str, Shown]:
    """The sets named by `keys` as the record read them: from its request, else wherever a
    kept parse holds the key."""
    summary = record.summary or {}
    for row in requests:
        if row["text_sha256"] == summary.get("text_sha256") \
                and set(row["parse_keys"]) == set(summary.get("parse_keys") or ()):
            return {key: Shown.of(block) for key, block in listed(row["content"]).items()
                    if key in keys}
    found: Dict[str, Shown] = {}
    for path in kept:
        held = json.loads(path.read_text("utf-8"))
        found.update({a["key"]: Shown.of(parse_block(a)) for a in held.get("analyses") or ()
                      if a.get("key") in keys})
    return found


def _swap(holder: dict, field: str, mapping: Dict[str, str]) -> None:
    value = holder.get(field)
    if isinstance(value, dict) and value.get("value") in mapping:
        value["value"] = mapping[value["value"]]
    elif isinstance(value, str) and value in mapping:
        holder[field] = mapping[value]


def rekeyed(record: dict, mapping: Dict[str, str]) -> dict:
    """`record` naming each key of `mapping` by its new key, where `parse_keys` reads them."""
    out = copy.deepcopy(record)
    for coordinate_set in out.get("coordinate_sets") or ():
        if isinstance(coordinate_set, dict):
            _swap(coordinate_set, "local_id", mapping)
    for analysis in out.get("analyses") or ():
        if isinstance(analysis, dict):
            _swap(analysis, "source_table_analysis", mapping)
    return out


def remapping(record: Artifact, parse: Parse, sets: Dict[str, Shown],
              missing: Set[str]) -> Tuple[Optional[Dict[str, str]], Optional[str]]:
    """({old key: new key} for each key the parse lacks, None) or (None, why not)."""
    if record.summary.get("text_sha256") != parse.text_sha256 \
            and not parse.extends(record.summary.get("text_sha256")):
        return None, TEXT_CHANGED
    named = set(record.summary.get("parse_keys") or ())
    held = json.loads(parse.path.read_text("utf-8"))
    current = {a["key"]: Shown.of(parse_block(a)) for a in held.get("analyses") or ()
               if a.get("key") and a["key"] not in named}
    mapping: Dict[str, str] = {}
    for key in sorted(missing):
        if key not in sets:
            return None, NOT_FOUND.format(key)
        same = [new for new, shown in current.items() if sets[key].same_set(shown)]
        if len(same) != 1:
            return None, (NO_MATCH.format(key) if not same else MATCHES.format(key, len(same)))
        if same[0] in mapping.values():
            return None, SHARED.format(same[0])
        mapping[key] = same[0]
    return mapping, None


def remap(catalog: Catalog, ids: Sequence[str], kept: Sequence[Path]) -> Counter:
    """Rewrite the records of `ids` (and their evidence) that can be remapped; print each
    article's outcome. Returns the counts."""
    counts: Counter = Counter()
    records = catalog.artifacts(list(ids), "record")
    evidence = catalog.artifacts(list(ids), "evidence")
    synced = catalog.artifacts(list(ids), "sync")
    requests = requested(catalog.root, set(ids))
    for article_id in ids:
        parse = Parse.of(catalog.root, synced.get(article_id, {}).get(""))
        for source, record in sorted(records.get(article_id, {}).items()):
            if not record.ok:
                continue
            named = set(record.summary.get("parse_keys") or ())
            missing = named - parse.keys if parse is not None else named
            if parse is None or not missing:
                counts["nothing to remap" if parse is not None else "no parse"] += 1
                continue
            name = parse.path.parent.parent.name
            trees = [p for root in kept for d in (name, article_id)
                     if (p := root / d / "parse" / "coordinate_parse.json").is_file()]
            sets = read_sets(record, requests.get(article_id, ()), trees, missing)
            mapping, why = remapping(record, parse, sets, missing)
            if mapping is None:
                counts["refused"] += 1
                print(f"{article_id}\t{source}\trefused: {why}")
                continue
            outcomes, new = _rewritten(catalog, record, mapping, record.summary["text_sha256"])
            mine = evidence.get(article_id, {}).get(source)
            ev_run = catalog.run(mine.run_id) if mine is not None and mine.ok else None
            if ev_run is not None and mine.fingerprint == evidence_fingerprint(
                    ev_run, mine.summary.get("text_sha256"), record):
                outcomes += _rewritten(catalog, mine, mapping, mine.summary["text_sha256"],
                                       record=new)[0]
                counts["evidence rewritten"] += 1
            counts["remapped"] += 1
            counts["keys remapped"] += len(mapping)
            catalog.record(outcomes)
            print(f"{article_id}\t{source}\tremapped {len(mapping)} key(s)"
                  f"{'' if len(outcomes) == 1 else ' and its evidence'}")
    return counts


def _rewritten(catalog: Catalog, artifact: Artifact, mapping: Dict[str, str], text: str,
               record: Optional[Artifact] = None) -> Tuple[List[Outcome], Artifact]:
    """The outcome storing `artifact` with its keys remapped, and the artifact it makes. A
    record's fingerprint is the import's over its new keys; evidence's, over `record`."""
    payload = rekeyed(catalog.payload(artifact), mapping)
    summary = {**artifact.summary, "parse_keys": sorted(parse_keys(payload)),
               "record_digest": record_digest(payload)}
    run = catalog.run(artifact.run_id)
    fp = (record_fingerprint(run, text, parse_keys(payload)) if record is None
          else evidence_fingerprint(run, text, record))
    outcome = Outcome(artifact.article_id, artifact.stage, artifact.source, Status.OK, fp,
                      payload=payload, summary=summary, run_id=artifact.run_id)
    return [outcome], replace(artifact, fingerprint=fp, summary=summary)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--articles", type=Path, required=True,
                        help="the article ids to remap, one per line")
    parser.add_argument("--kept", type=Path, action="append", default=[],
                        help="an earlier parse tree (<tree>/<study>/parse/coordinate_parse.json)")
    args = parser.parse_args(argv)
    settings = load_settings(args.config)
    ids = [line.strip() for line in args.articles.read_text().splitlines() if line.strip()]
    with Catalog.open(settings.catalog_root) as catalog:
        counts = remap(catalog, ids, args.kept)
    print(dict(sorted(counts.items())))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
