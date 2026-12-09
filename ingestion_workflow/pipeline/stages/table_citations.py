"""The sentences of the article that cite each of its tables, placed in its text.

The text is the article's: that of the extraction triage judges, which sync copies and passages
index. The artifact is keyed by that extraction's source, since its offsets belong to one text.
No network: the source's own markup links a table's citations (JATS `xref`, Elsevier
`ce:cross-ref`, publisher HTML), and a table's label finds the rest (`services.table_citations`).

Nothing reads it yet. It hangs off `extract` with a fingerprint of its own, so a change here
re-runs only this stage; a stage that comes to read it (the table audit, the table extractor)
puts this fingerprint in its own.
"""

from __future__ import annotations

import hashlib
import logging
from functools import partial
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

from ingestion_workflow.catalog import ArticleRef, Artifact, Outcome, Status, fingerprint
from ingestion_workflow.models import DownloadResult

from ..plan import StagePlan, Work
from ..stage import Context, alone
from .extract import read_from
from .references import read_articles

logger = logging.getLogger(__name__)

#: Bump when what is found changes for a reason the extraction does not describe.
TABLE_CITATIONS_VERSION = 1

#: What a job reads of each table: its id and how the paper labels it.
_TABLE_KEYS = ("table_id", "caption", "table_number")
_METADATA_KEYS = ("label", "supplement", "table_label")


def table_fields(table: dict) -> dict:
    metadata = table.get("metadata") or {}
    return {**{k: table.get(k) for k in _TABLE_KEYS},
            "metadata": {k: metadata[k] for k in _METADATA_KEYS if k in metadata}}


def read_article(source: str, download: Optional[dict], text_path: Optional[str],
                 tables: List[dict], supplements: List[dict]) -> Tuple[str, Optional[dict]]:
    """("ok", payload) or (why it failed, None). A module function so a process pool can run it."""
    from ingestion_workflow.services.table_citations import find

    if not text_path or not Path(text_path).exists():
        return "extraction kept no text", None
    text = Path(text_path).read_bytes().decode("utf-8")  # as stored: the offsets index it
    markup = DownloadResult.from_dict(download) if download else None
    found, notes = find(source, markup, text, tables, supplements)
    if download is None:
        notes["no_download"] = 1
    return "ok", {
        "source": source,
        "text_sha256": hashlib.sha256(text.encode("utf-8")).hexdigest(),
        "tables": found,
        "notes": notes,
    }


class TableCitationsStage:
    name = "table_citations"
    requires = "extract"
    #: No stage waits for it.
    gates = False

    def __init__(self, settings) -> None:
        self.settings = settings

    @staticmethod
    def fingerprint_for(extraction: Artifact) -> str:
        """The extraction and its text: a text rewritten in place (`ingest refresh-text`)
        records a new hash, and the citations are found again."""
        return fingerprint("table_citations", TABLE_CITATIONS_VERSION, extraction.source,
                           extraction.summary.get("text_sha256"), extraction.summary.get("tables"),
                           upstream=extraction.fingerprint)

    def plan(
        self,
        ctx: Context,
        refs: Sequence[ArticleRef],
        artifacts: Dict[str, Dict[str, Artifact]],
        upstream: Dict[str, Dict[str, Artifact]],
    ) -> StagePlan:
        from .triage import judged_extraction

        plan = StagePlan(stage=self.name)
        ids = [ref.id for ref in refs]
        downloads = ctx.catalog.artifacts(ids, "download")
        attempts: Dict[str, Dict[str, tuple]] = {}
        for ref in refs:
            extraction = judged_extraction(ctx, upstream.get(ref.id, {}),
                                           downloads.get(ref.id, {}))
            if extraction is None or extraction.status is not Status.OK:
                plan.block(ref, "no extraction")
                continue
            summary = extraction.summary
            if not summary.get("has_text", True) or not summary.get("tables"):
                plan.block(ref, "the extraction triage judges has no text or no tables")
                continue
            if not extraction.summary.get("text_sha256"):
                plan.wait(ref, "no extraction text hash: run `ingest refresh-text`")
                continue
            source = extraction.source
            fp = self.fingerprint_for(extraction)
            existing = artifacts.get(ref.id, {}).get(source)
            if ctx.is_fresh(existing, fp):
                plan.add_fresh(ref)
                continue
            if source not in attempts:
                attempts[source] = ctx.catalog.attempt_counts(ids, self.name, source)
            count, last = attempts[source].get(ref.id, (0, None))
            if not ctx.should_attempt(existing, count, last, self.name, source):
                plan.add_permanent(ref)
                continue
            plan.pending.append(Work(ref=ref, source=source, fingerprint=fp, upstream=extraction))
        return plan

    def execute(self, ctx: Context, works: List[Work]) -> Iterator[Outcome]:
        jobs, ready = [], []
        for work in works:
            extraction = ctx.payload(work.upstream)
            if not extraction:
                yield Outcome.failure(work.article_id, self.name, work.source,
                                      "extraction payload missing from blob store",
                                      fingerprint=work.fingerprint)
                continue
            # The download the extraction was read from: a pdf one may be read from wiley's. Only
            # its markup's links are read from it; without it the labels still are.
            download = ctx.catalog.artifact(work.article_id, "download",
                                            read_from(work.source, work.upstream))
            download_payload = (ctx.payload(download)
                                if download is not None and download.status is Status.OK else None)
            text_path = ctx.recorded_path(extraction.get("full_text_path"))
            jobs.append((work.source, download_payload, str(text_path) if text_path else None,
                         [table_fields(t) for t in extraction.get("tables") or []],
                         [{"span": s.get("span")} for s in extraction.get("supplements") or []]))
            ready.append(work)
        results = read_articles(read_article, jobs, getattr(self.settings, "max_workers", 1) or 1)
        for work, (how, payload) in zip(ready, results):
            yield alone(self.name, work, partial(self._outcome, work, how, payload))

    def _outcome(self, work: Work, how: str, payload: Optional[dict]) -> Outcome:
        if payload is None:
            return Outcome.failure(work.article_id, self.name, work.source, how,
                                   fingerprint=work.fingerprint)
        tables = payload["tables"].values()
        by = [{x for c in t["citations"] for m in c["markers"] for x in m["found_by"]}
              for t in tables]
        return Outcome(
            article_id=work.article_id, stage=self.name, source=work.source, status=Status.OK,
            fingerprint=work.fingerprint, payload=payload,
            summary={"tables": len(by),
                     "labelled": sum(t["label"] is not None for t in tables),
                     "cited": sum(bool(b) for b in by),
                     "cited_by_link": sum(bool(b - {"label"}) for b in by),
                     "citations": sum(len(t["citations"]) for t in tables),
                     **{k: v for k, v in payload["notes"].items()
                        if k in ("links_not_in_text", "links_to_no_table", "no_download")}},
        )
