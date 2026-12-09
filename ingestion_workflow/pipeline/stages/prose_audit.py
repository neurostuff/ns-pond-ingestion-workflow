"""A second reading of the smelly prose passages' analyses by the auditor, kept where a gate agrees.

The prose analogue of `audit`: `prose` reads each passage with the fine-tuned prose model; this
stage has the auditor (`audit_model`, Qwen4) check each passage that holds an analysis and has a
selecting smell (`prose_audit.smells`; with `audit_prose_select: all`, any) against
its text and correct it, and keeps a correction only when it says "fixed" and passes
`prose_audit.gate`: every point printed in the passage with its signs, no printed point dropped
(but sizes), no printed value nulled, the passage not emptied. Everything else stands as `prose`
read it.

Beside each passage the auditor reads the paper's title, the passage's heading, the text just
before and after it, the methods sentences on seeds, ROIs or sides (`prose_audit.context`), and,
with `audit_prose_record`, the analyses the paper's 27B record lists under the passage's analyses'
names, framed as another model's opinion.

Its payload is the prose payload with the accepted corrections in place; resolve reads it in place
of the prose (`ResolveStage.prose_reading`). Spans, text and passage order are the prose's, so
roles and sync, which read the prose only for those, read `prose` as before. An article where
nothing was accepted has the same payload and the same `basis` (prose's fingerprint), so what was
made from it stays fresh. Each passage's smells, and what the auditor said of it, are in a second
blob, `records`; a later run reuses a reply whose prompt is unchanged.

Runs only when `audit_model`, `prose_model` and `audit_prose` are set; otherwise nothing changes.
"""

from __future__ import annotations

import hashlib
import json
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Dict, Iterator, List, Optional, Sequence

from ingestion_workflow.catalog import ArticleRef, Artifact, Outcome, Status, fingerprint
from ingestion_workflow.clients.model_server import ModelUnavailable

from ..plan import StagePlan, Work
from ..stage import Context, alone, take_back_or_block, taking_back
from .audit import (
    ACCEPTED,
    BAD_TARGET,
    CUT_OFF,
    ERROR,
    NO_SERVER,
    NO_VERDICT,
    REJECTED,
    UNCHANGED,
    AuditStage,
)

logger = logging.getLogger(__name__)

#: Bump when what is kept of a reply changes: which verdicts are accepted, and how.
PROSE_AUDIT_VERSION = "2026-12-09"

NAME = "prose_audit"


def enabled(settings) -> bool:
    return bool(getattr(settings, "audit_model", None) and getattr(settings, "prose_model", None)
                and getattr(settings, "audit_prose", False))


def auditable(prose: Optional[Artifact]) -> bool:
    """OK prose with an analysis to audit."""
    return prose is not None and prose.ok and bool((prose.summary or {}).get("analyses"))


def basis(prose: Artifact) -> str:
    """What a stage reading `prose` (a prose or prose audit artifact) follows: a prose audit
    that changed nothing follows the prose it read."""
    if prose.stage == NAME:
        return (prose.summary or {}).get("basis") or prose.fingerprint
    return prose.fingerprint


def current_prose_audit(prose: Optional[Artifact], audit: Optional[Artifact]) -> Optional[str]:
    """Why the audit of this prose cannot be read in its place yet, or None when it can (or
    there is nothing to audit, `auditable`)."""
    if not auditable(prose):
        return None
    if audit is None or not audit.ok:
        return "its prose waits for the prose_audit stage"
    if (audit.summary or {}).get("prose_read") != prose.fingerprint:
        return "its prose audit read earlier prose: it waits for the prose_audit stage"
    return None


#: The outcome of a passage the auditor does not read (`audit_prose_select`).
NOT_CHOSEN = "not chosen"


@dataclass
class _Passage:
    index: int
    stored: Dict[str, Any]
    item: Dict[str, Any]
    #: Its smells (`smells.smells`), and whether the auditor reads it.
    smells: List[str] = field(default_factory=list)
    chosen: bool = True


@dataclass
class _Article:
    work: Work
    payload: Dict[str, Any]
    passages: List[_Passage] = field(default_factory=list)
    #: Earlier records by their request's key.
    earlier: Dict[str, Dict[str, Any]] = field(default_factory=dict)


class ProseAuditStage:
    name = NAME
    requires = "prose"

    def __init__(self, settings) -> None:
        self.settings = settings
        self._client = None

    def client(self):
        if self._client is None:
            from ingestion_workflow.services.table_audit.client import AuditClient

            self._client = AuditClient(self.settings)
        return self._client

    def fingerprint_for(self, prose: Artifact) -> str:
        """The prose it read (which chains on the passages and the metadata read with them),
        and everything that decides how passages are read, by whom, and what is kept."""
        from ingestion_workflow.services.prose_audit.context import CONTEXT_VERSION
        from ingestion_workflow.services.prose_audit.gate import GATE_VERSION
        from ingestion_workflow.services.prose_audit.prompt import PROMPT_VERSION
        from ingestion_workflow.services.prose_audit.smells import SELECTOR_VERSION
        from ingestion_workflow.services.table_audit.client import SAMPLING
        from ingestion_workflow.services.table_audit.prompt import PROMPT_VERSION as MODULES

        s = self.settings
        return fingerprint(
            NAME, PROSE_AUDIT_VERSION, PROMPT_VERSION, MODULES, GATE_VERSION, CONTEXT_VERSION,
            SELECTOR_VERSION, s.audit_prose_select, s.audit_prose_record, s.audit_model,
            json.dumps(SAMPLING, sort_keys=True), s.audit_reply_budget, s.audit_max_model_len,
            s.audit_retry_reply_budget,
            upstream=prose.fingerprint,
        )

    def plan(
        self,
        ctx: Context,
        refs: Sequence[ArticleRef],
        artifacts: Dict[str, Dict[str, Artifact]],
        upstream: Dict[str, Dict[str, Artifact]],
    ) -> StagePlan:
        plan = StagePlan(stage=self.name)
        ids = [ref.id for ref in refs]
        attempts = ctx.catalog.attempt_counts(ids, self.name, "")
        for ref in refs:
            parent = upstream.get(ref.id, {}).get("")
            existing = artifacts.get(ref.id, {}).get("")
            if parent is not None and parent.status is Status.FAILED:
                take_back_or_block(plan, ref, parent, existing)
                continue
            if not auditable(parent):
                # Resolve reads the prose as it is (`current_prose_audit`).
                plan.add_skipped(ref, "no prose analyses")
                continue
            if not (self.settings.audit_api_base or self.settings.audit_servers_file):
                plan.wait(ref, NO_SERVER)
                continue
            fp = self.fingerprint_for(parent)
            if ctx.is_fresh(existing, fp):
                plan.add_fresh(ref)
                continue
            count, last = attempts.get(ref.id, (0, None))
            if not ctx.should_attempt(existing, count, last, self.name):
                plan.add_permanent(ref)
                continue
            plan.pending.append(Work(ref=ref, source="", fingerprint=fp, upstream=parent))
        return plan

    def execute(self, ctx: Context, works: List[Work]) -> Iterator[Outcome]:
        back, works = taking_back(self.name, works)
        yield from back
        ids = [w.article_id for w in works]
        passages = ctx.catalog.artifacts(ids, "passages")
        metadata = ctx.catalog.artifacts(ids, "metadata")
        earlier = ctx.catalog.artifacts(ids, self.name)
        recorded = (ctx.catalog.artifacts(ids, "record")
                    if self.settings.audit_prose_record else {})
        jobs = []
        for work in works:
            prepared = self._prepare(ctx, work, passages.get(work.article_id, {}).get(""),
                                     metadata.get(work.article_id, {}).get(""),
                                     earlier.get(work.article_id, {}).get(""),
                                     recorded.get(work.article_id, {}))
            if isinstance(prepared, Outcome):
                yield prepared
            else:
                jobs.append(prepared)
        if not jobs:
            return
        # One job per chosen passage, the longest first (as the table audit orders its tables).
        with ThreadPoolExecutor(max_workers=max(1, self.settings.audit_workers)) as pool:
            pairs = sorted(((job, p) for job in jobs for p in job.passages if p.chosen),
                           key=lambda pair: -len(pair[1].item["passage"]))
            futures = {(id(job), p.index): pool.submit(self._passage, job, p) for job, p in pairs}
            for job in jobs:
                reads = [(p, futures.get((id(job), p.index))) for p in job.passages]
                outcome = alone(self.name, job.work, partial(self._audit, job, reads))
                if outcome.status is Status.OK:
                    records = outcome.summary.pop("_records")
                    outcome.summary["records"] = ctx.catalog.blobs.put(records)
                yield outcome

    def _prepare(self, ctx: Context, work: Work, passages: Optional[Artifact],
                 metadata: Optional[Artifact], earlier: Optional[Artifact],
                 recorded: Dict[str, Artifact]):
        """The article's passages and what the auditor reads beside them, read on this
        thread; or its failure."""
        from ingestion_workflow.services.prose_audit import answer, context, smells
        from ingestion_workflow.services.table_audit.context import methods

        from .passages import read_text
        from .prose import metadata_read

        payload = ctx.payload(work.upstream)
        if payload is None:
            return Outcome.failure(work.article_id, self.name, "", "the prose payload is gone",
                                   fingerprint=work.fingerprint)
        # The text the prose's spans index, for the text around each passage and the methods;
        # without it the passages are read alone (the gate reads only the passage).
        found = ctx.payload(passages) if passages is not None and passages.ok else None
        text = ""
        if found and found.get("text_sha256") == payload.get("text_sha256"):
            try:
                text = read_text(ctx, found)
            except LookupError:
                text = ""
        title = str(metadata_read(ctx.payload(metadata) if metadata is not None
                                  and metadata.ok else None)["title"] or "").strip()
        method = methods(text) if text else []
        record_artifact = next((a for a in recorded.values() if a.ok), None)
        record = ctx.payload(record_artifact) if record_artifact is not None else None
        records = (earlier.summary or {}).get("records") if earlier is not None else None
        before_records = (ctx.catalog.blobs.get(records) or {}) if records else {}
        job = _Article(work=work, payload=payload,
                       earlier={r["key"]: r for r in before_records.values() if r.get("key")})
        for index, stored in enumerate(payload.get("passages") or []):
            if not stored.get("analyses"):
                continue
            span = stored.get("span")
            before, after = context.around(text, span) if text and span else ("", "")
            names = [a.get("name") or "" for a in stored["analyses"]]
            lines = (context.record_analyses(record, names)
                     if self.settings.audit_prose_record else None)
            item = {"title": title, "heading": stored.get("heading") or "",
                    "passage": stored.get("text") or "", "before": before, "after": after,
                    "candidate": answer.candidate(stored), "record": lines,
                    "context": context.user_context(before, after, method, lines)}
            found = smells.smells(item)
            chosen = self.settings.audit_prose_select == "all" or smells.chosen(found)
            job.passages.append(_Passage(index=index, stored=stored, item=item, smells=found,
                                         chosen=chosen))
        return job

    def _audit(self, job: _Article, reads) -> Outcome:
        """The article's outcome from its passages' reads (None for a passage not chosen): what
        the gate allowed in place. A passage's `ModelUnavailable` is raised here, for the
        article."""
        from ingestion_workflow.services.prose_audit.prompt import PROMPT_VERSION
        from ingestion_workflow.services.prose_audit.smells import chosen

        out = dict(job.payload)
        out["passages"] = list(job.payload.get("passages") or [])
        records: Dict[str, Any] = {}
        counts = {"passages_seen": 0, "smelly": 0, "chosen": 0, "asked": 0, "reused": 0}
        outcomes: Dict[str, int] = {}
        smelt: Dict[str, int] = {}
        for p, future in reads:
            if future is None:
                record, seen = {"smells": p.smells, "outcome": NOT_CHOSEN}, {"passages_seen": 1}
            else:
                record, seen = future.result()
                record = {"smells": p.smells, **record}
                seen = {**seen, "chosen": 1}
            seen["smelly"] = int(chosen(p.smells))
            for name in p.smells:
                smelt[name] = smelt.get(name, 0) + 1
            for k, v in seen.items():
                counts[k] = counts.get(k, 0) + v
            records[str(p.index)] = record
            outcomes[record["outcome"]] = outcomes.get(record["outcome"], 0) + 1
            if record["outcome"] == ACCEPTED:
                cleaned = record.pop("_cleaned")
                out["passages"][p.index] = {
                    **p.stored, "analyses": cleaned["analyses"], "omitted": cleaned["omitted"],
                    "space": cleaned["space"] or p.stored.get("space"),
                    "corrected_by": {"model": self.settings.audit_model,
                                     "prompt_version": PROMPT_VERSION}}
        changed = out != job.payload
        analyses = [a for p in out["passages"] for a in p.get("analyses") or []]
        return Outcome(
            article_id=job.work.article_id, stage=self.name, source="", status=Status.OK,
            fingerprint=job.work.fingerprint, payload=out,
            summary={
                "source": out.get("source"), "passages": len(out["passages"]),
                "coordinates": sum(len(a.get("points") or []) for a in analyses),
                "analyses": len(analyses),
                "prose_read": job.work.upstream.fingerprint,
                "basis": job.work.fingerprint if changed else job.work.upstream.fingerprint,
                **counts,
                "smells": smelt,
                "outcomes": outcomes,
                "accepted": sorted(int(k) for k, r in records.items()
                                   if r["outcome"] == ACCEPTED),
                "_records": records,
            },
        )

    def _passage(self, job: _Article, p: _Passage):
        """(One passage's record, its counts), on the pool."""
        from ingestion_workflow.services.prose_audit import answer, prompt
        from ingestion_workflow.services.prose_audit.gate import gate
        from ingestion_workflow.services.table_audit.reply import as_target, canon

        counts = {"passages_seen": 1}
        item = p.item
        system, modules = prompt.system_prompt(item)
        user = prompt.user_message(item)
        client = self.client()
        st = self.settings
        asked = {"request": client.request(system, user), "retry": st.audit_retry_reply_budget}
        key = hashlib.sha256(json.dumps(asked, sort_keys=True).encode()).hexdigest()
        record: Dict[str, Any] = {"key": key, "modules": modules,
                                  "record_lines": len(item["record"] or [])}
        before = job.earlier.get(key)
        if before is not None and before.get("outcome") != ERROR:
            counts["reused"] = 1
            for name in ("reply", "finish", "reader", "tries"):
                if name in before:
                    record[name] = before[name]
        else:
            counts["asked"] = 1
            record["tries"] = []
            retry = st.audit_retry_reply_budget
            for budget in [None] + ([retry] if retry else []):
                if budget:
                    counts["retried"] = 1
                try:
                    reply = client.ask(system, user, max_tokens=budget)
                except ModelUnavailable:
                    raise
                except Exception as exc:  # noqa: BLE001 - this passage's answer stands; asked again next run
                    record.update(outcome=ERROR, error=f"{type(exc).__name__}: {exc}"[:300])
                    return record, counts
                AuditStage._took(record, st.audit_model, client.budget(system, user, budget),
                                 reply)
                if reply.finish != "length":
                    break
        obj = record["reply"]
        cand = item["candidate"]
        if record["finish"] == "length":
            record["outcome"] = CUT_OFF
        elif obj is None:
            record["outcome"] = NO_VERDICT
        elif obj.get("verdict") != "fixed":
            record["outcome"] = UNCHANGED
        else:
            try:
                fixed = as_target(obj.get("target_json"))
            except (ValueError, TypeError):
                record["outcome"] = BAD_TARGET
                return record, counts
            if canon(fixed) == canon(cand):
                record["outcome"] = UNCHANGED
                return record, counts
            try:
                why = gate(item["passage"], cand, fixed)
                cleaned = None if why else answer.analyses(fixed, item["passage"])
            except Exception as exc:  # noqa: BLE001 - this passage's answer stands
                record.update(outcome=BAD_TARGET, error=f"{type(exc).__name__}: {exc}"[:300])
                return record, counts
            if why:
                record.update(outcome=REJECTED, gate=why)
                return record, counts
            record.update(outcome=ACCEPTED, _cleaned=cleaned, before=cand, after=fixed)
        return record, counts
