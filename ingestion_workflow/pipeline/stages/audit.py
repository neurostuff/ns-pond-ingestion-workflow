"""A second reading of the extractor's smelly tables by a general model, kept where a gate agrees.

`analyses` reads each table with the fine-tuned extractor. This stage picks the tables whose
answer has a smell (`table_audit.flags`, ranked by `table_audit.selector`), has the auditor
(`audit_model`, Qwen4 at the time of writing) check each against its table and correct it, and
keeps a correction only when it says "fixed" and passes `table_audit.gate`: every point printed
on one table line, no printed point dropped, no printed value nulled. Everything else stands as
`analyses` read it.

A region-split table (`table_audit.context`: four analyses or more, half of them named by a
region, side or cluster or holding one point, no seed or ROI in sight) is read whatever its
score, with what the article says of it: the sentences citing it, the methods sentences on seeds,
ROIs or sides, and the analyses the paper's 27B record lists for it (`audit_context`).

Its payload is the analyses payload with the accepted corrections in place, so the stages after
it read it in place of `analyses` (`tables_stage`): `resolve`, and `roles` without prose. An
article where nothing was accepted has the same payload, and the same `basis` (analyses'
fingerprint), so what was made from it stays fresh. What the auditor said of each table it read
is in a second blob, `records`; a later run reuses a reply whose prompt is unchanged, so a change
to the gate or the selection costs no model call.

A table nu read as holding no coordinates, or whose answer could not be read, is read too when
it looks like a coordinate table (`table_audit.context.coordinate_table`: points under x/y/z
columns or in packed "(x, y, z)" cells, and coordinates named in its caption, footer or header),
from an empty answer. A fill is kept only when the gate passes and
every point it gives is one those columns print (`OFF_COLUMNS`); the table then joins the payload,
and `summary["filled"]` holds its new reading for the paper parse.

An article uploaded before whose analyses now hold no table (nu lost all its table coordinates,
`lost_coordinates`) has every table nu left empty read, whatever `coordinate_table` says: losing
them takes the article's coordinates back from Neurostore, so each table is worth one more
reading. The same gate and `OFF_COLUMNS` hold its fills. Only such articles' fingerprints carry
`LOST_VERSION`, so turning this on leaves every other audit fresh. The stage selects articles whose
analyses hold no table but left one empty (`also_selects`), which the `tables` flag alone drops.

A table nu left empty that reports nothing but null results (`table_audit.context.null_only`:
every row below its header a block name or a null marker such as "None" or "No significant
clusters") is read too, with its own module in place of the empty-table one. It prints no point, so
a fill of it is all empty analyses, which `EMPTIES` refuses elsewhere; here one is kept when every
analysis is named as the table, caption or footer prints it (`context.printed_name`). Its analyses
carry the table's space, and `summary["filled"]` reads it as `contrasts_without_coordinates`, as
`analyses` reads a table that names contrasts it found nothing for. Only articles with a table nu
left empty carry `NULL_VERSION`, so every other audit stays fresh.

An article whose analyses failed because no table nu read gave an answer that could be read
(`unread_article`: `CreateAnalysesService.run` raises the first `UnreadableAnswer` rather than
record the article as holding nothing) is read the same way: each table triage passed that does
not repeat another's numbers is a table nu left unread. The audit then stands in for those
analyses: its payload holds the tables it filled, and `summary["unread"]` the ones it did not,
which hold the paper back as an unread table does (`upstream.tables_reading`). Only such
articles' fingerprints carry `UNREAD_VERSION`.

A table nu could not read that the auditor does not fill (any outcome but accepted), or that is
too long for its context, is read by the fallback (`audit_fallback_model`) when one is set
(James, 2026-12-10: "if qwen4 can't audit the table, then pass to codex to fill it out"), held to
the same gate and `OFF_COLUMNS` rule. `records[table]["fallback_for"]` says why
(`UNFILLED`, `TOO_LONG`) and `auditor_outcome` what the auditor's reading came to. Only articles
with such a table carry `FILL_VERSION`, and only with the fallback set.

A table with an analysis named by a bare label (`table_audit.context.short_named`: "A",
"(b)", "2", "II", "P1") is read whatever its score, with a module saying when such a name
misses what the caption says the label stands for (`context.SHORT_NAME_MODULE`). Which tables
these are is read from the analyses' payload, which the plan does not open, so no version in
the fingerprint marks them: an article audited before this selection is read for it only when
the audit is refreshed for it (a targeted pass), and its other tables' replies are reused.

Runs only when `audit_model` is set; unset, nothing changes.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from functools import partial
from typing import Any, Callable, Dict, Iterator, List, Optional, Sequence

from ingestion_workflow.catalog import ArticleRef, Artifact, Outcome, Status, fingerprint
from ingestion_workflow.clients.model_server import ModelUnavailable
from ingestion_workflow.models import ExtractedContent, ExtractedTable
from ingestion_workflow.models.analysis import PROSE_KEYS

from ..plan import StagePlan, Work
from ..stage import Context, alone, take_back_or_block, taking_back
from .analyses import AnalysesStage, metadata_read

logger = logging.getLogger(__name__)

#: Bump when what is kept of a reply changes: which verdicts are accepted, and how.
AUDIT_VERSION = "2026-12-09.empty-tables"

#: Why a fix the gate passed is still refused: it leaves the table no point. An article whose
#: tables all end up empty is taken back downstream, which a second reading alone must not do
#: (the pilot's two: a table of group means read as peaks, a table of coordinate ranges). Also
#: why an all-empty fill of a table nu left empty is refused, unless the table reports only null
#: results and each analysis is named as printed (`AuditStage._null_fill`).
EMPTIES = "would empty the table"

#: Why a fill of a table nu left empty is refused although the gate passed it: a point that is
#: not one the table's x/y/z columns (or packed cells) print. With no answer to hold a fill to,
#: this is what keeps three numbers of a demographics row from becoming a peak.
OFF_COLUMNS = "point not under the table's x/y/z columns"

#: In the fingerprint of an article whose coordinates nu lost (`lost_coordinates`): bump when
#: which of its tables are read, or how, changes.
LOST_VERSION = "2026-12-09.lost-coordinates"

#: In the fingerprint of an article with a table nu left empty (`empty_tables`): bump when which
#: null-only tables are read (`context.null_only`), their module, or which of their fills are kept.
NULL_VERSION = "2026-12-09.null-only-tables"

#: In the fingerprint of an article whose analyses failed on unreadable answers
#: (`unread_article`): bump when which of its tables are read changes.
UNREAD_VERSION = "2026-12-10.unreadable-articles"

#: In the fingerprint of an article with a table nu could not read, with the fallback set
#: (`has_unreadable`): bump when which of those tables the fallback reads changes.
FILL_VERSION = "2026-12-10.fallback-fills-unreadable"

#: What the error of analyses that failed for want of one readable answer starts with.
UNREADABLE_FAILURE = "UnreadableAnswer:"

#: The answer a table nu left empty is read from.
EMPTY_ANSWER = '{"space": null, "analyses": []}'

#: What a table the auditor read came to (`records[table]["outcome"]`).
ACCEPTED = "accepted"
UNCHANGED = "unchanged"          # verdict "unchanged" or "unsure", or "fixed" to the same answer
NO_VERDICT = "no verdict"        # no JSON object with a verdict in the reply
CUT_OFF = "cut off"              # the reply reached its token limit
BAD_TARGET = "bad target"        # "fixed", with no answer object
REJECTED = "rejected"            # "fixed", refused by the gate (`gate` holds why)
#: The server failed on this table (`error` holds why); it is asked again on the next run.
ERROR = "error"
#: A table nu could not read, too long for the auditor's context (`MAX_TABLE_CHARS`): only the
#: fallback reads it.
TOO_LONG = "too long"
#: Why the fallback read a table nu could not read (`fallback_for`): the auditor did not fill it
#: (`auditor_outcome` holds what its reading came to).
UNFILLED = "not filled"

#: Tables serialised longer than this are not read (the bake-off pilot's limit): with the
#: prompt they leave the reply, and its retry, too little room in the context.
MAX_TABLE_CHARS = 30_000

#: Why the plan waits.
NO_SERVER = ("neither audit_api_base nor audit_servers_file is set: the audit stage has no "
             "server to ask")


def enabled(settings) -> bool:
    return bool(getattr(settings, "audit_model", None))


def tables_stage(settings) -> str:
    """The stage holding the tables' analyses as the stages after `analyses` read them."""
    return "audit" if enabled(settings) else "analyses"


def basis(tables: Artifact) -> str:
    """What a stage reading `tables` (an analyses or audit artifact) follows: an audit that
    changed nothing follows the analyses it read."""
    if tables.stage == "audit":
        return (tables.summary or {}).get("basis") or tables.fingerprint
    return tables.fingerprint


def empty_tables(analyses: Optional[Artifact]) -> Dict[str, str]:
    """The tables of these analyses nu left empty, and why: read as no coordinates, or its
    answer unreadable."""
    summary = (analyses.summary or {}) if analyses is not None else {}
    found = {t: "no coordinates" for t, r in (summary.get("readings") or {}).items()
             if r == "no_coordinates"}
    found.update({t: "unreadable answer" for t, why in (summary.get("unread") or {}).items()
                  if str(why).startswith("unreadable answer")})
    return found


def unread_article(analyses: Optional[Artifact]) -> bool:
    """Analyses that failed because no table nu read gave an answer that could be read."""
    return (analyses is not None and analyses.status is Status.FAILED
            and str(analyses.error or "").startswith(UNREADABLE_FAILURE))


def auditable(analyses: Optional[Artifact]) -> bool:
    """Analyses with a table to audit: OK ones with analyses or a table nu left empty, or
    ones that failed for want of a readable answer (`unread_article`)."""
    return unread_article(analyses) or (
        analyses is not None and analyses.ok
        and bool((analyses.summary or {}).get("tables") or empty_tables(analyses)))


def read_these(analyses: Optional[Artifact], audit: Optional[Artifact]) -> bool:
    """Whether `audit` is an OK audit of these very analyses (`summary["analyses_read"]`)."""
    return audit is not None and audit.ok and analyses is not None and (
        (audit.summary or {}).get("analyses_read") == analyses.fingerprint)


def has_unreadable(analyses: Optional[Artifact]) -> bool:
    """Whether these analyses left a table unread because nu's answer could not be read."""
    from ingestion_workflow.services.create_analyses import UNREADABLE_ANSWER

    return unread_article(analyses) or any(
        why.startswith(UNREADABLE_ANSWER) for why in empty_tables(analyses).values())


def audit_unread(analyses: Optional[Artifact], audit: Optional[Artifact]) -> Dict[str, str]:
    """{table: why} of the tables nu left unread that the current audit (`read_these`) did
    not fill: the analyses' own unread tables, or for an `unread_article` the audit's."""
    current = read_these(analyses, audit)
    if unread_article(analyses):
        return dict((audit.summary or {}).get("unread") or {}) if current else {}
    unread = dict(((analyses.summary or {}) if analyses is not None else {}).get("unread") or {})
    filled = ((audit.summary or {}).get("filled") or {}) if current else {}
    return {t: why for t, why in unread.items() if t not in filled}


def lost_coordinates(analyses: Optional[Artifact], uploaded: bool) -> bool:
    """An article uploaded before whose analyses hold no table, though nu left one empty: its
    tables' coordinates are lost unless a reading here finds them."""
    return (uploaded and analyses is not None and analyses.ok
            and not (analyses.summary or {}).get("tables") and bool(empty_tables(analyses)))


def current_audit(analyses: Optional[Artifact], audit: Optional[Artifact]) -> Optional[str]:
    """Why the audit of these analyses cannot be read in their place yet, or None when it can.

    None too when there is nothing to audit (`auditable`). Analyses that failed on unreadable
    answers (`unread_article`) wait for it too: it reads their tables in their place."""
    if not auditable(analyses):
        return None
    if audit is None or not audit.ok:
        return "its tables wait for the audit stage"
    if (audit.summary or {}).get("analyses_read") != analyses.fingerprint:
        return "its audit read earlier analyses: it waits for the audit stage"
    return None


@dataclass
class _Table:
    """One table of an article's analyses, prepared on the stage's thread."""

    key: str
    stored: Dict[str, Any]
    table: Optional[ExtractedTable]
    source: str
    candidate: str = ""
    region: bool = False
    #: Some analysis is named by a bare label (`context.short_named`).
    short_named: bool = False
    #: Why nu left this table empty (`empty_tables`); None for a table with analyses.
    empty: Optional[str] = None
    #: An empty table of an article whose coordinates nu lost: read whatever `coordinate_table`
    #: says.
    lost: bool = False


@dataclass
class _Article:
    work: Work
    payload: Dict[str, Any]
    title: str
    identifier: Any
    tables: List[_Table] = field(default_factory=list)
    earlier: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    #: For a region-split table's context: the article's sentences, captions cut out; its
    #: methods sentences on seeds, ROIs or sides; its 27B record.
    sentences: List[str] = field(default_factory=list)
    methods: List[str] = field(default_factory=list)
    record: Optional[Dict[str, Any]] = None


def _xyz(point) -> Optional[tuple]:
    """A point's x, y, z as `table.parse` keys them."""
    try:
        return tuple(round(float(v), 1) for v in point[:3])
    except (TypeError, ValueError):
        return None


def _point_count(answer: Any) -> int:
    """How many points an answer (`{"analyses": [...]}`, or its JSON) holds."""
    if isinstance(answer, str):
        try:
            answer = json.loads(answer)
        except ValueError:
            return 0
    if not isinstance(answer, dict):
        return 0
    return sum(len(a.get("points") or []) for a in answer.get("analyses") or []
               if isinstance(a, dict))


class AuditStage:
    name = "audit"
    requires = "analyses"
    #: Analyses that hold no table have nothing to audit: `current_audit` reads them as they are.
    requires_flag = "tables"

    def __init__(self, settings) -> None:
        self.settings = settings
        self._client = None
        self._fallback = None
        self._builder = None
        #: The articles of the last plan whose coordinates nu lost (`lost_coordinates`).
        self._lost: set = set()

    @staticmethod
    def also_selects(catalog) -> set:
        """Articles whose analyses hold no table but left one empty, or failed on unreadable
        answers: the `tables` flag drops them, and they are the ones `lost_coordinates`, the
        empty-table reads and `unread_article` are for."""
        return catalog.article_ids_with_empty_tables("analyses", UNREADABLE_FAILURE)

    def client(self):
        if self._client is None:
            from ingestion_workflow.services.table_audit.client import REPLY_SCHEMA, AuditClient

            self._client = AuditClient(self.settings, reply_schema=REPLY_SCHEMA)
        return self._client

    def fallback(self):
        if self._fallback is None:
            from ingestion_workflow.services.table_audit.client import (
                CodexFallbackClient,
                FallbackClient,
            )

            route = getattr(self.settings, "audit_fallback_route", "portkey")
            self._fallback = (CodexFallbackClient if route == "codex"
                              else FallbackClient)(self.settings)
        return self._fallback

    def builder(self):
        if self._builder is None:
            from ingestion_workflow.services.create_analyses import CreateAnalysesService

            self._builder = CreateAnalysesService.without_client(self.settings)
        return self._builder

    def fingerprint_for(self, analyses: Artifact, lost: bool = False) -> str:
        """The analyses it read, and everything that decides which tables are read, how, by
        whom, and what is kept of the replies; `LOST_VERSION` for an article whose coordinates
        nu lost (`lost_coordinates`), and only then; `NULL_VERSION` for an article with a table
        nu left empty (`empty_tables`, or an `unread_article`'s), and only then;
        `UNREAD_VERSION` for an `unread_article`, and only then; `FILL_VERSION` for an article
        with a table nu could not read (`has_unreadable`) when the fallback is set."""
        from ingestion_workflow.services.table_audit.client import SAMPLING
        from ingestion_workflow.services.table_audit.context import CONTEXT_VERSION
        from ingestion_workflow.services.table_audit.gate import GATE_VERSION
        from ingestion_workflow.services.table_audit.prompt import PROMPT_VERSION
        from ingestion_workflow.services.table_audit.selector import selector_version

        s = self.settings
        return fingerprint(
            "audit", AUDIT_VERSION, PROMPT_VERSION, GATE_VERSION, selector_version(),
            s.audit_min_score, CONTEXT_VERSION, s.audit_context,
            s.audit_model, json.dumps(SAMPLING, sort_keys=True),
            s.audit_reply_budget, s.audit_max_model_len, MAX_TABLE_CHARS,
            s.audit_retry_reply_budget, s.audit_fallback_model,
            s.audit_fallback_reply_budget if s.audit_fallback_model else None,
            s.audit_fallback_reasoning_effort if s.audit_fallback_model else None,
            s.audit_fallback_route if s.audit_fallback_model else None,
            *((LOST_VERSION,) if lost else ()),
            *((NULL_VERSION,) if empty_tables(analyses) or unread_article(analyses) else ()),
            *((UNREAD_VERSION,) if unread_article(analyses) else ()),
            *((FILL_VERSION,) if s.audit_fallback_model and has_unreadable(analyses) else ()),
            upstream=analyses.fingerprint,
        )

    def plan(
        self,
        ctx: Context,
        refs: Sequence[ArticleRef],
        artifacts: Dict[str, Dict[str, Artifact]],
        upstream: Dict[str, Dict[str, Artifact]],
    ) -> StagePlan:
        from ..stage import NO_TEXT

        plan = StagePlan(stage=self.name)
        ids = [ref.id for ref in refs]
        attempts = ctx.catalog.attempt_counts(ids, self.name, "")
        uploaded = ctx.catalog.article_ids_ever_uploaded(NO_TEXT) & set(ids)
        self._lost = set()
        for ref in refs:
            parent = upstream.get(ref.id, {}).get("")
            existing = artifacts.get(ref.id, {}).get("")
            if (parent is not None and parent.status is Status.FAILED
                    and not unread_article(parent)):
                take_back_or_block(plan, ref, parent, existing)
                continue
            if not auditable(parent):
                # No tables read, or none that hold analyses (prose only, or nothing): the
                # stages after read the analyses as they are (`current_audit`).
                plan.add_skipped(ref, "no tables")
                continue
            if not (self.settings.audit_api_base or self.settings.audit_servers_file):
                plan.wait(ref, NO_SERVER)
                continue
            lost = lost_coordinates(parent, ref.id in uploaded)
            if lost:
                self._lost.add(ref.id)
            fp = self.fingerprint_for(parent, lost=lost)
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
        triaged = ctx.catalog.artifacts(ids, "triage")
        extractions = ctx.catalog.artifacts(ids, "extract")
        metadata = ctx.catalog.artifacts(ids, "metadata")
        earlier = ctx.catalog.artifacts(ids, self.name)
        recorded = (ctx.catalog.artifacts(ids, "record") if self.settings.audit_context else {})
        jobs = []
        for work in works:
            prepared = self._prepare(ctx, work, triaged.get(work.article_id, {}).get(""),
                                     extractions.get(work.article_id, {}),
                                     metadata.get(work.article_id, {}).get(""),
                                     earlier.get(work.article_id, {}).get(""),
                                     recorded.get(work.article_id, {}))
            if isinstance(prepared, Outcome):
                yield prepared
            else:
                jobs.append(prepared)
        if not jobs:
            return
        # One job per table, not per article: a batch then waits on its longest table, not
        # its article with the most tables read one after another. The longest tables go first
        # (`_size`): they take longest to answer, so started last they would leave the server
        # idle at the batch's end, and started first they show at once whether the server's KV
        # cache holds the longest prompts at full concurrency.
        with ThreadPoolExecutor(max_workers=max(1, self.settings.audit_workers)) as pool:
            pairs = sorted(((job, t) for job in jobs for t in job.tables),
                           key=lambda pair: -self._size(pair[1]))
            futures = {(id(job), t.key): pool.submit(self._read, job, t) for job, t in pairs}
            reads = [(job, [(t, futures[(id(job), t.key)]) for t in job.tables])
                     for job in jobs]
            for job, tables in reads:
                outcome = alone(self.name, job.work, partial(self._audit, job, tables))
                if outcome.status is Status.OK:
                    records = outcome.summary.pop("_records")
                    outcome.summary["records"] = ctx.catalog.blobs.put(records)
                yield outcome

    def _prepare(self, ctx: Context, work: Work, triage: Optional[Artifact],
                 extractions: Dict[str, Artifact], metadata: Optional[Artifact],
                 earlier: Optional[Artifact], recorded: Dict[str, Artifact]):
        """The article's tables and what the auditor reads beside them, read on this thread;
        or its failure."""
        unread = unread_article(work.upstream)
        payload = {} if unread else ctx.payload(work.upstream)
        if payload is None:
            return Outcome.failure(work.article_id, self.name, "", "the analyses payload is gone",
                                   fingerprint=work.fingerprint)
        extraction = AnalysesStage._extraction_for(extractions, triage) if triage else None
        found = ctx.payload(extraction) if extraction is not None else None
        content = ExtractedContent.from_dict(found) if found else None
        tables = {t.table_id: t for t in (content.tables if content else [])}
        source = (triage.summary or {}).get("source", "") if triage else ""
        read = metadata_read(ctx.payload(metadata)
                             if metadata is not None and metadata.ok else None)
        title = str(read["title"] or "")
        records = ((earlier.summary or {}).get("records") if earlier is not None else None)
        job = _Article(work=work, payload=payload, title=title,
                       identifier=work.ref.identifier,
                       earlier=(ctx.catalog.blobs.get(records) or {}) if records else {})
        from ingestion_workflow.services.supplements import is_supplementary
        from ingestion_workflow.services.table_audit import answer, context

        for key, stored in payload.items():
            if key in PROSE_KEYS:
                continue
            table = tables.get(key)
            kind = "supplement" if table is not None and is_supplementary(table) else source
            cand = answer.candidate(stored)
            region = table is not None and context.region_split(cand, table.caption, table.footer)
            job.tables.append(_Table(key=key, stored=stored, table=table, source=kind,
                                     candidate=cand, region=region,
                                     short_named=context.short_named(cand)))
        from ingestion_workflow.services.naming import sanitize_table_id

        order = {t.table_id: i for i, t in enumerate(content.tables if content else [])}
        empties = (self._unread_tables(triage, content) if unread
                   else empty_tables(work.upstream))
        for key, why in empties.items():
            table = tables.get(key)
            if key in payload or table is None:
                continue
            kind = "supplement" if is_supplementary(table) else source
            slug = f"{content.slug}::{sanitize_table_id(table.table_id, order[key])}"
            job.tables.append(_Table(key=key, stored={"slug": slug, "analyses": []}, table=table,
                                     source=kind, candidate=EMPTY_ANSWER, empty=why,
                                     lost=work.article_id in self._lost))
        if self.settings.audit_context and any(t.region for t in job.tables):
            text = self._text(ctx, content)
            job.sentences = context.sentences(text, [t.caption for t in tables.values()])
            job.methods = context.methods(text)
            record = next((a for a in recorded.values() if a.ok), None)
            job.record = ctx.payload(record) if record is not None else None
        return job

    def _unread_tables(self, triage: Optional[Artifact],
                       content: Optional[ExtractedContent]) -> Dict[str, str]:
        """The tables of an `unread_article` nu could not read: the ones the analyses stage
        sends nu (triage passed them, `AnalysesStage.execute`) that do not repeat another
        table's numbers (`CreateAnalysesService._redundant`), which it would have read; it
        read none."""
        from ingestion_workflow.services.create_analyses import UNREADABLE_ANSWER

        if content is None or triage is None:
            return {}
        passed = set((triage.summary or {}).get("passed_tables") or [])
        sent = [t for t in content.tables if t.table_id in passed]
        repeats = self.builder()._redundant(sent, content.slug)
        return {t.table_id: UNREADABLE_ANSWER for t in sent if t.table_id not in repeats}

    @staticmethod
    def _text(ctx: Context, content: Optional[ExtractedContent]) -> str:
        """The article's main text (supplements cut off), or "" when it has none."""
        if content is None:
            return ""
        path = ctx.recorded_path(str(content.base_text_path or content.full_text_path or ""))
        try:
            return path.read_text(errors="replace") if path else ""
        except OSError:
            return ""

    def _context(self, job: _Article, t: _Table) -> str:
        """The context block of region-split table `t` (`table_audit.context`)."""
        from ingestion_workflow.services.table_audit import context

        found = context.label(t.table.caption, t.table.table_number, t.source == "supplement")
        return context.user_context(context.citing(found, job.sentences), job.methods,
                                    context.record_analyses(job.record, t.key, found))

    @staticmethod
    def _size(t: _Table) -> int:
        """The table's stored markup in bytes, which orders the reads; 0 when it is not there."""
        try:
            return os.path.getsize(t.table.raw_content_path) if t.table is not None else 0
        except (OSError, TypeError):
            return 0

    def _read(self, job: _Article, t: _Table):
        """(`_table`'s record, its counts) for one table, on the pool."""
        counts: Dict[str, int] = {}
        return self._table(job, t, counts), counts

    def _audit(self, job: _Article, tables) -> Outcome:
        """The article's outcome from its tables' reads (`_read` futures): what the gate allowed
        in place. A table's `ModelUnavailable` or error is raised here, for the article."""
        out = dict(job.payload)
        records: Dict[str, Any] = {}
        filled: Dict[str, str] = {}
        counts = {"tables_seen": 0, "smelly": 0, "chosen": 0, "asked": 0, "reused": 0}
        outcomes: Dict[str, int] = {}
        for t, future in tables:
            record, seen = future.result()
            for k, v in seen.items():
                counts[k] = counts.get(k, 0) + v
            if record is None:
                continue
            records[t.key] = record
            outcomes[record["outcome"]] = outcomes.get(record["outcome"], 0) + 1
            if record["outcome"] == ACCEPTED:
                rebuilt = record.pop("_collection")
                if rebuilt.analyses:
                    out[t.key] = rebuilt.to_dict()
                    if t.empty:
                        from ingestion_workflow.services.create_analyses import table_reading

                        filled[t.key] = table_reading(rebuilt)
                else:
                    out.pop(t.key, None)
        changed = out != job.payload
        unread = ({t.key: t.empty for t in job.tables if t.empty and t.key not in out}
                  if unread_article(job.work.upstream) else {})
        coordinates = sum(len(a.get("coordinates") or []) for c in out.values()
                          for a in (c or {}).get("analyses") or [])
        return Outcome(
            article_id=job.work.article_id, stage=self.name, source="", status=Status.OK,
            fingerprint=job.work.fingerprint, payload=out,
            summary={
                "tables": sum(1 for c in out.values() if (c or {}).get("analyses")),
                "coordinates": coordinates,
                "analyses_read": job.work.upstream.fingerprint,
                "basis": job.work.fingerprint if changed else job.work.upstream.fingerprint,
                **counts,
                "outcomes": outcomes,
                "accepted": sorted(k for k, r in records.items() if r["outcome"] == ACCEPTED),
                **({"filled": filled} if filled else {}),
                **({"unread": unread} if unread else {}),
                "_records": records,
            },
        )

    @staticmethod
    def _took(record: Dict[str, Any], reader: str, budget: int, reply) -> None:
        """Note one reply in `record`, and make it the table's reply."""
        from ingestion_workflow.services.table_audit.reply import final_object

        record.setdefault("tries", []).append({
            "reader": reader, "max_tokens": budget, "finish": reply.finish,
            "completion_tokens": reply.completion_tokens, "seconds": reply.seconds})
        record.update(reply=final_object(reply.content) if reply.finish != "length" else None,
                      finish=reply.finish, reader=reader)

    @staticmethod
    def _null_fill(item: Dict[str, Any], analyses: List[Dict[str, Any]]) -> bool:
        """A fill of a null-only table (`context.null_only`) the gate keeps although it holds no
        point: one analysis or more, each named as the table, its caption or footer prints it."""
        from ingestion_workflow.services.table_audit.context import printed_name

        texts = (item["table_serialised"], item["caption"], item["footer"])
        return bool(analyses) and all(
            isinstance(a, dict) and printed_name(str(a.get("name") or ""), *texts)
            for a in analyses)

    def _table(self, job: _Article, t: _Table, counts: Dict[str, int]) -> Optional[Dict[str, Any]]:
        """One table's record when it was chosen; None when it was not, or cannot be read.
        `counts` is the table's own, filled with what happened to it."""
        from ingestion_workflow.services.create_analyses import (
            UNREADABLE_ANSWER,
            CreateAnalysesService,
        )
        from ingestion_workflow.services.table_audit import prompt, selector

        if t.table is None or not t.table.raw_content_path:
            return None
        try:
            markup = self.builder()._read_table_content(t.table)
        except (FileNotFoundError, OSError):
            return None
        counts["tables_seen"] = 1
        st = self.settings
        serialised = CreateAnalysesService._serialise(markup, t.key)
        #: A table nu could not read goes to the fallback when the auditor does not fill it
        #: (`UNFILLED`), or cannot read it for its length (`TOO_LONG`).
        unread = bool(t.empty and t.empty.startswith(UNREADABLE_ANSWER))
        too_long = len(serialised) > MAX_TABLE_CHARS
        if too_long:
            counts["too_long"] = 1
            if not (unread and st.audit_fallback_model):
                return None
        cand = t.candidate
        item = {"title": job.title, "caption": t.table.caption or "",
                "footer": t.table.footer or "", "table_serialised": serialised,
                "candidate": cand, "source": t.source,
                "table_id": t.key}
        printed = None
        null = False
        # A table the audit read before stays read: its reply is reused while its request is the
        # same, and judged by the current gate. A change to how tables are read (2026-12-11: the
        # table reader moved to nspond_tables) would otherwise drop accepted fixes of tables
        # it no longer finds smelly, e.g. eoi5edce3kyt's t5 and t6.
        before = job.earlier.get(t.key)
        if t.empty:
            from ingestion_workflow.services.table_audit.context import coordinate_table, null_only
            from ingestion_workflow.services.table_audit.table import parse

            counts["empty_seen"] = 1
            null = null_only(serialised, item["caption"], item["footer"])
            # A table whose answer could not be read is read whatever it looks like, if a reader
            # takes its length (one over `MAX_TABLE_CHARS` needs the fallback, above): of the empty
            # CogSynth tables the audit passed over on 2026-12-11, coordinate tables whose
            # caption names no coordinates (za2ruew2gtou, yfavtepfkdgv) were such.
            if not (t.lost or null or unread or before is not None
                    or coordinate_table(serialised, item["caption"], item["footer"])):
                return None
            counts["lost"] = int(t.lost)
            printed = parse(serialised).stated
            counts["empty"] = 1
            item["empty"] = t.empty
            if null:
                counts["null_only"] = 1
                item["null_only"] = True
            found, smells = {}, []
        else:
            found = selector.features(item)
            smells = selector.smelly(found)
            counts["smelly"] = int(bool(smells))
            if not (t.region or t.short_named or before is not None
                    or selector.chosen(found, self.settings.audit_min_score)):
                return None
            if t.short_named:
                counts["short_named"] = 1
                item["short_named"] = True
        counts["chosen"] = 1
        if t.region:
            counts["region"] = 1
            if self.settings.audit_context:
                item["context"] = self._context(job, t)
        system, modules = prompt.system_prompt(item)
        user = prompt.user_message(item)
        client = self.client()
        # The auditor's reading: its first request and its retry, a different one of either a
        # different reading, never reused for this one. The fallback is not part of it: it is
        # asked after, only for a reply with nothing to read or a table nu could not read that
        # the auditor did not fill, so turning it on reuses every reply the auditor gave and
        # asks the fallback for the rest. ("fallback" stays in the key as null, so the keys of
        # replies recorded with no fallback set still match.)
        asked = {"request": client.request(system, user), "retry": st.audit_retry_reply_budget,
                 "fallback": None}
        key = hashlib.sha256(json.dumps(asked, sort_keys=True).encode()).hexdigest()
        record: Dict[str, Any] = {"key": key, "smells": smells, "modules": modules,
                                  "region": t.region,
                                  **({"short_named": True} if t.short_named else {}),
                                  **({"empty": t.empty} if t.empty else
                                     {"score": round(selector.score(found), 3)}),
                                  **({"lost": True} if t.lost else {}),
                                  **({"null_only": True} if null else {}),
                                  **({"too_long": True} if too_long else {})}
        if before is not None and before.get("key") == key and before.get("outcome") != ERROR:
            counts["reused"] = 1
            for name in ("reply", "finish", "reader", "tries", "fallback_error", "fallback_for",
                         "auditor_outcome"):
                if name in before:
                    record[name] = before[name]
        elif too_long:
            # Past the auditor's context: only the fallback reads it.
            record.update(tries=[], reply=None, finish=None, reader=None)
        else:
            counts["asked"] = 1
            record["tries"] = []
            retry = st.audit_retry_reply_budget
            budgets = [None] + ([retry] if retry else [])
            for budget in budgets:
                if budget:
                    counts["retried"] = 1
                try:
                    reply = client.ask(system, user, max_tokens=budget)
                except ModelUnavailable:
                    raise
                except Exception as exc:  # noqa: BLE001 - this table's answer stands; asked again next run
                    record.update(outcome=ERROR, error=f"{type(exc).__name__}: {exc}"[:300])
                    return record
                self._took(record, st.audit_model, client.budget(system, user, budget), reply)
                if reply.finish != "length":
                    break
        judge = partial(self._judge, record, job, t, item, printed, null)
        judge()
        # The fallback reads what the auditor left: a reply cut off at every budget it has, one
        # with no verdict to read, a table too long for it, or a table nu could not read that it
        # did not fill (James, 2026-12-10); and a "fixed" with no answer object to read (James,
        # 2026-12-12: 7 of the first 11,900 tables, 3 of them real fixes, 5x5iumbslavz's
        # table-2 among them). A fallback that cannot be asked leaves the table as the auditor
        # left it, and is asked on the next run.
        why = (record["outcome"]
               if record["outcome"] in (CUT_OFF, NO_VERDICT, TOO_LONG, BAD_TARGET) else UNFILLED if unread and record["outcome"] != ACCEPTED else None)
        if why and st.audit_fallback_model and record.get("reader") != st.audit_fallback_model:
            from ingestion_workflow.services.table_audit.client import FallbackUnavailable

            record.pop("fallback_error", None)
            try:
                reply = self.fallback().ask(system, user)
            except FallbackUnavailable as exc:
                record.update(fallback_error=str(exc)[:300], fallback_for=why)
                counts["fallback_unavailable"] = 1
                return record
            counts["fallback"] = 1
            record.update(fallback_for=why, auditor_outcome=record["outcome"])
            self._took(record, st.audit_fallback_model,
                       getattr(self.fallback(), "max_tokens", None), reply)  # codex: no cap
            judge()
        self._keep_earlier(record, before, t.candidate, judge, counts)
        return record

    @staticmethod
    def _keep_earlier(record: Dict[str, Any], before: Optional[Dict[str, Any]], cand: Any,
                      judge: Callable[[], None], counts: Dict[str, int]) -> None:
        """Keep the earlier reply when this one would leave the table with no coordinates and the
        earlier one gave it some (James, 2026-12-12). Of 857 tables asked again after the
        prompt changed, 17 lost every point an earlier audit had read; every one of those points
        is printed in its table. The earlier reply is judged by the current gate, and kept only
        if it passes."""
        if (before is None or before.get("outcome") != ACCEPTED
                or record.get("outcome") == ACCEPTED
                or _point_count(cand) or not _point_count(before.get("after"))):
            return
        new, outcome = dict(record), record.get("outcome")
        for name in ("reply", "finish", "reader", "tries", "fallback_for", "auditor_outcome",
                     "fallback_error"):
            record.pop(name, None)
            if name in before and name != "fallback_error":
                record[name] = before[name]
        judge()
        if record.get("outcome") == ACCEPTED:
            record["kept_earlier"] = outcome
            counts["kept_earlier"] = 1
        else:
            record.clear()
            record.update(new)

    def _judge(self, record: Dict[str, Any], job: _Article, t: _Table, item: Dict[str, Any],
               printed: Optional[set], null: bool) -> None:
        """Set `record["outcome"]` from its reply: what the gate keeps of it, and why not."""
        from ingestion_workflow.services.table_audit import answer
        from ingestion_workflow.services.table_audit.gate import gate
        from ingestion_workflow.services.table_audit.reply import as_target, canon

        for name in ("outcome", "gate", "error", "_collection", "before", "after"):
            record.pop(name, None)
        serialised, cand = item["table_serialised"], t.candidate
        obj = record["reply"]
        if record.get("too_long") and record.get("reader") is None:
            record["outcome"] = TOO_LONG
        elif record["finish"] == "length":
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
                return
            if canon(fixed) == canon(cand):
                record["outcome"] = UNCHANGED
                return
            analyses = json.loads(fixed)["analyses"]
            points = [p for a in analyses for p in a.get("points") or []]
            why = gate(serialised, cand, fixed) or (
                EMPTIES if not points and not (null and self._null_fill(item, analyses))
                else None) or (
                OFF_COLUMNS if printed is not None and not all(
                    _xyz(p) in printed for p in points) else None)
            if why:
                record.update(outcome=REJECTED, gate=why)
                return
            try:
                rebuilt = answer.collection(fixed, t.table, t.stored, job.identifier, t.key,
                                            self.builder())
            except Exception as exc:  # noqa: BLE001 - this table's answer stands
                record.update(outcome=BAD_TARGET, error=f"{type(exc).__name__}: {exc}"[:300])
                return
            record.update(outcome=ACCEPTED, _collection=rebuilt, before=cand, after=fixed)
