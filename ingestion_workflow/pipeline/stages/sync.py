"""Materialise articles into the ns-pond tree pondie reads, with the parse upload sends."""

from __future__ import annotations

import dataclasses
import logging
import re
import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

from study_schema.models.paper_parse import CopyVersion

from ingestion_workflow.catalog import ArticleRef, Artifact, Outcome, Status, fingerprint
from ingestion_workflow.models import (
    AnalysisCollection,
    ArticleExtractionBundle,
    DownloadCopy,
    DownloadResult,
    DownloadSource,
    ExtractedContent,
)
from ingestion_workflow.models.analysis import PROSE, SUPPLEMENT_PROSE
from ingestion_workflow.models.metadata import ArticleMetadata
from ingestion_workflow.services import nspond, paper_parse
from ingestion_workflow.utils.preprints import is_preprint_doi

from .. import exclusions as excl
from ..plan import StagePlan, Work
from ..stage import NO_TEXT, Context, is_take_back, take_back_or_block, taken_back
from .extract import READ_FROM_BAD_PAGE, read_from, read_from_bad_page
from .roles import RolesStage, refuse_unassigned, with_roles

logger = logging.getLogger(__name__)

#: 2: stage1 points carry `sign` and `is_subpeak`.
#: 3: parse/parsed_paper.json and parse/coordinate_parse.json beside stage1.
#: 4: the sign split follows study_schema.statistics and is declared, not named.
#: 5: the parsed paper's links, from the links and linkprobe stages.
#: 6: each link's occurrences, and the references stage's list they name.
SYNC_VERSION = 6

#: Why an article neurostore holds no base study for waits for sync: the ingester finds
#: or creates one by doi, pmid or pmcid, and the article has none of them.
NO_IDENTIFIER = "no neurostore base study id, and no doi, pmid or pmcid to create one by"

#: Beside the ns-pond tree: `<ns_pond_root>-new/<article_id>/` holds the copy of an article
#: neurostore holds no base study for yet. Upload sends its parse and the ingester creates
#: the base study; the next sync writes the article into the tree under that id and
#: removes this copy. pondie reads only the tree, so it sees no directory not named by one.
NEW_ARTICLES = "-new"

#: Why a paper is not synced: PubMed lists it as a retraction notice, not a study.
RETRACTION_NOTICE = "retraction notice"

#: Why a paper is not synced: it is a meeting's abstracts published as one item (a poster
#: session, an abstract book), whose coordinates belong to hundreds of unrelated studies.
COMPILATION = "conference abstract compilation"

_MEETING = (r"(meeting|congress|conference|symposium|convention|workshop|festival|summit"
            r"|forum|colloquium)")
_COLLECTIVE = (r"(posters?|poster\s+(presentations|sessions?(\s+abstracts)?|abstracts)"
               r"|oral\s+(presentations|sessions|abstracts)|platform\s+presentations"
               r"|((meeting|conference|congress|symposia)\s+)?abstracts|panels|symposia|awards"
               r"|free\s+communications|late[-\s]breaking\s+abstracts)")
_WEEKDAY = r"(sunday|monday|tuesday|wednesday|thursday|friday|saturday)"
#: What may follow a collective name in a compilation's title: nothing, a number or a
#: session numeral, a code ("PP01-M01"), a weekday, or a phrase naming what it collects.
#: Never a verb: "Posters in the waiting room increase uptake" is a study.
_THEN = (rf"(?=\W*$|[\s,(–—-]+(\d|[IVX]+(\b|[A-Z][a-z])|[A-Z]+\d|(of|from|for|at|by|presented"
         rf"|accepted|and|to|{_WEEKDAY})\b))")
#: What every compilation's title names, unless it is three words or fewer ("Posters",
#: "Poster Session II"): the meeting, its year or edition, a weekday, or its sessions.
_MEETING_NAMED = re.compile(
    rf"\b{_MEETING}s?\b|\b(19|20)\d\d\b|\b\d+(st|nd|rd|th)\b|\b{_WEEKDAY}\b|\bsessions?\b",
    re.I)
#: What in a title says the item is a whole meeting's abstracts, each by name, tried in turn.
#: Measured on the production catalog of 2026-11-26 (PR description).
COMPILATION_TITLES = (
    ("a collective name alone", re.compile(rf"^{_COLLECTIVE}{_THEN}", re.I)),
    ("a poster session", re.compile(
        rf"\bposter\s+(sessions?(\s+abstracts)?|presentations|abstracts){_THEN}", re.I)),
    ("a meeting's abstracts", re.compile(
        rf"(^|[:–—]\s*)(\w+\W+){{0,2}}abstracts\s+(of|from|for|presented\s+at)\b.{{0,120}}"
        rf"\b{_MEETING}|\b{_MEETING}\W+(late[-\s]breaking\s+)?abstracts\W*$", re.I)),
    ("a meeting's proceedings", re.compile(
        rf"^(\w+\W+){{0,3}}proceedings\s+(of|to|from)\b.{{0,120}}\b{_MEETING}", re.I)),
    ("a meeting's programme", re.compile(
        rf"^(final\s+)?program(me)?\s*(,|:|and\s+abstracts\b|of\s+the\b).{{0,80}}\b{_MEETING}",
        re.I)),
    ("a meeting's name alone", re.compile(
        rf"^(\d+(st|nd|rd|th)\s+)?annual\s+{_MEETING}\s+of\s+the\b[^:]*$", re.I)),
    ("a meeting's section", re.compile(
        rf":\s*{_COLLECTIVE}\W*$|\b{_MEETING}\s*:\s*{_COLLECTIVE}(,|{_THEN})", re.I)),
)
#: One abstract's own number: "Poster 261: ...", "IC-P-088: ...", "P127: ...", "NR 5 - ...",
#: or the number alone ("Poster 68"). Case-sensitive, so a date ("2024: Posters") is not one.
_ABSTRACT_NUMBER = re.compile(
    r"(\b[Pp]oster|\b[Aa]bstract)\s*(#|[Nn]o\.?|[Nn]umber\s*:)?\s*[A-Z]{0,4}\s?\d+"
    r"\s*([:–-]\s*\w|$)"
    r"|\b[A-Z]{1,4}(-[A-Z])?-?\d{1,4}([-.]\d{1,4}){0,3}\s*:\s*\w")
#: Words of a paper that studies abstracts, which a compilation's title never holds:
#: "An Analysis of the Abstracts Presented at the Annual Meetings of ...".
_STUDY_WORDS = re.compile(
    r"\b(analy[sz](is|es|ed|ing)|publications?|published|registration|registered|reporting"
    r"|reported|distribution|predict\w*|reviews?|comparisons?|compared|trends?|quality|bias"
    r"|rates?|characteristics|outcomes?|surveys?|assessments?|evaluations?|fate|become|becomes"
    r"|cited|citations?|proportions?|accuracy|discrepanc\w*|consistency|agreement|completeness"
    r"|adherence|transparency|reproducib\w*)\b", re.I)


def compilation_of(title: Optional[str]) -> Optional[str]:
    """What in `title` names a meeting's abstracts published as one item, or None.

    A single abstract under its own number ("Poster 261: ...") is a study, whatever its
    title also says of the meeting, and so is a paper about abstracts."""
    title = re.sub(r"\s+", " ", title or "").strip(" \t.\"'“”‘’")
    if not title or _ABSTRACT_NUMBER.search(title) or _STUDY_WORDS.search(title):
        return None
    if len(title.split()) > 3 and not _MEETING_NAMED.search(title):
        return None
    return next((why for why, pattern in COMPILATION_TITLES if pattern.search(title)), None)


#: Why an article waits for sync: the stage roles reads took its sets back, and roles has
#: not. Roles takes them back on its next run, unless the article was ever uploaded: that
#: one keeps its earlier sets (`selection._gated`) until a person decides.
TAKEN_BACK_BEFORE_ROLES = ("{stage} took its sets back ({why}); roles has not: for an "
                           "uploaded article a person decides")

#: Why an article is not synced: another catalog article that reaches sync names the same
#: base study. The ingester keeps one current parse per base study and supersedes what a
#: newer one lacks, so each upload would replace the other's analyses. When one of them is
#: a preprint and exactly one is not, that one is synced; otherwise none is.
SHARED_BASE_STUDY = "shares its neurostore base study with another article"
#: The stages whose records name the base study an article is written under.
BASE_STUDY_STAGES = ("upload", "sync")


def new_articles_root(settings) -> Path:
    root = Path(settings.ns_pond_root)
    return root.parent / f"{root.name}{NEW_ARTICLES}"


def shared_base_studies(ctx: Context, writing: Dict[str, str]) -> Dict[str, Tuple[str, List[str]]]:
    """{article_id: (base study, the other contenders for it)} for the articles in `writing`
    ({article_id: base study}, the ones sync would write now) that are not synced for
    SHARED_BASE_STUDY.

    The contenders for a base study are the articles in `writing` and those whose sync or
    upload record names it and is ok or skipped for SHARED_BASE_STUDY, each grouped by its
    own `known_base_study_ids`. An alias alone is no claim, nor is a take-back or another
    skip: none of them reaches the write, so none sends anything to supersede.
    """
    if not writing:
        return {}
    named = ctx.catalog.articles_naming_base_studies(
        list(writing.values()), BASE_STUDY_STAGES, SHARED_BASE_STUDY)
    others = sorted(set().union(*named.values()) - set(writing))
    found = ctx.catalog.identifiers(others)
    known = {**known_base_study_ids(
        ctx, [ArticleRef(id=i, identifier=found[i]) for i in others]), **writing}
    groups: Dict[str, List[str]] = {}
    for article_id, base in known.items():
        groups.setdefault(base, []).append(article_id)
    groups = {base: sorted(ids) for base, ids in groups.items() if len(ids) > 1}
    preprints = preprints_among(ctx, [i for ids in groups.values() for i in ids])
    out = {}
    for base, ids in groups.items():
        published = [i for i in ids if i not in preprints]
        kept = published[0] if len(published) == 1 else None
        for article_id in ids:
            if article_id in writing and article_id != kept:
                out[article_id] = (base, [i for i in ids if i != article_id])
    return out


def is_preprint(doi: Optional[str], copy: Optional[DownloadCopy]) -> bool:
    """A preprint server's DOI, or text read from the submitted version.

    Not text read from a preprint server: a server can hold the accepted manuscript of a
    journal article, which is the article.
    """
    return is_preprint_doi(doi) or (copy is not None and copy.version is CopyVersion.submitted)


def preprints_among(ctx: Context, ids: Sequence[str]) -> set:
    """The articles of `ids` that are preprints, by DOI or by the download sync's text
    came from."""
    if not ids:
        return set()
    dois = ctx.catalog.identifiers(list(ids))
    extracted = ctx.catalog.artifacts(list(ids), "extract")
    downloads = ctx.catalog.artifacts(list(ids), "download")
    triaged = ctx.catalog.artifacts(list(ids), "triage")
    out = set()
    for article_id in ids:
        found = downloads.get(article_id, {})
        extraction = _synced_extraction(ctx, extracted.get(article_id, {}), found,
                                        triaged.get(article_id, {}).get(""))
        download = (found.get(read_from(extraction.source, extraction))
                    if extraction is not None else None)
        # A download refreshed since the extraction may have failed, and keeps no copy.
        copy = (_copy_of(download)
                if download is not None and download.status is Status.OK else None)
        if is_preprint(dois[article_id].asking_doi, copy):
            out.add(article_id)
    return out


def _copy_of(download: Artifact) -> DownloadCopy:
    summary = download.summary or {}
    if "copy" not in summary:
        raise RuntimeError(
            f"download {download.article_id}/{download.source} records no copy: it was stored "
            "before downloads recorded one; run scripts/backfill_download_copies.py on the "
            "catalog first")
    return DownloadCopy.from_dict(summary["copy"])


def known_base_study_ids(ctx: Context, refs: Sequence[ArticleRef]) -> Dict[str, str]:
    """{article_id: base study id} for the articles neurostore holds a base study for.

    The one an earlier upload wrote to, else the article's neurostore alias, else the
    one an earlier sync named its directory by.
    """
    ids = [ref.id for ref in refs]
    uploaded = ctx.catalog.artifacts(ids, "upload")
    synced = ctx.catalog.artifacts(ids, "sync")
    out = {}
    for ref in refs:
        upload = uploaded.get(ref.id, {}).get("")
        sync = synced.get(ref.id, {}).get("")
        found = (
            ((upload.summary or {}).get("base_study_id")
             if upload is not None and upload.status in (Status.OK, Status.SKIPPED) else None)
            or ref.identifier.neurostore
            or ((sync.summary or {}).get("base_study_id") if sync is not None else None)
        )
        if found:
            out[ref.id] = found
    return out


class SyncStage:
    """Write the corpus copy and the coordinate parse from `space`, before upload sends it.

    Nothing here waits for an upload. The directory and the parse's header name the base
    study neurostore holds for the article (`known_base_study_ids`). An article it holds
    none for is written under `new_articles_root` with no base study in its header, so the
    ingester creates one from its identifiers and its ParsedPaper's bibliography.
    """

    name = "sync"
    requires = "space"
    #: An article whose analyses found nothing is a legitimate `ok` in space, and
    #: selection leaves it out rather than writing nothing.
    requires_flag = "tables"

    def __init__(self, settings) -> None:
        self.settings = settings
        self._synced: List[Tuple[str, ArticleExtractionBundle]] = []
        self._retracted: List[str] = []
        self._written_before: Dict[str, Optional[str]] = {}

    def fingerprint_for(self, upstream: Artifact, base_study_id: Optional[str] = None,
                        excluded=None, notices: Optional[Artifact] = None,
                        metadata: Optional[Artifact] = None,
                        triage: Optional[Artifact] = None,
                        links: Optional[Artifact] = None,
                        linkprobe: Optional[Artifact] = None,
                        references: Optional[Artifact] = None) -> str:
        # The base study is in the parse's header, and the notices are the parsed paper's
        # corrections. A person's exclusions change what is written, so marking a table
        # re-syncs and upload then sends the parse without it. The parse carries the
        # metadata whole, licences included, so its content (the blob's address) goes in:
        # a re-fetch that keeps the metadata's fingerprint can still change its licences.
        # The parse holds triage's meta-analysis mark, publication types and each table's
        # verdict, score and route, so triage's fingerprint goes in. Its links are those of
        # the synced text (`synced_links`), and each one's has_nifti what linkprobe saw: a
        # probe asked again keeps its fingerprint, so its answers go in (not its blob,
        # which a re-check that changed nothing still rewrites).
        # The reference list is the synced text's, which the links' occurrences name.
        links, linkprobe = synced_links(links, linkprobe)
        references = references if references is not None and references.ok else None
        marked = excl.digest(excluded or {})
        return fingerprint(
            "sync", SYNC_VERSION, paper_parse.PAPER_PARSE_VERSION,
            (upstream.summary or {}).get("role_records"), "before upload", base_study_id,
            _answered(notices).fingerprint if _answered(notices) else None,
            *([marked] if marked else []),
            *([metadata.blob] if metadata is not None and metadata.ok else []),
            triage.fingerprint if triage is not None and triage.ok else None,
            links.fingerprint if links is not None else None,
            (linkprobe.summary or {}).get("answers") if linkprobe is not None else None,
            references.fingerprint if references is not None else None,
            upstream=upstream.fingerprint,
        )

    def plan(
        self,
        ctx: Context,
        refs: Sequence[ArticleRef],
        artifacts: Dict[str, Dict[str, Artifact]],
        upstream: Dict[str, Dict[str, Artifact]],
    ) -> StagePlan:
        return self.plan_contended(ctx, refs, artifacts, upstream,
                                   self.contended(ctx, refs, upstream))

    def contended(
        self, ctx: Context, refs: Sequence[ArticleRef], upstream: Dict[str, Dict[str, Artifact]]
    ) -> Dict[str, Tuple[str, List[str]]]:
        """`shared_base_studies` of the articles in `refs` that `plan` would write: space
        ok, roles assigned, not a retraction notice, and a known base study."""
        ids = [ref.id for ref in refs]
        roled = with_roles(ctx, ids)
        _, parents = self._roles_inputs(ctx, ids)
        noticed = ctx.catalog.artifacts(ids, "notices")
        metadata = ctx.catalog.artifacts(ids, "metadata")
        bases = known_base_study_ids(ctx, refs)
        return shared_base_studies(ctx, {
            ref.id: bases[ref.id] for ref in refs
            if ref.id in bases and ref.id in roled
            and not taken_back(parents.get(ref.id, {}).get(""))
            and (spaced := upstream.get(ref.id, {}).get("")) is not None
            and spaced.status is Status.OK
            and not _retraction_notice(_answered(noticed.get(ref.id, {}).get("")))
            and not _compilation(metadata.get(ref.id, {}).get(""))})

    def _roles_inputs(self, ctx: Context, ids: Sequence[str]):
        """The stage roles reads, and its artifacts for `ids`."""
        stage = RolesStage.upstream_for(self.settings)[0]
        return stage, ctx.catalog.artifacts(list(ids), stage)

    def plan_contended(
        self,
        ctx: Context,
        refs: Sequence[ArticleRef],
        artifacts: Dict[str, Dict[str, Artifact]],
        upstream: Dict[str, Dict[str, Artifact]],
        shared: Dict[str, Tuple[str, List[str]]],
    ) -> StagePlan:
        """`plan`, with `contended` worked out already: once for many one-article plans."""
        plan = StagePlan(stage=self.name)
        ids = [ref.id for ref in refs]
        roled = with_roles(ctx, ids)
        parent_stage, parents = self._roles_inputs(ctx, ids)
        prose = ctx.catalog.artifacts(ids, "prose")
        downloads = ctx.catalog.artifacts(ids, "download")
        extracted = ctx.catalog.artifacts(ids, "extract")
        excluded = ctx.catalog.exclusions(ids)
        noticed = ctx.catalog.artifacts(ids, "notices")
        metadata = ctx.catalog.artifacts(ids, "metadata")
        triaged = ctx.catalog.artifacts(ids, "triage")
        linked = ctx.catalog.artifacts(ids, "links")
        probed = ctx.catalog.artifacts(ids, "linkprobe")
        listed = ctx.catalog.artifacts(ids, "references")
        bases = known_base_study_ids(ctx, refs)
        for ref in refs:
            spaced = upstream.get(ref.id, {}).get("")
            existing = artifacts.get(ref.id, {}).get("")
            if spaced is None or spaced.status is not Status.OK:
                take_back_or_block(plan, ref, spaced, existing)
                continue
            if ref.id not in roled:
                plan.block(ref)
                continue
            # Space and roles still hold the sets read before the take-back; never write them.
            parent = parents.get(ref.id, {}).get("")
            if taken_back(parent):
                plan.block(ref, TAKEN_BACK_BEFORE_ROLES.format(stage=parent_stage,
                                                               why=parent.error))
                continue
            base_study_id = bases.get(ref.id)
            identifier = ref.identifier
            notices = _answered(noticed.get(ref.id, {}).get(""))
            if _retraction_notice(notices):
                # A notice can reprint the table it retracts; it is not a study.
                _skip(plan, ref, spaced, existing, RETRACTION_NOTICE, base_study_id)
                continue
            why = _compilation(metadata.get(ref.id, {}).get(""))
            if why:
                _skip(plan, ref, spaced, existing, COMPILATION, base_study_id,
                      f"{COMPILATION}: its title names {why}")
                continue
            if not base_study_id and not (identifier.asking_doi or identifier.pmid
                                          or identifier.pmcid or identifier.preprint_pmids
                                          or identifier.preprint_pmcids):
                _skip(plan, ref, spaced, existing, NO_IDENTIFIER, None)
                continue
            if ref.id in shared:
                base, others = shared[ref.id]
                _skip(plan, ref, spaced, existing, SHARED_BASE_STUDY, base,
                      f"shares base study {base} with {', '.join(others)}", shared_with=others)
                continue
            if read_from_bad_page(prose.get(ref.id, {}).get(""), downloads.get(ref.id, {}),
                                  extracted.get(ref.id, {})):
                plan.block(ref, f"prose {READ_FROM_BAD_PAGE}")
                continue
            triage = triaged.get(ref.id, {}).get("")
            synced = _synced_extraction(ctx, extracted.get(ref.id, {}),
                                        downloads.get(ref.id, {}), triage)
            source = synced.source if synced is not None else None
            fp = self.fingerprint_for(
                spaced, base_study_id, excluded.get(ref.id), notices,
                metadata.get(ref.id, {}).get(""), triage,
                linked.get(ref.id, {}).get(source), probed.get(ref.id, {}).get(""),
                listed.get(ref.id, {}).get(source))
            if ctx.is_fresh(existing, fp):
                plan.add_fresh(ref)
                continue
            plan.pending.append(Work(ref=ref, source="", fingerprint=fp, upstream=spaced))
        return plan

    def execute(self, ctx: Context, works: List[Work]) -> Iterator[Outcome]:
        ids = [work.article_id for work in works]
        extractions = ctx.catalog.artifacts(ids, "extract")
        metadata = ctx.catalog.artifacts(ids, "metadata")
        # The analyses as uploaded: `space` is `analyses` with unknown spaces read in.
        analyses = ctx.catalog.artifacts(ids, "space")
        downloads = ctx.catalog.artifacts(ids, "download")
        triaged = ctx.catalog.artifacts(ids, "triage")
        passages = ctx.catalog.artifacts(ids, "passages")
        # For the coordinate parse: table readings, prose passages, restatements.
        read = ctx.catalog.artifacts(ids, "analyses")
        # The audit's fills of tables nu left empty change those tables' readings.
        audited = (ctx.catalog.artifacts(ids, "audit")
                   if getattr(self.settings, "audit_model", None) else {})
        prose = ctx.catalog.artifacts(ids, "prose")
        resolved = ctx.catalog.artifacts(ids, "resolve")
        noticed = ctx.catalog.artifacts(ids, "notices")
        linked = ctx.catalog.artifacts(ids, "links")
        probed = ctx.catalog.artifacts(ids, "linkprobe")
        listed = ctx.catalog.artifacts(ids, "references")

        excluded = ctx.catalog.exclusions(ids)
        bases = self.base_study_ids(ctx, works)
        for work in works:
            base_study_id = bases.get(work.article_id)
            if self.retracting(work):
                yield self._retract(work, base_study_id)
                continue
            if work.skip is not None:
                error, summary = work.skip
                yield Outcome(article_id=work.article_id, stage=self.name, source="",
                              status=Status.SKIPPED, fingerprint=work.fingerprint, error=error,
                              summary=summary)
                continue
            spaced = analyses.get(work.article_id, {}).get("")
            refused = refuse_unassigned(
                self.name, work, ctx.payload(spaced) if spaced is not None else None
            )
            if refused is not None:
                yield refused
                continue
            try:
                bundle, per_table, files, text_copy = self._assemble(
                    ctx, work, extractions, metadata, analyses, downloads, triaged,
                    excluded.get(work.article_id, {}), prose.get(work.article_id, {}).get(""),
                )
            except LookupError as exc:
                yield Outcome.failure(
                    work.article_id, self.name, "", str(exc), fingerprint=work.fingerprint
                )
                continue
            root, name = self.location(work, base_study_id)
            try:
                target = nspond.write_article(
                    root,
                    name,
                    bundle,
                    per_table,
                    files,
                    overwrite=self.settings.sync_overwrite,
                    stage1=False,
                )
            except Exception as exc:
                logger.warning("sync failed for %s: %s", work.article_id, exc)
                yield Outcome.failure(
                    work.article_id, self.name, "", f"{type(exc).__name__}: {exc}",
                    fingerprint=work.fingerprint,
                )
                continue
            inputs = _parse_inputs(
                ctx, work, base_study_id, text_copy, excluded.get(work.article_id, {}),
                {stage: found.get(work.article_id, {}) for stage, found in (
                    ("extract", extractions), ("metadata", metadata), ("space", analyses),
                    ("triage", triaged), ("analyses", read), ("prose", prose),
                    ("resolve", resolved), ("passages", passages), ("notices", noticed),
                    ("links", linked), ("linkprobe", probed), ("references", listed),
                    ("audit", audited))},
                bundle.article_data.source.value,
            )
            if base_study_id:
                self._synced.append((base_study_id, bundle))
            # stage1 (deprecated; nothing reads it but older pondie) follows the parse so
            # its splits name their originals by the parse's keys; it is written whether
            # or not the parse is.
            splits: dict = {}
            try:
                parse = paper_parse.write(target, bundle, per_table, inputs,
                                          overwrite=self.settings.sync_overwrite,
                                          splits=splits)
            except Exception as exc:  # noqa: BLE001 - stage1 is written; the parse is retried
                nspond.write_stage1(target, per_table, self.settings.sync_overwrite)
                logger.warning("parse files failed for %s: %s", work.article_id, exc)
                yield Outcome.failure(
                    work.article_id, self.name, "", f"parse: {type(exc).__name__}: {exc}",
                    fingerprint=work.fingerprint,
                )
                continue
            nspond.write_stage1(target, per_table, self.settings.sync_overwrite, splits)
            yield Outcome(
                article_id=work.article_id,
                stage=self.name,
                source="",
                status=Status.OK,
                fingerprint=work.fingerprint,
                summary={"base_study_id": base_study_id, "path": str(target), **parse,
                         **self.written(work, target)},
            )

    def base_study_ids(self, ctx: Context, works: Sequence[Work]) -> Dict[str, Optional[str]]:
        """{article_id: the base study its directory and parse header are named by}."""
        prior = ctx.catalog.artifacts([work.article_id for work in works], self.name)
        self._written_before = {
            article_id: (found[""].summary or {}).get("path")
            for article_id, found in prior.items() if "" in found}
        return known_base_study_ids(ctx, [work.ref for work in works])

    def location(self, work: Work, base_study_id: Optional[str]) -> Tuple[Path, str]:
        """(root, directory name) the article is written under."""
        if base_study_id:
            return Path(self.settings.ns_pond_root), base_study_id
        return new_articles_root(self.settings), work.article_id

    def written(self, work: Work, target: Path) -> Dict[str, object]:
        """Marks a copy of an article neurostore holds no base study for; once it has one,
        the earlier copy outside the tree goes, since the tree now holds the article."""
        new = new_articles_root(self.settings)
        if Path(target).parent == new:
            return {"new_to_neurostore": True}
        before = Path(self._written_before.get(work.article_id) or target)
        if before != Path(target) and before.parent == new and before.exists():
            shutil.rmtree(before)
            return {"replaces": str(before)}
        return {}

    def retracting(self, work: Work) -> bool:
        """Whether the work takes the article out of the corpus rather than writing it."""
        return is_take_back(work)

    def _move_aside(self, base_study_id: str) -> Optional[Path]:
        """Move the article's directory out of the tree; where it went, if it was there.

        Moved, not deleted: the corpus is not reproducible from the catalog
        alone, so the directory goes to a sibling `<root>-retracted/` tree,
        stamped with the time, where it can be put back by hand.
        """
        root = Path(self.settings.ns_pond_root)
        source = root / base_study_id
        moved = None
        if source.exists():
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            moved = root.parent / f"{root.name}-retracted" / f"{base_study_id}-{stamp}"
            moved.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(source), str(moved))
        self._retracted.append(base_study_id)
        return moved

    def _retract(self, work: Work, base_study_id: Optional[str]) -> Outcome:
        """Take the copy of an article whose analyses were taken back out of the tree.

        No parse is written for it. The copy in the tree is moved aside as `SyncStage`
        moves one; a copy outside it, which neurostore never named, is removed. Recorded
        with the reason the stages before it recorded, so upload sees the take-back.
        """
        reason = work.reason or NO_TEXT
        moved = self._move_aside(base_study_id) if base_study_id else None
        new = new_articles_root(self.settings) / work.article_id
        removed = None
        if new.exists():
            shutil.rmtree(new)
            removed = str(new)
        return Outcome.failure(
            work.article_id, self.name, "", reason, fingerprint=NO_TEXT,
            summary={"base_study_id": base_study_id, "retracted": True, "reason": reason,
                     "moved_to": str(moved) if moved else None,
                     **({"removed": removed} if removed else {})},
        )

    def _assemble(self, ctx, work, extractions, metadata, analyses, downloads, triaged,
                  excluded=None, prose=None):
        extraction = _synced_extraction(
            ctx,
            extractions.get(work.article_id, {}),
            downloads.get(work.article_id, {}),
            triaged.get(work.article_id, {}).get(""),
        )
        if extraction is None:
            raise LookupError("no successful extraction to sync")
        payload = ctx.payload(extraction)
        if payload is None:
            raise LookupError("extraction payload missing from blob store")
        content = ExtractedContent.from_dict(payload)
        source = extraction.source
        content.identifier = work.ref.identifier
        content.slug = work.ref.identifier.slug

        meta_payload = ctx.payload(metadata.get(work.article_id, {}).get(""))
        article_metadata = (
            ArticleMetadata.from_dict(meta_payload)
            if meta_payload
            else ArticleMetadata(title=content.slug)
        )

        analysis_payload = excl.kept(
            ctx.payload(analyses.get(work.article_id, {}).get("")), excluded or {}
        )
        per_table = in_paper_order({
            table_id: AnalysisCollection.from_dict(blob)
            for table_id, blob in analysis_payload.items()
        }, content, ctx.payload(prose) if prose is not None and prose.ok else None)

        files: List[DownloadResult] = []
        download = downloads.get(work.article_id, {}).get(read_from(source, extraction))
        if download is None or download.status is not Status.OK:
            raise LookupError(f"no ok download of the {read_from(source, extraction)} copy "
                              "the text was read from")
        download_payload = ctx.payload(download)
        if download_payload:
            files.append(DownloadResult.from_dict(download_payload))

        return ArticleExtractionBundle(content, article_metadata), per_table, files, (
            paper_parse.held_copy(_copy_of(download), article_metadata, download.source))

    def finish(self) -> None:
        """Write the corpus-level manifest once the run is over."""
        if not self._synced and not self._retracted:
            return
        nspond.write_corpus_manifest(
            self.settings.ns_pond_root / "pmids.tsv", self._synced, drop=self._retracted
        )
        self._synced.clear()
        self._retracted.clear()


def in_paper_order(per_table: Dict[str, AnalysisCollection], content: ExtractedContent,
                   prose: Optional[dict] = None) -> Dict[str, AnalysisCollection]:
    """`per_table` in the paper's order: its main text's tables, the analyses read from its
    main text, its supplements' tables, then those read from its supplements' text. Ids the
    extraction holds no table for follow, in the order they came.

    Tables go in the extraction's order, which puts the supplements' after the paper's,
    except ACE's main-text tables: ACE names each by its printed label (`2`, `2a`,
    `html-table-1` for those it found no label for) and lists them out of the paper's
    order, so they go by label.
    `prose` is the prose stage's payload, whose passages place each prose analysis in the
    text (`_prose_by_part`): one read only from passages in the supplements appended to
    the text (`content.supplements`) goes under SUPPLEMENT_PROSE.

    The blob store keeps a payload's keys sorted, so the analyses come back with a
    supplement's `s1-table-004` before the paper's `t0015`, and neurostore numbers a
    study's analyses in the order they are sent.
    """
    per_table = dict(per_table)
    if PROSE in per_table:
        main, supplement = _prose_by_part(per_table.pop(PROSE), content, prose)
        per_table.update({key: collection for key, collection in (
            (PROSE, main), (SUPPLEMENT_PROSE, supplement)) if collection.analyses})
    by_label = content.source is DownloadSource.ACE
    rank = {PROSE: (1, ()), SUPPLEMENT_PROSE: (3, ())}
    for index, table in enumerate(content.tables):
        supplement = bool((table.metadata or {}).get("supplement"))
        place = _by_label(table.table_id) if by_label and not supplement else (index,)
        rank.setdefault(table.table_id, (2 if supplement else 0, place))
    return dict(sorted(per_table.items(), key=lambda item: rank.get(item[0], (4, ()))))


def _by_label(table_id: str) -> tuple:
    """A sort key putting `2` before `10` and `2a` before `2b` before `3`."""
    return tuple((0, int(part)) if part.isdigit() else (1, part)
                 for part in re.split(r"(\d+)", table_id))


def _prose_by_part(collection: AnalysisCollection, content: ExtractedContent,
                   prose: Optional[dict]) -> Tuple[AnalysisCollection, AnalysisCollection]:
    """`collection`'s analyses read from the main text, and those read only from passages
    in the supplements appended to it, each in the order the text reaches them: by where
    the first passage each was read from starts. The prose stage numbers its passages in
    another order, and analyses of one passage keep the order the stage gave them; one
    with no passage placed goes last.
    """
    supplement = min((e["span"][0] for e in content.supplements or () if e.get("span")),
                     default=None)
    passages = (prose or {}).get("passages") or []

    def spans(analysis) -> List[int]:
        return [passages[i]["span"][0] for i in (analysis.metadata or {}).get("passages") or ()
                if isinstance(i, int) and 0 <= i < len(passages) and passages[i].get("span")]

    placed = sorted(((spans(a), a) for a in collection.analyses),
                    key=lambda item: (not item[0], min(item[0], default=0)))
    in_supplement = [bool(starts) and supplement is not None
                     and all(start >= supplement for start in starts) for starts, _ in placed]
    return (
        dataclasses.replace(collection, analyses=[
            a for (_, a), s in zip(placed, in_supplement) if not s]),
        dataclasses.replace(collection, analyses=[
            a for (_, a), s in zip(placed, in_supplement) if s]),
    )


def _skip(plan: StagePlan, ref: ArticleRef, spaced: Artifact, existing: Optional[Artifact],
          reason: str, base_study_id: Optional[str], error: Optional[str] = None,
          **summary) -> None:
    """Plan an article sync records SKIPPED for `reason`, unless that is recorded already.

    The summary keeps the base study, so an article skipped for SHARED_BASE_STUDY still
    names it to `shared_base_studies`."""
    error = error or reason
    if existing is not None and existing.status is Status.SKIPPED and existing.error == error:
        plan.block(ref, reason)
        return
    plan.pending.append(Work(ref=ref, source="", fingerprint="", upstream=spaced, skip=(
        error, {"reason": reason, "base_study_id": base_study_id, **summary})))


def synced_links(links: Optional[Artifact], linkprobe: Optional[Artifact]):
    """(links, linkprobe) as the parse reads them: each only when OK, and the probe only
    beside the links it answers. No links artifact: the parse's `links` is absent, which
    neurostore reads as "not looked", so sync does not wait for one."""
    links = links if links is not None and links.status is Status.OK else None
    probe = linkprobe if links is not None and linkprobe is not None and linkprobe.ok else None
    return links, probe


def _retraction_notice(notices: Optional[Artifact]) -> bool:
    return notices is not None and bool((notices.summary or {}).get("retraction_notice"))


def _compilation(metadata: Optional[Artifact]) -> Optional[str]:
    """`compilation_of` the title the metadata stage recorded."""
    if metadata is None or not metadata.ok:
        return None
    return compilation_of((metadata.summary or {}).get("title"))


def _answered(notices: Optional[Artifact]) -> Optional[Artifact]:
    """The notices artifact when PubMed has answered for the paper; the catalog keeps
    the last OK answer through a failed refresh, so anything else means never answered."""
    return notices if notices is not None and notices.status is Status.OK else None


def readings_with_fills(analyses: Optional[Artifact], audit: Optional[Artifact]):
    """(readings, unread) of the tables as the parse records them: the analyses stage's, with
    the tables nu left empty that the audit of these analyses filled read as the audit read
    them (`summary["filled"]`). Analyses that failed on unreadable answers
    (`audit.unread_article`) are read as their audit read them, or not at all."""
    from .audit import audit_unread, read_these, unread_article

    if analyses is None or not (analyses.ok or unread_article(analyses)):
        return None, None
    current = read_these(analyses, audit)
    if not (analyses.ok or current):
        return None, None
    readings = (analyses.summary or {}).get("readings")
    filled = ((audit.summary or {}).get("filled") or {}) if current else {}
    if filled:
        readings = {**(readings or {}), **filled}
    return readings, audit_unread(analyses, audit) or None


def _parse_inputs(
    ctx: Context, work: Work, base_study_id, text_copy, excluded, found, source
) -> paper_parse.ParseInputs:
    """What the parse files need from the catalog beyond the bundle."""
    def ok(stage, key=""):
        artifact = found.get(stage, {}).get(key)
        return artifact if artifact is not None and artifact.status is Status.OK else None

    def payload(stage, key=""):
        artifact = ok(stage, key)
        return ctx.payload(artifact) if artifact is not None else None

    readings, unread = readings_with_fills(found["analyses"].get(""), ok("audit"))
    passages = payload("passages")
    resolved = ok("resolve")
    links, probe = synced_links(found["links"].get(source), found["linkprobe"].get(""))
    listed = ok("references", source)
    picked = {"extract": ok("extract", source), "metadata": ok("metadata"), "space": ok("space"),
              "triage": ok("triage"), "links": links, "linkprobe": probe, "references": listed}
    read = ctx.payload(links) if links is not None else None
    return paper_parse.ParseInputs(
        article_id=work.article_id,
        text_copy=text_copy,
        dois=ctx.catalog.aliases(work.article_id, "doi"),
        base_study_id=base_study_id,
        triage=payload("triage"),
        excluded=excluded or {},
        readings=readings,
        unread=unread,
        prose=payload("prose"),
        passages_kept=len(passages.get("passages") or []) if passages else None,
        passages_omitted=len(passages["omitted"]) if passages and "omitted" in passages else None,
        restated=(resolved.summary or {}).get("restated") if resolved is not None else None,
        restatements=((resolved.summary or {}).get("restated_points") or ())
        if resolved is not None else (),
        fingerprints={k: a.fingerprint for k, a in picked.items() if a and a.fingerprint},
        corrections=(payload("notices") or {}).get("corrections") if ok("notices") else None,
        links=_paper_links(read, ctx.payload(probe) if probe is not None else None),
        links_text_sha256=read["text_sha256"] if read is not None else None,
        references=(ctx.payload(listed) or {}).get("references") if listed is not None else None,
        model=getattr(ctx.settings, "llm_model", None),
    )


def _paper_links(links: Optional[dict], probes: Optional[dict]) -> Optional[List[dict]]:
    """[{url, has_nifti, occurrences}] of each link `links` found, has_nifti as linkprobe
    answered it."""
    if links is None:
        return None
    nifti = {p["url"]: p.get("has_nifti") for p in (probes or {}).get("probes") or []}
    return [{"url": link["url"], "has_nifti": nifti.get(link["url"]),
             "occurrences": link["occurrences"]} for link in links["links"]]


def _synced_extraction(
    ctx: Context,
    extractions: Dict[str, Artifact],
    downloads: Dict[str, Artifact],
    triage: Artifact | None,
) -> Artifact | None:
    """The extraction triage judged, which is the one the analyses came from.

    Table ids are unique only within an extraction, so writing another one
    beside these analyses would pair them with different tables. An article
    triage has not reached takes the one triage would judge, whose text its
    passages index.
    """
    from .triage import judged_extraction

    judged = extractions.get((triage.summary or {}).get("source", "")) if triage else None
    if judged is not None and judged.status is Status.OK:
        return judged
    return judged_extraction(ctx, extractions, downloads)
