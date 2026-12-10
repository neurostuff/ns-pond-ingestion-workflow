"""The stages, in the order they run."""

from .analyses import AnalysesStage
from .audit import AuditStage
from .datasources import DataSourcesStage
from .download import DownloadStage
from .extract import ExtractStage
from .linkprobe import LinkprobeStage
from .links import LinksStage
from .metadata import MetadataStage
from .modality import ModalityStage
from .notices import NoticesStage
from .offloaded import OFFLOADED_STAGES, EvidenceStage, NormalizeStage, RecordStage
from .passages import PassagesStage
from .prose import ProseStage
from .prose_audit import ProseAuditStage
from .prose_audit import enabled as prose_audited
from .references import ReferencesStage
from .reflist import ReflistStage
from .resolve import ResolveStage
from .roles import RolesStage
from .space import SpaceStage
from .supplements import SupplementsStage
from .sync import SyncStage
from .triage import TriageStage
from .record_upload import RecordUploadStage
from .upload import UploadStage

#: Canonical order. A stage may only require one that appears before it.
#: `supplements` fetches and reads each article's supplementary material, and `extract`
#: appends it to the extraction it makes, so every stage after sees the two as one article.
#: `triage` sits between `metadata` and `analyses`: it needs the tables
#: `extract` keeps and it decides which of them `analyses` spends a call on.
#: `space` sits between `analyses` and `sync`, so a table goes out with the
#: space its article states.
#:
#: Prose has the same two steps as tables, and they run only when
#: `prose_model` is set: `passages` is its extraction (the download's Methods
#: and Results, the passages holding coordinates) and `prose` its model call.
#: `metadata` runs between them, after both extractions, so that an article
#: found only through its prose is fetched metadata and the prose model reads
#: its title and abstract. `resolve` merges prose results with the tables',
#: and `space` then reads resolve instead of analyses.
#:
#: `notices` is PubMed's retraction and erratum links for each paper. Only
#: `sync` reads it, for the parsed paper's corrections, so looking them up again
#: re-runs nothing upstream.
#:
#: `reflist` fetches each paper's Crossref list and `references` reads each
#: extraction's list and citations, the Crossref list filling its gaps. `reflist` runs
#: only when asked for by name; `references` runs by default (no network), since sync
#: writes its list as the parsed paper's references and `links` names its entries.
#:
#: `links` reads every http(s) link of the text triage judges, and `linkprobe` asks OSF
#: and OpenNeuro whether the projects and datasets among them hold NIfTI files. Only sync
#: reads them, for the parsed paper's links.
#:
#: `audit` runs only when `audit_model` is set: a second model reads the tables whose answer
#: smells, and the corrections its gate accepts replace them. `resolve` (or `roles`, without
#: prose) then reads `audit` in place of `analyses` (`audit.tables_stage`). `prose_audit` runs
#: only when `audit_prose` is set too (and prose is on): the same model reads every prose
#: passage that holds an analysis, and resolve reads its corrected passages in place of `prose`.
#:
#: `roles` always runs: it decides what each set of resolve's (or analyses',
#: without prose) is for, and space, sync and upload read only what it passed.
#:
#: `sync` writes the corpus copy and the coordinate parse, and `upload` then
#: posts that parse to neurostore's study_schema ingester.
#:
#: `record`, `evidence` and `normalize` are the schema extraction, its evidence and its
#: terms' normalization, one artifact per extractor family. They run away from ns-pond
#: and are imported (`ingest offload import`), so a run leaves them out unless named.
#: `record_upload` then posts each source's normalized record, with its runs, once the
#: article's parse is uploaded; it is left out unless named.
#: `datasources` searches the text of each paper sync wrote for the data sources
#: `ingest data-sources pull` keeps in the catalog. No stage reads it:
#: `ingest data-sources export` writes its matches for neurostore.
#: `modality` reads each paper's acquisition modalities for its neurostore base study: its
#: normalized records', else its methods text's. It reads articles that never reach sync,
#: so it requires triage; it is left out unless named, and `ingest modality export` writes it.
STAGE_ORDER = ("download", "supplements", "extract", "reflist", "references", "links", "linkprobe", "passages",
               "metadata", "notices", "triage", "analyses", "audit", "prose", "prose_audit", "resolve",
               "roles", "space", "sync", "record", "evidence", "normalize", "upload", "record_upload",
               "datasources", "modality")

#: Stages that exist only when prose is switched on.
PROSE_STAGES = ("passages", "prose", "resolve")
#: ... and when the audit model is.
AUDIT_STAGES = ("audit",)
#: ... and when the audit model, prose and `audit_prose` are.
PROSE_AUDIT_STAGES = ("prose_audit",)

#: Stages a run without `--stage` leaves out.
OPT_IN_STAGES = ("reflist", *OFFLOADED_STAGES, "record_upload", "modality")

STAGE_TYPES = {
    "download": DownloadStage,
    "extract": ExtractStage,
    "links": LinksStage,
    "linkprobe": LinkprobeStage,
    "metadata": MetadataStage,
    "modality": ModalityStage,
    "notices": NoticesStage,
    "record": RecordStage,
    "evidence": EvidenceStage,
    "normalize": NormalizeStage,
    "triage": TriageStage,
    "analyses": AnalysesStage,
    "audit": AuditStage,
    "datasources": DataSourcesStage,
    "passages": PassagesStage,
    "prose": ProseStage,
    "prose_audit": ProseAuditStage,
    "references": ReferencesStage,
    "reflist": ReflistStage,
    "resolve": ResolveStage,
    "roles": RolesStage,
    "space": SpaceStage,
    "supplements": SupplementsStage,
    "sync": SyncStage,
    "upload": UploadStage,
    "record_upload": RecordUploadStage,
}


def upstream_of(stage_type, settings):
    """The stage and flag `stage_type` reads under `settings`: roles and space follow `prose_model`."""
    if hasattr(stage_type, "upstream_for"):
        return stage_type.upstream_for(settings)
    return stage_type.requires, getattr(stage_type, "requires_flag", None)


def configured(settings, names=STAGE_ORDER):
    """`names` less the stages `settings` leave out: the prose stages without `prose_model`,
    the audit without `audit_model`, the prose audit without both and `audit_prose`."""
    enabled = bool(getattr(settings, "prose_model", None))
    audited = bool(getattr(settings, "audit_model", None))
    return [name for name in names
            if (enabled or name not in PROSE_STAGES) and (audited or name not in AUDIT_STAGES)
            and (prose_audited(settings) or name not in PROSE_AUDIT_STAGES)]


def build(names, settings):
    """Instantiate the requested stages in canonical order."""
    enabled = bool(getattr(settings, "prose_model", None))
    audited = bool(getattr(settings, "audit_model", None))
    wanted = {name.lower() for name in names} if names else {
        name for name in configured(settings) if name not in OPT_IN_STAGES}
    unknown = wanted - set(STAGE_ORDER)
    if unknown:
        raise ValueError(f"Unknown stages: {', '.join(sorted(unknown))}")
    if wanted & set(PROSE_STAGES) and not enabled:
        raise ValueError("the passages, prose and resolve stages need prose_model: space "
                         "reads analyses without it, so their output would go nowhere")
    if wanted & set(AUDIT_STAGES) and not audited:
        raise ValueError("the audit stage needs audit_model: without it the stages after "
                         "analyses read analyses, so its output would go nowhere")
    if wanted & set(PROSE_AUDIT_STAGES) and not prose_audited(settings):
        raise ValueError("the prose_audit stage needs audit_model, prose_model and audit_prose: "
                         "without them resolve reads prose, so its output would go nowhere")
    return [STAGE_TYPES[name](settings) for name in STAGE_ORDER if name in wanted]


__all__ = [
    "AUDIT_STAGES",
    "AnalysesStage",
    "AuditStage",
    "DataSourcesStage",
    "DownloadStage",
    "EvidenceStage",
    "ExtractStage",
    "LinkprobeStage",
    "LinksStage",
    "ModalityStage",
    "MetadataStage",
    "NoticesStage",
    "NormalizeStage",
    "OFFLOADED_STAGES",
    "OPT_IN_STAGES",
    "PROSE_AUDIT_STAGES",
    "PROSE_STAGES",
    "ProseAuditStage",
    "PassagesStage",
    "ProseStage",
    "RecordStage",
    "ReferencesStage",
    "ReflistStage",
    "ResolveStage",
    "RolesStage",
    "STAGE_ORDER",
    "STAGE_TYPES",
    "upstream_of",
    "SpaceStage",
    "SupplementsStage",
    "SyncStage",
    "TriageStage",
    "RecordUploadStage",
    "UploadStage",
    "configured",
    "build",
]
