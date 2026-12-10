"""
Configuration for the ingestion workflow.
There are three levels of configuration in order of priority
1. cli options
2. yaml config file
3. environment variables
"""

from __future__ import annotations

import logging
import os
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Literal, Mapping, Optional

import yaml
from nspond_offload.machine import Machine
from pydantic import AliasChoices, BaseModel, ConfigDict, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


logger = logging.getLogger(__name__)

class NeurostoreEnv(str, Enum):
    """Which Neurostore deployment to talk to."""

    STAGING = "staging"
    DEV = "dev"
    PRODUCTION = "production"


#: Infrastructure that has to move together when the environment changes.
#: Docker names containers `<compose-project>-<service>-<index>`, so the
#: container name and its network are deployment-specific and cannot be
#: guessed from the hostname.
#:
#: staging and dev are observed from `docker ps` on neurostore.xyz. production
#: is derived from store/docker-compose.yml -- an unprefixed `store` project on
#: the external `nginx-proxy` network -- and has NOT been verified against the
#: live host. Confirm before uploading to it.
NEUROSTORE_PROFILES: Dict[str, Dict[str, Any]] = {
    NeurostoreEnv.STAGING.value: {
        "upload_ssh_host": "neurostore.xyz",
        "upload_ssh_user": "jdkent",
        "upload_remote_bind_host": "neurostore-staging-store-store-pgsql17-1",
        "upload_remote_container_network": "neurostore-staging-store_default",
        "upload_local_forward_port": 6543,
    },
    NeurostoreEnv.DEV.value: {
        "upload_ssh_host": "neurostore.xyz",
        "upload_ssh_user": "jdkent",
        "upload_remote_bind_host": "neurostore-dev-store-store-pgsql17-1",
        "upload_remote_container_network": "neurostore-dev-store_default",
        "upload_local_forward_port": 6544,
    },
    NeurostoreEnv.PRODUCTION.value: {
        "upload_ssh_host": "neurostore.org",
        "upload_ssh_user": "james",
        "upload_remote_bind_host": "store-store-pgsql17-1",
        "upload_remote_container_network": "nginx-proxy",
        "upload_local_forward_port": 6545,
    },
}


class RoleModel(BaseModel):
    """The set-role decision model: a directory the roles stage loads (`set_roles.decision`)."""

    # A key it does not have (a retired endpoint or served name, say) is refused, not ignored.
    model_config = ConfigDict(extra="forbid")

    path: str = Field(description=(
        "The model directory (`decision.json`, `encoder/`, `heads.safetensors`, `tokenizer/`), "
        "as `experiments/role_classifier/export_decision.py` writes it"))
    device: str = Field(default="auto", description=(
        "torch device to run it on: `cuda`, `cuda:1`, `cpu`; `auto` is the first GPU if any"))
    batch_size: int = Field(default=32, ge=1, description=(
        "Sets per forward pass, shared by the articles under way"))


class TaskDesignModel(BaseModel):
    """The task-design model the normalize stage asks about each task (`normalization.design`)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(description=(
        "The served name, which names the version (`task-design-v4`); the prompt is the one "
        "it was trained on"))
    url: Optional[str] = Field(default=None, description=(
        "The OpenAI-compatible base URL serving it (`http://localhost:8410/v1`). Unset, only "
        "answers already in the answer store are read: an offload pull fills it"))
    concurrency: int = Field(default=16, ge=1, description="Requests in flight at once")
    timeout_s: int = Field(default=1800, ge=1, description="How long one request may take")
    answers: Optional[Path] = Field(default=None, description=(
        "The answer store (sqlite), keyed by served name, template and prompt. Unset, "
        "<catalog_root>/task_design_answers.sqlite"))


class Settings(BaseSettings):
    """
    Application configuration with support for:
    - Environment variables)
    - YAML configuration file
    - CLI argument overrides

    Precedence: CLI args > YAML config > Environment variables > Defaults
    """

    model_config = SettingsConfigDict(
        case_sensitive=False,
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # ===== Core directories =====
    data_root: Path = Field(
        default=Path("./data"),
        description=("Root directory for workflow data (manifests, staging, etc.)"),
    )
    cache_root: Path = Field(
        default=Path("./.cache"),
        description="Root directory for all cached indices",
    )

    coordinate_gate_path: Optional[Path] = Field(
        default=None,
        description=(
            "Fitted RoutedGate the triage stage loads, deciding which tables are "
            "worth an LLM call. Produced by nspond_tables.classify.fit_routed."
        ),
    )

    catalog_root: Path = Field(
        default=Path("./.catalog"),
        description=(
            "Directory holding catalog.sqlite and the blob store. The default is "
            "relative to the working directory, so a run launched from elsewhere "
            "writes to a different catalog. Set it explicitly whenever the caches "
            "are shared."
        ),
    )

    ns_pond_root: Path = Field(
        default=Path("./ns-pond"),
        description=("Local mirror of Neurostore content organized by base study ID"),
    )

    # ===== PubMed configuration =====
    pubmed_email: Optional[str] = Field(
        default=None,
        description=("Contact email for PubMed API (required by NCBI guidelines)"),
        # Accept PUBMED_EMAIL specifically, or fall back to generic EMAIL
        validation_alias=AliasChoices("PUBMED_EMAIL", "EMAIL"),
    )

    pubmed_api_key: Optional[str] = Field(
        default=None,
        description="Optional API key for increased PubMed rate limits",
    )

    notices_max_age_days: int = Field(
        default=30,
        description=("Days before an article's PubMed retraction and erratum notices "
                     "are looked up again; a retraction can come years after publication"),
    )

    pubmed_batch_size: int = Field(
        default=500,
        description="Number of records per PubMed API request",
    )

    # ===== External API configuration =====
    semantic_scholar_api_key: Optional[str] = Field(
        default=None,
        description=("Optional API key for Semantic Scholar (increases rate limits)"),
    )

    scicrunch_api_key: Optional[str] = Field(
        default=None,
        description="API key for the SciCrunch registry, one of the data-source catalogues",
    )

    openalex_email: Optional[str] = Field(
        default=None,
        description="Contact email for OpenAlex API (enables polite pool)",
        # Accept OPENALEX_EMAIL specifically, or fall back to generic EMAIL
        validation_alias=AliasChoices("OPENALEX_EMAIL", "EMAIL"),
    )

    crossref_email: Optional[str] = Field(
        default=None,
        description="Contact email for Crossref (its polite pool: 10 requests/s, no key)",
        validation_alias=AliasChoices("CROSSREF_EMAIL", "EMAIL"),
    )

    openalex_api_key: Optional[str] = Field(
        default=None,
        description=(
            "OpenAlex API key. Keyless use is metered at $0.10/day of list calls; "
            "a free key raises it to $1/day"
        ),
    )

    # ===== Download configuration =====
    download_sources: List[str] = Field(
        # PMC first: its Cloud Service holds the Open Access subset pubget reads
        # and the author manuscripts pubget cannot, each with its licence.
        # Springer Nature's JATS after the PMC copies of the same JATS, which
        # spend none of its daily quota, and before a scraped page or a PDF.
        # Elsevier, before it, is asked only for its own DOI prefixes, a few it
        # served in a run, and articles with a PubMed id and no DOI. A prefix on
        # both its list and Springer's (10.1007, 10.1038) still goes to Elsevier first.
        # Wiley last: at one request per 10 seconds, it is asked only for what
        # no other source serves.
        default_factory=lambda: [
            "pmc", "europepmc", "pubget", "elsevier", "springer", "ace", "pdf", "wiley"
        ],
        description="Ordered list of download sources to attempt",
    )


    elsevier_api_key: Optional[str] = Field(
        default=None,
        description="API key for Elsevier full-text access",
    )

    sciencedirect_keep_books: bool = Field(
        default=False,
        description=(
            "Keep the book content a ScienceDirect search finds (a PII starting with B); "
            "by default only journal content is kept"
        ),
    )

    wiley_api_key: Optional[str] = Field(
        default=None,
        description="Wiley Text and Data Mining token, sent as Wiley-TDM-Client-Token",
    )

    springer_api_key: Optional[str] = Field(
        default=None,
        description="Springer Nature Open Access API key",
    )

    # ===== Elsevier proxy configuration =====
    elsevier_http_proxy: Optional[str] = Field(
        default=None,
        description=(
            "HTTP proxy URL to use for Elsevier requests (e.g., socks5://127.0.0.1:1080)"
        ),
    )
    elsevier_https_proxy: Optional[str] = Field(
        default=None,
        description=(
            "HTTPS proxy URL to use for Elsevier requests (e.g., socks5://127.0.0.1:1080)"
        ),
    )
    elsevier_use_proxy: bool = Field(
        default=False,
        description=("Whether to route Elsevier requests through configured proxy"),
    )

    llm_api_key: Optional[str] = Field(
        default=None,
        description="API key for the configured LLM provider",
    )

    llm_api_base: Optional[str] = Field(
        default=None,
        description="Optional base URL for the configured LLM provider",
    )

    llm_model: str = Field(
        default="gpt-5-mini",
        description="Specific model to use for coordinate extraction",
    )

    llm_native_schema: bool = Field(
        default=False,
        description=(
            "Send the fine-tuned extractor's native schema instead of the "
            "prompted rules. The fine-tune was trained on a fifty-token "
            "template and has never seen the four-thousand-token prompt, so "
            "this must be set when llm_api_base points at the vLLM server and "
            "left unset for every hosted model"
        ),
    )

    extractor_weights: Optional[Path] = Field(
        default=None,
        description=(
            "Merged model directory for `ingest serve` to serve. The adapter "
            "must already be merged into the base: a server cannot be given "
            "an adapter directory, and merging needs the cards the old server "
            "is holding, so stop before merging"
        ),
    )

    vllm_bin: Optional[Path] = Field(
        default=None,
        description=(
            "The vllm executable. Its directory is put on PATH for the "
            "server, because ninja ships beside it and the engine core dies "
            "at startup without one. Defaults to whatever is on PATH"
        ),
    )

    extractor_gpus: Optional[str] = Field(
        default=None,
        description=(
            "Comma-separated GPU indexes for `ingest serve`; all of them by "
            "default. The split between sharding the weights and running "
            "copies is computed from the weights and the cards, not set here"
        ),
    )

    llm_service_tier: Optional[str] = Field(
        default=None,
        description=(
            "OpenAI service tier for coordinate parsing. 'flex' trades latency "
            "for roughly half the price; leave unset for the default tier"
        ),
    )

    llm_timeout: Optional[float] = Field(
        default=None,
        description=(
            "Per-request timeout in seconds. Flex queues behind spare capacity, "
            "so it needs far longer than the 10 minute default"
        ),
    )

    llm_max_retries: Optional[int] = Field(
        default=None,
        description=(
            "Retries for a call that never landed. Flex is capacity-scheduled "
            "and answers 429 when there is none, so it needs more than the "
            "SDK default of 2"
        ),
    )

    llm_reasoning_effort: Optional[str] = Field(
        default=None,
        description=(
            "Reasoning effort to send with coordinate parsing; leave unset for "
            "models that reject the parameter. Reasoning models that refuse "
            "function tools alongside reasoning need 'none'"
        ),
    )


    # ===== Coordinates in prose =====
    prose_model: Optional[str] = Field(
        default=None,
        description=(
            "Model that reads coordinates written in an article's text; setting it runs "
            "the passages, prose and resolve stages and has space read resolve. Unset, nothing changes"
        ),
    )
    prose_api_base: Optional[str] = Field(
        default=None,
        description="Server of the prose model, which runs apart from the table model. Defaults to llm_api_base",
    )

    # ===== The tables' second reading =====
    audit_model: Optional[str] = Field(
        default=None,
        description=(
            "Served name of the model that audits the extractor's smelly tables (Qwen4); "
            "setting it runs the audit stage after analyses and has resolve (or roles, "
            "without prose) read its corrected tables. Unset, nothing changes"
        ),
    )
    audit_api_base: Optional[str] = Field(
        default=None,
        description=("OpenAI-compatible server of the audit model, e.g. "
                     "http://localhost:8460/v1; several, comma-separated, are asked in turn"),
    )
    audit_servers_file: Optional[Path] = Field(
        default=None,
        description=("A file of `<base url> <job end, unix seconds>` lines, re-read as it changes, "
                     "naming the audit engines in place of audit_api_base (audit-ls6.sh keeps it)"),
    )
    audit_stop_before_end_minutes: int = Field(
        default=15, description="No new audit request goes to an engine whose job ends this soon")
    audit_min_score: Optional[float] = Field(
        default=None,
        description=(
            "Audit only tables whose selector score is at least this; unset, every table with a "
            "smell is audited. A region-split table is audited whatever its score"
        ),
    )
    audit_context: bool = Field(
        default=True,
        description=("Give the auditor what the article says of a region-split table: the "
                     "sentences citing it, methods on seeds, ROIs or sides, the 27B record's "
                     "analyses"),
    )
    audit_prose: bool = Field(
        default=False,
        description=("With audit_model and prose_model set, also audit the prose passages' "
                     "analyses (the prose_audit stage, after prose), and have resolve read its "
                     "corrected passages"),
    )
    audit_prose_select: Literal["smelly", "all"] = Field(
        default="smelly",
        description=("Which prose passages holding an analysis the auditor reads: those with a "
                     "selecting smell (prose_audit.smells.SELECTING), or all"),
    )
    audit_prose_record: bool = Field(
        default=True,
        description=("Give the prose auditor the 27B record's analyses named as the passage's, "
                     "as another model's opinion"),
    )
    audit_workers: int = Field(
        default=48, description="Tables audited at once: 16 per engine of the LS6 serve script")
    audit_reply_budget: int = Field(default=12000, description="Most tokens an audit reply may use")
    audit_max_model_len: int = Field(
        default=32768,
        description="The audit server's context length; a long prompt shrinks the reply budget")
    audit_timeout: float = Field(default=3600.0, description="Seconds an audit request may take")
    audit_retry_reply_budget: Optional[int] = Field(
        default=24000,
        description=("A reply cut off at audit_reply_budget is asked again with this many, within "
                     "audit_max_model_len; unset, it is not asked again"))
    audit_fallback_model: Optional[str] = Field(
        default=None,
        description=("Hosted model for a table whose retry is cut off too: a fully namespaced "
                     "Portkey id, e.g. @psyc-aid338-ope-333f18/gpt-6-luna; unset, none is asked"))
    audit_fallback_api_base: Optional[str] = Field(
        default=None, description="The fallback model's gateway, e.g. https://api.portkey.ai/v1")
    audit_fallback_api_key: Optional[str] = Field(
        default=None, description="The fallback gateway's key (env AUDIT_FALLBACK_API_KEY)")
    audit_fallback_reply_budget: int = Field(
        default=32000, description="Most tokens a fallback reply, its reasoning included, may use")
    audit_fallback_reasoning_effort: str = Field(
        default="medium", description="Reasoning effort sent to the fallback model")
    audit_fallback_route: Literal["codex", "portkey"] = Field(
        default="codex",
        description=("How the fallback model is asked: `codex exec` on the codex login account "
                     "(audit_codex_binary), or the Portkey gateway (audit_fallback_api_base, "
                     "audit_fallback_api_key)"))
    audit_codex_binary: str = Field(
        default="codex", description="The codex CLI the codex fallback route runs")

    # ===== What each coordinate set is for =====
    role_model: Optional[RoleModel] = Field(
        default=None,
        description=(
            "The set-role decision model, {path, device, batch_size}: one model for table and "
            "prose sets. The roles stage always runs; without it every article with a set is blocked "
            "there, and nothing is uploaded"
        ),
    )

    machines: Dict[str, Machine] = Field(
        default_factory=dict,
        description="The clusters offloaded stages run on, by name (`ingest offload --machine`)",
    )
    normalize_model: Optional[TaskDesignModel] = Field(
        default=None,
        description=("The task-design model the normalize stage asks about each task. Unset, "
                     "normalize waits for an import"),
    )
    normalize_workers: int = Field(
        default=1,
        description=("Processes the normalize stage prepares articles in (forked; the medical "
                     "linking, ~5 s each)"),
    )

    sync_overwrite: bool = Field(
        default=True,
        description="Overwrite individual files when writing ns-pond sync outputs",
    )

    n_llm_workers: int = Field(
        default=2,
        description="Maximum number of concurrent LLM workers",
    )

    # ===== Neurostore configuration =====


    # ===== PubMed tooling =====
    pubmed_tool: Optional[str] = Field(
        default=None,
        description=(
            "Optional tool name reported to NCBI; if not provided, "
            "API calls may use a library default"
        ),
    )

    # ===== Metadata enrichment configuration =====
    metadata_providers: List[str] = Field(
        default_factory=lambda: ["semantic_scholar", "pubmed", "openalex"],
        description="Ordered list of providers searched by title when attaching local PDFs",
    )

    # ===== Parallelism configuration =====
    max_workers: int = Field(
        default=4,
        description=("Maximum number of parallel workers for concurrent operations"),
    )

    ace_max_workers: int = Field(
        default=4,
        description=("Maximum number of parallel workers dedicated to ACE downloads"),
    )

    ace_skip_remote_tables: bool = Field(
        default=False,
        description=(
            "Skip tables ACE would fetch from a separate URL. Many publishers "
            "serve a table on its own page, and ACE downloads each one during "
            "parsing, which makes extraction network-bound and fails when the "
            "publisher is unreachable. With this set, a table already in the "
            "table cache is still used and only the fetch is skipped"
        ),
    )

    ace_prefer_pmc: bool = Field(
        default=False,
        description=(
            "Ask ACE for an article's PMC copy before the publisher's page. Only for "
            "selected articles whose publisher pages are gone or walled: PMC's page "
            "holds the tables inline, and a failed PMC fetch does not fall back to the "
            "publisher. Pages already held in ace_cache_root are not reused for the "
            "article then; ACE's own reuse of <root>/html/IngestionWorkflow still is, so "
            "set a fresh ace_cache_root for the run, or the old publisher page is recorded again"
        ),
    )

    node_path: Optional[Path] = Field(
        default=None,
        validation_alias=AliasChoices("node_path", "INGEST_NODE_PATH"),
        description=(
            "Directory holding a node binary (or the binary itself). It is put "
            "first on PATH before ACE's readabilipy runs, which needs node >= "
            "20.19. Needed where the node on PATH is older and the shell "
            "profile is not sourced (nohup, ssh). Also read from INGEST_NODE_PATH"
        ),
    )

    # ===== Behavior flags =====


    verbose: bool = Field(
        default=False,
        description="Enable verbose logging output",
    )

    dry_run: bool = Field(
        default=False,
        description=("Upload sends nothing and records nothing in the catalog; it writes "
                     "each request body under <data_root>/neurostore_dry_run/ instead"),
    )


    log_to_file: bool = Field(
        default=True,
        description="Persist logs to a file (defaults to <data_root>/logs/pipeline.log)",
    )
    log_to_console: bool = Field(
        default=True,
        description="Emit selected logs to the console in addition to the log file",
    )
    log_file: Optional[Path] = Field(
        default=None,
        description="Optional override for log file path",
    )
    show_progress: bool = Field(
        default=True,
        description="Show tqdm progress bars on the console",
    )

    manifest_path: Optional[Path] = Field(
        default=None,
        description="Default identifiers manifest, when none is given on the command line",
    )

    max_attempts: int = Field(
        default=3,
        description="Failed stage attempts before an article is left alone",
    )

    retry_after_hours: int = Field(
        default=24,
        description="Hours to wait before retrying a failed stage attempt",
    )


    @classmethod
    def from_yaml(cls, yaml_path: Path) -> Settings:
        """
        Load settings from a YAML file.

        The YAML file values will override defaults but can still be
        overridden by environment variables.

        Parameters
        ----------
        yaml_path : Path
            Path to YAML configuration file

        Returns
        -------
        Settings
            Configured settings instance
        """
        if not yaml_path.exists():
            raise FileNotFoundError(f"Settings file not found: {yaml_path}")

        with yaml_path.open("r", encoding="utf-8") as fh:
            data = yaml.safe_load(fh) or {}

        if not isinstance(data, dict):
            raise ValueError("Settings YAML must contain a mapping at the root")

        return cls(**data)

    @classmethod
    def from_dict(cls, config_dict: Dict[str, Any]) -> Settings:
        """
        Create settings from a dictionary.

        Useful for programmatic configuration or CLI argument overrides.

        Parameters
        ----------
        config_dict : dict
            Dictionary of configuration values

        Returns
        -------
        Settings
            Configured settings instance
        """
        return cls(**config_dict)

    def merge_overrides(self, overrides: Dict[str, Any]) -> Settings:
        """
        Create a new Settings instance with specific values overridden.

        Parameters
        ----------
        overrides : dict
            Dictionary of values to override (typically from CLI args)

        Returns
        -------
        Settings
            New settings instance with overrides applied
        """
        overrides = overrides or {}
        if not overrides:
            return self

        return self.model_copy(update=overrides)

    def ensure_directories(self) -> None:
        """
        Create all required directories if they don't exist.

        Should be called during initialization to ensure the workspace
        is properly set up.
        """
        # Always ensure the core directories exist
        for directory in (
            self.data_root,
            self.cache_root,
            self.catalog_root,
            self.ns_pond_root,
        ):
            directory.mkdir(parents=True, exist_ok=True)

        self._warn_if_the_catalog_is_not_where_the_caches_are()

        # Optionally ensure per-source cache roots exist if configured
        # These are separate from the unified cache_root and are used by
        # specific providers
        for optional_dir in (
            getattr(self, "pubget_cache_root", None),
            getattr(self, "ace_cache_root", None),
            getattr(self, "elsevier_cache_root", None),
            getattr(self, "pdf_cache_root", None),
            getattr(self, "pmc_cache_root", None),
            getattr(self, "europepmc_cache_root", None),
        ):
            if isinstance(optional_dir, Path):
                optional_dir.mkdir(parents=True, exist_ok=True)

    def _warn_if_the_catalog_is_not_where_the_caches_are(self) -> None:
        """A shared cache beside a private catalog is almost always a mistake.

        `catalog_root` defaults to a relative path, so a run started from a
        different working directory quietly gets its own catalog while still
        reading and writing the shared cache. The stage then completes, the
        cache fills, and nothing records the result where the rest of the
        project looks for it. A re-extraction of 131,667 articles was lost that
        way: the payloads were in the cache and the catalog never heard of them.

        Both roots are logged either way, because the cheapest version of this
        check is being able to read which catalog a run used.
        """
        logger.info(
            "catalog_root=%s cache_root=%s data_root=%s",
            self.catalog_root.resolve(),
            self.cache_root.resolve(),
            self.data_root.resolve(),
        )
        if self.cache_root.is_absolute() and not self.catalog_root.is_absolute():
            logger.warning(
                "cache_root is absolute (%s) but catalog_root is relative (%s -> %s). "
                "The caches are shared and the catalog is not, so this run's results "
                "will not reach %s. Set catalog_root explicitly.",
                self.cache_root,
                self.catalog_root,
                self.catalog_root.resolve(),
                self.cache_root.parent / "catalog",
            )

    def get_cache_dir(self, cache_type: str) -> Path:
        """
        Get the cache directory for a specific cache type.

        Parameters
        ----------
        cache_type : str
            Type of cache (e.g., 'downloads', 'ids', 'metadata', 'extraction')

        Returns
        -------
        Path
            Path to the specific cache directory
        """
        cache_path = self.cache_root / cache_type
        cache_path.mkdir(parents=True, exist_ok=True)
        return cache_path

    # ===== Provider-specific cache roots =====
    # These default to None; if provided via env or YAML, they'll be used by
    # provider-specific services to store their own caches.
    pubget_cache_root: Optional[Path] = Field(
        default=None,
        description="Optional override for Pubget cache root directory",
    )
    ace_cache_root: Optional[Path] = Field(
        default=None,
        description="Optional override for ACE cache root directory",
    )
    elsevier_cache_root: Optional[Path] = Field(
        default=None,
        description="Optional override for Elsevier cache root directory",
    )
    pdf_cache_root: Optional[Path] = Field(
        default=None,
        description="Optional override for downloaded-PDF cache root directory",
    )
    pmc_cache_root: Optional[Path] = Field(
        default=None,
        description="Optional override for the cache of XML fetched from NCBI's PMC",
    )
    europepmc_cache_root: Optional[Path] = Field(
        default=None,
        description="Optional override for the cache of XML fetched from Europe PMC",
    )
    supplement_routes: List[Literal["pmc", "elsevier", "springer", "publisher"]] = Field(
        default_factory=lambda: ["pmc", "elsevier", "springer", "publisher"],
        description=(
            "Where the supplements stage lists an article's supplementary material: PMC's "
            "Cloud Service by PMCID, a stored Elsevier XML's objects, a stored Springer JATS, "
            "and the links on a stored publisher page"
        ),
    )
    supplement_max_mb: int = Field(
        default=50,
        gt=0,
        description="Supplementary files larger than this (MB) are listed and not fetched",
    )
    supplement_max_text_chars: int = Field(
        # The 27B record model reads the whole text in a 65,536-token prompt; a 40-page
        # supplement alone would push a paper past it and the paper would be skipped.
        default=100_000,
        gt=0,
        description="Most characters of supplement text appended to an article; tables are kept whole",
    )
    pdf_engines: List[Literal["mineru", "docling", "pdftotext"]] = Field(
        # MinerU reads each page from its image, so a text layer that maps the minus to
        # 2 does not reach its tables; Docling reads that layer. On PDFs set aside for
        # such a layer MinerU recovered 98% of ACE's coordinates and Docling 15%, and on
        # PDFs extract kept, 529 of 530 against 432 (wiki PR-189-MinerU-PDF-Extractor).
        default_factory=lambda: ["mineru", "docling"],
        min_length=1,
        description=(
            "Ordered PDF readers: each PDF is read by the first that can read it. An "
            "engine that cannot run at all stops the extract stage instead. pdftotext "
            "(poppler) reads the text layer alone, without tables"
        ),
    )
    mineru_extract_memory_mb: int = Field(
        # A MinerU worker and its vLLM engine held 7.8 GB on 12-page PDFs.
        default=16384,
        gt=0,
        description=(
            "Resident memory (MB) a MinerU worker, with its vLLM engine, may reach "
            "before it is killed and that article failed; MinerU's own settings "
            "(MINERU_HOME, MINERU_MODEL_SOURCE) come from the environment"
        ),
    )
    mineru_workers_per_gpu: int = Field(
        default=1,
        ge=1,
        description="MinerU workers on each GPU with room for one; more fit a card with room",
    )
    mineru_max_workers: Optional[int] = Field(
        default=None,
        ge=1,
        description=(
            "At most this many MinerU workers, for a machine others share (each holds "
            "about 11 GB of memory); None means every one the GPUs fit"
        ),
    )
    pdf_extract_workers: Optional[int] = Field(
        default=None,
        description=(
            "Docling or pdftotext worker processes for PDF extraction; None means, for "
            "Docling, one per CUDA device, or 1 on CPU, and for pdftotext a quarter of the cores"
        ),
    )
    pdf_extract_memory_mb: int = Field(
        default=8192,
        gt=0,
        description=(
            "Resident memory (MB) a Docling worker may reach before it is killed "
            "and that article failed"
        ),
    )
    mineru_start_timeout_s: float = Field(
        # Four workers starting their vLLM engines at once took over 8 minutes on beast
        # (2026-11-16), so the item limit killed each before its first PDF, over and over.
        default=1800.0,
        gt=0,
        description="Seconds a MinerU worker may take to start and load its models",
    )
    pdf_extract_timeout_s: float = Field(
        default=600.0,
        gt=0,
        description=(
            "Seconds one PDF extraction may run before its worker is killed and that "
            "article failed; the first article a Docling worker reads also loads its models"
        ),
    )

    # ===== Upload configuration =====
    neurostore_env: NeurostoreEnv = Field(
        default=NeurostoreEnv.STAGING,
        description=(
            "Which deployment's database `ingest add --from-neurostore` reads. Sets "
            "the ssh host, ssh user, container name, docker network and forward port "
            "together; any of those set explicitly still wins. The upload stage posts "
            "to neurostore_api_url instead"
        ),
    )
    upload_use_ssh: bool = Field(
        default=True,
        description="Tunnel over SSH to the neurostore database `ingest add --from-neurostore` reads",
    )
    upload_ssh_host: str = Field(
        default="neurostore.xyz",
        description="SSH host for tunneling to the remote database",
    )
    upload_ssh_user: str = Field(
        default="jdkent",
        description="SSH user for tunneling to the remote database",
    )
    upload_ssh_key: Path = Field(
        default=Path("~/.ssh/id_ed25519"),
        description="Path to SSH private key for tunneling",
    )
    upload_remote_bind_host: str = Field(
        default="neurostore-staging-store-store-pgsql17-1",
        description=(
            "Container name of the Postgres service on the remote host. "
            "Compose namespaces these per deployment, so find yours with "
            "`ssh <host> docker ps --format '{{.Names}}' | grep pgsql`"
        ),
    )
    upload_remote_container_network: str = Field(
        default="neurostore-staging-store_default",
        description=(
            "Docker network to look the remote bind host up on when it is a "
            "container name that does not resolve outside the remote host"
        ),
    )
    upload_remote_bind_port: int = Field(
        default=5432,
        description="Remote bind port for the Postgres service",
    )
    upload_local_forward_port: int = Field(
        default=6543,
        description="Local port to forward to the remote database via SSH",
    )
    upload_db_host: str = Field(
        default="localhost",
        description="Database host used by SQLAlchemy (often localhost when tunneling)",
    )
    upload_db_name: str = Field(
        default="neurostore",
        description="Name of the neurostore database `ingest add --from-neurostore` reads",
    )
    upload_db_user: str = Field(
        default="postgres",
        description="User for the neurostore database `ingest add --from-neurostore` reads",
    )
    upload_db_password: str = Field(
        default="example",
        description="Password for the neurostore database `ingest add --from-neurostore` reads",
    )
    upload_connect_timeout: int = Field(
        default=30,
        description="Connection timeout (seconds) for the neurostore database `ingest add --from-neurostore` reads",
    )
    upload_source: Optional[str] = Field(
        default=None,
        description=(
            "The extractor whose studies `ingest add --from-neurostore` looks for: "
            "it adds the base studies that hold no study version with this source. "
            "No default, since the answer depends on it; that command refuses to "
            "start without it"
        ),
    )

    # ===== Upload through neurostore's study_schema ingester =====
    neurostore_api_url: Optional[str] = Field(
        default=None,
        description=(
            "Base URL of the neurostore the upload stage posts coordinate parses to "
            "(POST <url>/api/study-schema-uploads/), without /api: "
            "https://staging.neurostore.xyz or https://neurostore.org. Unset, upload "
            "sends nothing"
        ),
    )
    neurostore_auth0_url: Optional[str] = Field(
        default=None,
        description=(
            "Auth0 tenant upload asks for a token with NEUROSTORE_CLIENT_ID and "
            "NEUROSTORE_CLIENT_SECRET. Unset, the tenant "
            "neurostore_api_url's deployment uses (neurosynth-staging for staging, "
            "neurosynth for neurostore.org)"
        ),
    )
    neurostore_auth0_audience: Optional[str] = Field(
        default=None,
        description=(
            "Audience of that token: the Auth0 API neurostore checks tokens against, not "
            "the URL uploads go to. Unset, the deployment's own "
            "(https://staging.synth.neurostore.xyz/api/ for staging)"
        ),
    )
    neurostore_upload_workers: int = Field(
        default=1,
        ge=1,
        description=(
            "Papers uploaded at once. Neurostore ingests one per API worker, so up to its "
            "worker count (WEB_CONCURRENCY) is faster; 1 sends them one after another"
        ),
    )
    upload_revised_root: Optional[Path] = Field(
        default=None,
        description=(
            "A corpus tree (`<study>/parse/`) holding the parses Neurostore holds for papers "
            "uploaded before the upload stage kept what it sent, such as a pre-sync corpus "
            "backup: a new parse goes as their revision. A parse there is used only when its "
            "parse_id is the one last uploaded"
        ),
    )


def _read_yaml_mapping(yaml_path: Path) -> Dict[str, Any]:
    if not yaml_path.exists():
        raise FileNotFoundError(f"Settings file not found: {yaml_path}")
    with yaml_path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ValueError("Settings YAML must contain a mapping at the root")
    return data


def _was_given(name: str, yaml_data: Mapping[str, Any], overrides: Mapping[str, Any]) -> bool:
    """Whether the operator named this field, at any layer."""
    return name in overrides or name in yaml_data or name.upper() in os.environ


def environment_profile(
    yaml_data: Mapping[str, Any] | None = None,
    overrides: Mapping[str, Any] | None = None,
) -> Dict[str, Any]:
    """The profile values for the selected environment, minus anything already given.

    Sits above the hardcoded field defaults and below everything the operator
    set, so `neurostore_env: production` moves all five infrastructure settings
    at once while `upload_local_forward_port: 7000` still takes effect.
    """
    yaml_data = yaml_data or {}
    overrides = overrides or {}
    selected = (
        overrides.get("neurostore_env")
        or yaml_data.get("neurostore_env")
        or os.environ.get("NEUROSTORE_ENV")
        or NeurostoreEnv.STAGING.value
    )
    name = selected.value if isinstance(selected, NeurostoreEnv) else str(selected).lower()
    if name not in NEUROSTORE_PROFILES:
        raise ValueError(
            f"Unknown neurostore_env {name!r}; expected one of "
            f"{', '.join(sorted(NEUROSTORE_PROFILES))}"
        )
    return {
        field: value
        for field, value in NEUROSTORE_PROFILES[name].items()
        if not _was_given(field, yaml_data, overrides)
    }


def load_settings(
    yaml_path: Optional[Path] = None,
    overrides: Optional[Dict[str, Any]] = None,
    *,
    create_directories: bool = True,
) -> Settings:
    """
    Load settings with proper precedence handling.

    Precedence, highest first: overrides (CLI) > YAML > environment >
    environment profile > field defaults. `create_directories=False` leaves the
    disk as it is, for commands that only read.
    """
    overrides = overrides or {}
    yaml_data = _read_yaml_mapping(Path(yaml_path)) if yaml_path is not None else {}

    profile = environment_profile(yaml_data, overrides)
    settings = Settings(**{**profile, **yaml_data})

    if overrides:
        settings = settings.merge_overrides(overrides)

    if create_directories:
        settings.ensure_directories()
    return settings
