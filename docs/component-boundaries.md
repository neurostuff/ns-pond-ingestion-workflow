# Component boundaries

The construct atlas builds its own literature corpus of about 290k papers with ns-pond's search, download and extract code. This doc splits `ingestion_workflow` into packages that can be installed separately and spun out as their own repos when needed. It is grounded in the measured import graph and in what outside code actually uses.

**Question:** which packages own which modules and stages, what does each package expose and accept, and in what order can they be extracted without breaking the running pipeline?

## Decisions (James, 2026-11-28)

1. **Three packages.**
   - **Corpus:** search, download, extraction into text and sections.
   - **Extraction:** tables and prose.
   - **Normalization.**
2. **Packages ship stages.** They run on a shared base: the catalog and the stage engine. ns-pond adds its own stages through a stage registry. The construct atlas installs the base and corpus only.
3. **One repo:** a uv workspace, with each package under `packages/<name>` and installable on its own from git. A package moves to its own repo only once an outside user needs its own release schedule.
4. **Names:** `nspond-base`, `nspond-corpus`, `nspond-coordinates` (the extraction package), `nspond-normalize` and `nspond-offload`. `ingestion_workflow` stays the ns-pond application.
5. **Normalization rules move to pondie** in a later step. `nspond-normalize` keeps the stages.
6. **First extraction:** the text-structure layer of `nspond-corpus`, in a separate PR that changes no behaviour. The next PR moves the construct atlas's `pdftotext` engine into main (#278). Its `pmc_efetch` switch is dropped (2026-11-28): main already reads PMC's Cloud Service before NCBI efetch, and the switch only turned off that fallback for one first pass.
7. **Support:** internal only. Git pins, a version per package and a CHANGELOG for each public interface. No PyPI.
8. **Misfits:** the fixes under "Stages that do not fit" are accepted, as ordered PRs.

## Evidence

### Import graph
Measured on main `81955958`:
- An AST pass resolves every import statement in the 202 non-test modules, including imports inside functions and re-exports through package `__init__`s.
- grimp builds the same graph, as a cross-check: 774 distinct module edges in each, with no edge missing from either.

**Counts:**
- 1,647 internal import statements: 1,348 at module level and 299 inside functions.
- Module-level cycles exist only through imports inside functions; the graph of module-level imports has no cycles.
- Two coupling points weigh on every split:
  - `import ingestion_workflow.catalog` loads 32 modules, including the PubMed, Crossref and DOI-registry clients (`catalog.store` → `catalog.evidence`).
  - `import ingestion_workflow.pipeline.stage` loads 116 modules, because `pipeline/__init__` imports every stage.

**Coverage:** line coverage per component comes from CI run 46175905491 on the same commit. Fan-in and fan-out count import statements that cross a component boundary.

| fine component | lines | coverage | fan-in | fan-out | package |
|---|---|---|---|---|---|
| literature clients, query dialect, identity evidence | 4,607 | 94% | 57 | 75 | corpus |
| fulltext (extractors, download check, supplements, licences, citations) | 9,562 | 91% | 78 | 129 | corpus |
| text structure (sections, offsets, captions) and prose passages | 1,607 | 97% | 51 | 2 | corpus / coordinates |
| data-source links | 1,049 | 95% | 9 | 14 | corpus |
| tables (create_analyses, set_roles, LLM clients, prompts) | 5,614 | 90% | 25 | 45 | coordinates |
| record (`paper_parse` → study_schema ParsedPaper) | 1,781 | 98% | 6 | 21 | coordinates |
| catalog | 2,836 | 98% | 208 | 7 | base |
| engine (stage, plan, scheduler, selection, upstream) | 1,259 | 97% | 183 | 30 | base |
| contracts (`models.*`, identifier utils) | 2,309 | 87% | 241 | 1 | base / corpus / coordinates |
| core (http, isolation, progress, logging) | 346 | 90% | 103 | 0 | base |
| offload (contract, remote, `cluster/job`, `cluster/merge`) | 993 | 79% | 31 | 1 | offload |
| normalization | 1,210 | 81% | 10 | 0 | normalize (→ pondie) |
| neurostore (ingest, db, discover) | 1,784 | 84% | 13 | 7 | application |
| application (stages, CLI, offload glue, reports) | 19,004 | 93% | 0 | 710 | split by stage |

Coverage is high everywhere, so it does not decide the order; fan-in does. The catalog and the engine take 391 crossing imports between them, so they move after the moves that cut their outgoing edges.

### Outside consumers
**The construct atlas** (beast `/data2/james/construct-claims`; the same scripts are in contrast_hub `cc/`) runs ns-pond in two ways.

- **The application, from a copy of ns-pond at `9e96082` with its own catalog:**
  - `ingest add --search` with PubMed, OpenAlex and Semantic Scholar;
  - `ingest run --stage download|extract --select pending --manifest …`.

  The copy carries two local patches that main lacks: a `pdftotext` PDF engine with `reflow_pdftotext`, and a `pmc_efetch` switch on `PmcExtractor`.
- **Library calls:**
  - `services.coordinate_space.sectionize`, used by `claim_chain.py` (the corpus claim scoring) and `build_silver.py`;
  - `services.paper_parse.sections` and `section_at`;
  - `extractors.pdf_extractor.reflow_pdftotext` (patched);
  - `extractors.pmc_extractor.PmcExtractor` (patched);
  - `clients.sciencedirect.ScienceDirectClient` with `services.query_dialect`.
- **Data read straight from the production catalog** (`mode=ro`):
  - the tables `artifacts`, `aliases` and `searches`;
  - the blob layout;
  - the normalized record's `name.normalized["ns-pond contrast set"]`;
  - `normalization/data/task_inventory_v3.json`, read by file path.

  These are data contracts, and they stay stable across the split.

**Lab scripts on beast:** 180 one-off analysis scripts under `/data2/james` import ns-pond from pinned copies.
- Most imported names:
  - `CreateAnalysesService`: 40
  - `config.load_settings`: 24
  - `normalization.api`: 24
  - the private `cli.main._settings`: 19
  - `Catalog`: 18
  - the private `cli.main._catalog`: 18
  - `offloaded.normalize_input`: 17
  - `CoordinateParsingClient`: 15
- No public function opens a catalog from settings, so scripts reach into the CLI's private helpers.

**pondie, study_schema and neurostore** import no ns-pond code.
- pondie reads the corpus folders (`data/<id>/…`).
- neurostore reads the study_schema record and holds fixtures of normalized records.
- The dependency runs the other way: ns-pond pins study_schema, pondie, pondie-astra and nspond-tables.

A GitHub code search of the neurostuff org finds no other importer.

**Running jobs import from pinned snapshots, not from a checkout of main:**
- the MeSH/Europe PMC ingest runs from `mesh-epmc-ingest-20261128/iw`;
- the weekly job runs from `ns-pond-weekly/iw`, a copy with a `COMMIT` file;
- production run worktrees are detached.

A move on main changes what a job imports only when its snapshot is refreshed.

## Packages

```mermaid
flowchart BT
  offload[nspond-offload]
  base[nspond-base<br/>catalog, stage engine, identifiers, http]
  corpus[nspond-corpus<br/>search, metadata, download, extract, text structure]
  coords[nspond-coordinates<br/>tables, prose, roles, space, records]
  norm[nspond-normalize<br/>normalize, modality]
  pondie[(pondie)]
  app[ingestion_workflow<br/>stage order, CLI, Neurostore upload, sync output]
  cc[construct atlas]
  corpus --> base
  coords --> corpus
  coords --> offload
  norm --> corpus
  norm --> offload
  norm --> pondie
  app --> coords
  app --> norm
  cc --> corpus
```

Arrows point at what a package imports. No package imports the one above it, and `nspond-offload` imports nothing from ns-pond.

### nspond-base
- **Holds:**
  - `catalog` (store, blobs, fingerprint, models, invariants, backup, merges, schema);
  - the engine (`pipeline.stage`, `plan`, `scheduler`, `selection`, `upstream`, `exclusions`);
  - identifiers (`models.ids`, `utils.doi`, `pmcid`, `pmid`, `preprints`);
  - `utils.http`, `isolation`, `progress` and `console`, `services.logging`;
  - `ModelUnavailable`.
- **Public interface:**
  - `Catalog`, `ArticleRef`, `Artifact`, `Status`, `Outcome`, `Run`, `fingerprint`;
  - the `Stage` protocol, `Context`, `StagePlan` and `run_stages`;
  - a `StageRegistry` that applications fill;
  - `open_catalog(settings)`, which replaces the CLI's private `_catalog`.
- **Ports it owns:**
  - `Evidence`: whether two identifiers name one work, which alias merges ask.
    - `Catalog.register` and the merge methods already take it as an argument. `catalog.store` imports it only for annotations and for the `Unreadable` exception.
    - Base keeps a protocol and the exception. The registry lookups that answer it live in corpus.
  - The stage registry, which `selection` and `upstream` read instead of importing `pipeline.stages`.
- **Settings:** its own small settings object (catalog root, data root, workers), not the full `Settings`.
- **Third-party:** httpx, requests, tenacity, tqdm.

### nspond-corpus
- **Holds:**
  - **literature:** the PubMed, OpenAlex, Semantic Scholar, Crossref, Europe PMC, ScienceDirect, NLM, ORCID and DOI-registry clients; `query_dialect`; `search`; `corresponding_authors`; identity evidence;
  - **acquisition and conversion:** extractors, Docling/MinerU/PDF conversion, `download_check`, `supplements`, `licenses`, `citations`;
  - **text structure:** sections, offsets, captions;
  - **link clients:** OSF, OpenNeuro, re3data, JPND, SciCrunch; `data_sources`;
  - the corpus models (`models.download`, `extract`, `metadata`, `notices`).
- **Stages:** download, supplements, extract, metadata, notices, reflist, references, links, datasources, plus the new choice of the article's text (fix 1 below).
- **Public interface:**
  - search by query and providers;
  - extractors by source;
  - `sectionize`, `sections`, `section_at`, `OffsetMap`, and the caption functions;
  - `article_text(catalog, article)`: the chosen text and its source;
  - `is_a_meta_analysis`.
- **Data contracts:** `ExtractedContent` and `ExtractedTable` with no coordinates (fix 9), study_schema `Section`, the catalog artifacts its stages write, and the corpus folder layout pondie reads.
- **Extras:** the GPU converters (Docling with torch, MinerU) are an optional extra, so a text-only corpus installs without torch.

### nspond-coordinates
- **Holds:**
  - triage's table gate;
  - `create_analyses`, `set_roles`, `column_shift`, `coordinate_flags`, `nuextract_payload`, `naming`, `extraction_signs`, prompts;
  - the coordinate-parsing and prose LLM clients;
  - `coordinate_text`, `prose_passages`, `prose_text`, `coordinate_space.read_space`;
  - `models.analysis` and `models.statistics`;
  - record assembly (`paper_parse`);
  - reading coordinates from extracted tables (fix 9).
- **Stages:** triage, analyses, passages, prose, resolve, roles, space, record, evidence.
- **Public interface:** the stages, `CreateAnalysesService`, `CoordinateParsingClient`, `build_document`, and `assemble(article) → ParsedPaper`.
- **Third-party:** torch, transformers, openai, nspond-tables, study_schema.
- The construct atlas's claim scoring would be a sibling package on the same corpus.

### nspond-normalize
- **Stages:** normalize and modality.
- **Holds:** `normalization/` until its rules move to pondie, and `normalize_assign`.
- **Depends on:** corpus (modality reads the methods text through `sections`), offload, and pondie.

### nspond-offload
- **Holds:** `offload.contract` (Bundle, BundleDir, InputRow, ResultRow, RunSpec, Shard), `offload.remote` (Remote, job states), `cluster/job.py` and `cluster/merge.py`.
- **Machine settings:** `Machine` moves in with it.
- **Excluded:** export, pull, import and normalize glue. They read 20 names from `stages.offloaded` and go with the stages they serve.
- **Third-party:** huggingface_hub here. vLLM, peft and torch are installed only on the clusters.

### ingestion_workflow (the application)
- **Holds:**
  - the stage order and the registry wiring;
  - the CLI;
  - sync's writing of the ns-pond folders;
  - upload, record_upload, `neurostore_ingest`, `db`, `discover`;
  - linkprobe (does a linked dataset hold NIfTI files?);
  - the funnel report and coverage;
  - `migrate` and `identity_plan`.
- **Policy settings it sets:** "most tables" as the rule that picks the article's text, and "records only for papers with tables".

## Stage placement

Each stage's required upstream stage is from the stage classes.

| stage | requires | package |
|---|---|---|
| download | – | corpus |
| supplements | download | corpus |
| extract | download | corpus |
| reflist | download | corpus |
| metadata | extract | corpus |
| notices | metadata | corpus |
| references | extract (text: fix 1) | corpus |
| links | extract (text: fix 1) | corpus |
| datasources | sync → the chosen text (fix 1) | corpus |
| linkprobe | links | application |
| triage | metadata | coordinates |
| analyses | triage | coordinates |
| passages | extract | coordinates |
| prose | passages | coordinates |
| resolve | prose | coordinates |
| roles | analyses or resolve | coordinates |
| space | roles | coordinates |
| sync | space | split (fix 2) |
| record | sync | coordinates |
| evidence | record | coordinates |
| normalize | evidence | normalize |
| modality | triage → normalize and the chosen text (fix 5) | normalize |
| upload | sync | application |
| record_upload | normalize | application |

The packages are layers, not phases run one after another: metadata (corpus) runs between passages and prose (coordinates), because the prose model needs the title and abstract. The application keeps the run order.

## Stages that do not fit, and their fixes

1. **The article's text is chosen by a table rule.**
   - Today, `triage.judged_extraction` keeps the extraction with the most tables (`_most_tables`), sync writes it as `text.txt`, and passages, links, references and datasources read it.
   - Fix: corpus owns that choice as a stage with a rule setting. ns-pond keeps "most tables", and the construct atlas can pick by prose.
2. **sync is the gate for everything after extraction.**
   - Today, record, upload and datasources require sync, and sync requires space with the `tables` flag.
   - Fix: split it into record assembly (coordinates) and writing the folders (application). "Records only for papers with tables" becomes an application setting.
3. **record and evidence** are whole-paper LLM extraction on TACC. They belong to coordinates and share offload with normalize.
4. **triage:** its table gate is coordinates. `is_a_meta_analysis` classifies the paper type, and `paper_parse` imports it from the triage stage, so it moves to corpus.
5. **modality** reads normalized records and falls back to the methods text. It reads that text through corpus's `sections`.
6. **linkprobe** is neuroimaging-specific and stays in the application. links, references, reflist and datasources are generic corpus enrichment.
7. **upload and record_upload** send to Neurostore and stay in the application.
8. **`pipeline.stage.publication_types`** and **`stages.passages.MAX_PASSAGES`** are imported by `paper_parse` from pipeline modules. They move to base and coordinates.
9. **Coordinates read at extract time.**
   - ACE, pubget, Elsevier and the PDF extractor read coordinates from tables while extracting (`extractors.utils.coordinate_from_row`), into `ExtractedTable.coordinates`, `contains_coordinates` and `space`.
   - Fix: corpus keeps the table, and coordinates reads its coordinates in a step of its own. This changes the extract fingerprint, so it is the last corpus change, and it needs its own re-extraction plan.

## Moves that make the package graph acyclic

Simulated against the measured graph: assign the modules as above and retarget these names, and the package graph has no cycles.
- **`extractors.utils` is a grab bag:**
  - `normalize_minus`, `_MINUS_CHARS` and `table_figures` go to coordinates' text helpers;
  - `recovering_xml_parser` and `safe_hash_stem` go to base;
  - `build_downloaded_file` stays in corpus;
  - `coordinate_from_row` goes to coordinates (fix 9).
- **Imports of the pipeline from outside it:**
  - `publication_types` goes to base, `is_a_meta_analysis` to corpus, `MAX_PASSAGES` to coordinates;
  - `ModelUnavailable` goes to base.
- **`catalog.evidence`** goes to corpus behind the `Evidence` port. `catalog.invariants`, which uses `same_work`, goes with it.
- **`selection` and `upstream`** read the stage registry instead of importing `STAGE_TYPES`, `build`, `upstream_of`, `PROSE_STAGES`, `AnalysesStage` and `passes_unseen`.
- **`services.offload`** splits into the generic package and the per-stage glue.
- **`ingestion_workflow/__init__`** stops importing `config`, so importing any submodule stops loading pydantic-settings.
- **Settings:** each package takes its own settings object. The extractors' fallback `settings or load_settings()` goes.

## Splits compared

**Packages that ship stages on a shared base, vs plain libraries.**
- With libraries only, the construct atlas would still have to install and run the whole application (torch, pondie, nspond-tables) to search, download and extract, and its patched copy would stay a fork.
- With stage packages, it installs `nspond-base` and `nspond-corpus` and keeps its own catalog, as it does today.
- The cost is the two ports in base (Evidence and the stage registry), both of which the measured graph needed anyway.

**uv workspace vs separate repos.**
- With separate repos, each move above that crosses a package becomes a PR in two repos plus a pin bump.
- ns-pond's `pyproject.toml` already has nine git dependencies. Four of them, study_schema, pondie, pondie-astra and nspond-tables, must name commits that agree with each other, and keeping them aligned is a recurring cost.
- A workspace keeps one CI run over every package and one PR per move. pondie already uses this layout for `packages/pondie-astra`.

## Extraction order

Each step is its own PR, and each move step changes no behaviour, proven against main with `preserving-behavior`.

1. **Text structure of nspond-corpus**, and the workspace layout (`packages/nspond-corpus`).
   - Moves `sectionize`, `sections`, `section_at` and the section labels; `offsets`; and the caption functions (`extractors.figure_captions`).
   - Every caller is repointed, with no re-exports left behind.
   - This is what `claim_chain.py` imports.
2. **The construct atlas's `pdftotext` engine into main** (#278), with its tests. The `pmc_efetch` switch is dropped. The construct atlas can then run main. Docling on CPU was measured as the alternative and is about 250 times slower per PDF (22.6 s against 0.09 s) for no gain in recovered text.
3. **nspond-offload.** It depends only on `Machine`. Raise `cluster/job.py`'s 60% coverage first.
4. **The moves above, inside `ingestion_workflow`.** Each is small, and none changes a fingerprint. Add the public `open_catalog`.
5. **nspond-base.** It has the largest fan-in, so it comes after the moves that cut its outgoing edges (the Evidence and registry ports).
6. **Fixes 1 and 2:** the text choice and the sync split. ns-pond's outputs stay byte-identical under its rule settings.
7. **The rest of nspond-corpus**, with the acquisition stages. The construct atlas switches from its fork to `nspond-base` and `nspond-corpus`.
8. **nspond-coordinates**, then fix 9 with a re-extraction plan.
9. **Normalization rules into pondie**, then nspond-normalize.

The beast scripts that import moved names from their pinned copies keep working until they are pointed at a newer main.

## First step

The first extraction PR creates `packages/nspond-corpus` (import name `nspond_corpus`) with a `text` subpackage:
- `nspond_corpus.text.sections`: `sectionize` and its heading rules, `sections`, `section_at`, the section labels, and the supplement heading;
- `nspond_corpus.text.offsets`: `OffsetMap`, `Chain`, `sub`, `wrap`, `diff` and `sha256`;
- `nspond_corpus.text.captions`: `captions_digest`, `squash`, `dedupe`, `append_legends`, `take_xml_figures` and `take_html_figures`.

The package depends only on the standard library and study_schema (for `Section`). Its tests move with it. The root `pyproject.toml` declares the workspace and depends on `nspond-corpus`. CI installs both packages in editable mode.

**Runs that set `PYTHONPATH=<worktree>`** (production run worktrees and snapshots) also need `<worktree>/packages/nspond-corpus/src`. Until then, they fail on import, loudly. The PR says so, and the neurostuff-ops beast notes get the new line.

## Notes
- **Text structure is narrower than first measured.** The first measured "text" component also held `coordinate_text`, `prose_passages` and `prose_text`. Those find coordinates in prose, so they belong to coordinates, not corpus.
- **`reference_lists` waits for the identifier move** in step 5. It needs `normalize_doi`, which goes to base.
- **The construct atlas's catalog reads** (tables, blob layout, record fields, inventory path) are data contracts. Renaming any of them is a change to the construct atlas, outside this split.
