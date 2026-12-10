# scripts/

One-off tools that are not part of the `ingest` command.

| script | what it does |
|---|---|
| `generate_manifest.py` | build a JSONL identifiers manifest from a list of ids |
| `run_elsevier_tables.py` | fetch a few Elsevier articles and dump their tables, for debugging |
| `symbols_as_digits_manifest.py` | list the articles whose stored PDF text the pdf extractor now repairs or sets aside, for `--refresh extract:pdf` |
| `repeated_table_ids_manifest.py` | list the articles whose stored pdf extraction gives two tables one id (a table continued over pages, before 7e3ac063), for `--refresh extract:pdf`, and the exclusions to record again for the pieces numbered on |
| `pdf_rerun.py` | read stored PDFs again with `pdf_engines` on another GPU machine (`export`, `run`), then record the reads through the extract stage (`import`), refusing any whose download changed since; the supplements stage's PDFs the same way (`export-supplements`, `run`, `import-supplements`), a PDF whose bytes changed left for the retry |
| `backfill_download_copies.py` | record the copy (route, version, access, url) of each download stored before the download stage recorded it; a dry run unless `--apply --backup <path>` |
| `rekey_metadata_reads.py` | give triage and prose, and what is made from them, the fingerprints of what they now read of the metadata, where the former formula matches; run once, before the metadata stage re-runs; a dry run unless `--apply --backup <path>` |
| `rekey_analyses_reads.py` | give analyses, and what is made from them, the fingerprints of what analyses now reads (triage's verdict, the extraction, the title and abstract), read from a copy of the catalog from before triage ran again; run once, before analyses re-runs; a dry run unless `--apply --backup <path>` |
| `add_metadata_venue.py` | add the venue (METADATA_VERSION 7) to each metadata record stored under version 6, every other field left as it is, so only sync and upload run again; run once, before the metadata stage re-runs; a dry run unless `--apply --backup <path>` |
| `rewrite_license_ids.py` | respell the licence ids the metadata stored before study_schema 0.11.0 (`cc-by` → `cc_by`), in each metadata payload and summary; run once, before the pipeline runs with 0.11.0; a dry run unless `--apply --backup <path>` |
| `remap_record_keys.py` | point the listed papers' 27B records, and the evidence made on them, at the current parse's keys where each set they name is the same set under a new key (renamed, or its statistics read again); refuses and lists any paper with a missing or ambiguous match; run once, after a catalog backup |
| `repair_doi_collisions.py` | settle the DOIs two catalog articles hold in different case, by `doi_collisions.tsv`; run once, before the schema version 3 migration |
| `migrate_normalized_records.py` | write a copy of the catalog's current task-design-v4 normalize records in the format the construct atlas reads (manifest vocabulary names, links on `CoordinateSet.analyses`, phase atoms from a `phases.jsonl`, the tasks' atoms moved onto their conditions, each contrast's identity and direction written again by the normalizer), in the blob layout of a new `--out` directory with an `index.jsonl`; the catalog is opened read-only and never written; run once |
| `fit_audit_selector.py` | fit the audit stage's naive-Bayes table selector on the audit eval sets and write `services/table_audit/selector.json` |
| `audit/ls6-serve-qwen4.sbatch` | serve the audit model (Qwen4, one engine per A100) on an LS6 node for the audit stage; writes `serving-<job>.txt` once up |
| `audit/audit-ls6.sh` | on beast, forward to every serving LS6 job at once through the ls6 ssh master and run the audit stage; a job with under 15 minutes left gets no new request (`audit_servers_file`) |
| `data_sources/discover.py` | candidate data sources named in `ns-pond` text but missing from the curated dictionary |

The other `data_sources/` scripts help curate `ingestion_workflow/data_sources/curated.tsv`:
RRIDs counted in the corpus (`pull_rrid.py`), EBRAINS KG pages (`ebrains_imaging.py`), official
websites (`*_urls.py`), ENIGMA cohort mining (`enigma*.py`, `fetch_enigma_epmc.py`) and
`compare_source.py`. Pulling the catalogues and matching papers is `ingest data-sources pull`
and the `datasources` stage.

Removed in the catalog refactor, because `ingest` now covers them:

- `reextract_text.py` → `ingest refresh-text`, which carries the offsets stored
  against each text to its new version, or marks them stale.
- `run_playground_pipeline.py` → `ingest run --manifest … --stage …`
- `prune_create_analyses_cache.py` → `ingest run --refresh analyses`, which
  recomputes stale entries instead of deleting rows out from under the index.
