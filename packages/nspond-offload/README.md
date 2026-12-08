# nspond-offload

Runs of an ns-pond stage made on a cluster rather than in ns-pond's process: a model served
with vLLM on TACC answers a bundle of requests, and the answers come back to be imported. The
boundaries and the order the rest of ns-pond moves in are in `docs/component-boundaries.md` at
the repository root.

- `nspond_offload.contract`: a bundle's format (`Bundle`, `BundleDir`, `InputRow`,
  `ResultRow`, `RunSpec`, `Shard`), the files `export` writes and `pull` reads.
- `nspond_offload.remote`: `Remote`, the commands on one machine through its SSH alias, and
  `push`, `submit`, `job_states` and `check` (`ingest offload setup`).
- `nspond_offload.machine`: `Machine`, a cluster's settings.
- `nspond_offload/cluster/`: `job.py`, which one shard runs on a node, and `merge.py`, which
  merges the adapter. Both are shipped with every bundle and run where ns-pond is not
  installed: `job.py` uses the standard library only.

What goes into a bundle and how its answers are imported belongs to the stages, in
`ingestion_workflow.services.offload`.

Install it with the application from the repository root:
`pip install -e packages/nspond-corpus -e packages/nspond-offload -e '.[test]'`.
