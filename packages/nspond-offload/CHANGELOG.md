# Changelog

## 0.1.0

- `nspond_offload.contract`, `remote` and `cluster/` (`job.py`, `merge.py`), moved unchanged
  from `ingestion_workflow.services.offload`.
- `nspond_offload.machine.Machine`, moved from `ingestion_workflow.config`. Its `infer_group`
  and `merge_group` descriptions now say the groups are nspond-offload's.
- The `infer-*` and `merge-*` environment groups `check` reads, moved from the root
  `pyproject.toml`.
