"""Offloaded stages: runs made on a cluster from a bundle, and imported back.

`export` writes a bundle, `nspond_offload.remote` pushes it and submits and watches its
jobs, `pull` fetches and imports what they wrote (through `importer`), and
`nspond_offload.contract` is the bundle's format. The job each shard runs is
`nspond_offload/cluster/job.py`, shipped with every bundle.
"""
