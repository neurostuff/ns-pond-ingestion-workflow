"""The settings of a cluster an offloaded run goes to."""

from __future__ import annotations

from typing import Dict, Optional

from pydantic import BaseModel, ConfigDict, Field


class Machine(BaseModel):
    """A cluster the offloaded stages run on (`ingest offload push/submit/status/pull`)."""

    model_config = ConfigDict(extra="forbid")

    ssh: str = Field(description=(
        "The SSH host alias. Commands reuse its connection, which you open (and answer MFA "
        "for) and keep open; when it is closed a command stops and the bundle stays pending"))
    work: str = Field(description="Bundles, adapters and job logs go under this directory")
    scratch: str = Field(description="Merged models go under this directory")
    partition: str
    account: str
    gpus_per_node: int = 1
    serve_python: str = Field(description="The python of the environment with vLLM")
    train_python: str = Field(description=(
        "The python of the environment with torch, peft and transformers, for the merge"))
    hf_home: str = Field(description="HF_HOME holding the base models; jobs run offline")
    environment: Dict[str, str] = Field(
        default_factory=dict,
        description="Exported in every job before it starts: the machine's compiler and vLLM traps",
    )
    infer_group: Optional[str] = Field(default=None, description=(
        "The optional-dependency group of nspond-offload the serve environment must match "
        "(`offload setup`)"))
    merge_group: Optional[str] = Field(default=None, description=(
        "The optional-dependency group of nspond-offload the train environment must match"))
    max_queued: int = Field(default=30, description="Jobs pending or running at once, at most")
    su_per_node_hour: float = Field(default=1.0, description="What a node-hour is charged")
    su_cap: float = Field(description="`submit` needs --yes for an estimate above this")
