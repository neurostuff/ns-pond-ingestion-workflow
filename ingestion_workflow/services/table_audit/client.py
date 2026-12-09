"""The auditor: one table to an OpenAI-compatible server (vLLM serving Qwen4), its reply back.

Sampling is the bake-off's (LS6 auditor-pilot configs/qwen4-modular.json): Qwen's recommended
thinking settings at reasoning effort "high". `max_tokens` shrinks to fit a long prompt in
`audit_max_model_len` (about 3 characters a token, with 512 tokens to spare). A server that
stops answering is `ModelUnavailable`, so the stage stops and its articles stay pending; a server
that answers but fails one input fails that table only. `audit_api_base` may name several
servers, comma-separated (one engine per GPU, as `scripts/audit/ls6-serve-qwen4.sbatch` serves
them): requests take them in turn. With several LS6 jobs, `audit_servers_file` lists the engines
and when each job ends (`scripts/audit/audit-ls6.sh` keeps it).

`ask(..., max_tokens=)` raises the reply's budget for a retry of a reply cut off at its limit,
still within the context. `FallbackClient` asks a hosted model (Luna, gpt-*-luna on the Portkey
gateway) for a table the auditor could not finish even then, with the same prompt and a strict
JSON schema for its final object.
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass
from typing import Any, Dict, Optional

import openai

from ingestion_workflow.clients.model_server import ModelUnavailable

#: Sent with every request. Part of the audit stage's fingerprint.
SAMPLING: Dict[str, Any] = {
    "temperature": 1.0,
    "top_p": 0.95,
    "presence_penalty": 0.0,
    "extra_body": {"top_k": 20, "min_p": 0.0, "repetition_penalty": 1.0,
                   "reasoning_effort": "high"},
}


@dataclass
class Reply:
    content: str
    finish: Optional[str]
    completion_tokens: Optional[int]
    seconds: float


class AuditClient:
    """The auditor's servers, asked in turn: `audit_api_base` (fixed), or the engines listed in
    `audit_servers_file`, which the runner rewrites as LS6 serving jobs start and end.

    Each line of the servers file is `<base url> <job end, unix seconds>`. The file is read again
    when it changes, so a job that starts mid-run joins it. An engine whose job ends within
    `audit_stop_before_end_minutes` gets no new request; one that stops answering is dropped for
    the run, and its request goes to the next engine. Only when no engine is left is the server
    `ModelUnavailable`: the stage stops and its articles stay pending.
    """

    def __init__(self, settings) -> None:
        self.model = settings.audit_model
        self.base_url = settings.audit_api_base
        self.max_tokens = settings.audit_reply_budget
        self.max_model_len = settings.audit_max_model_len
        self.key = getattr(settings, "llm_api_key", None) or "none"
        self.timeout = settings.audit_timeout
        self.servers_file = getattr(settings, "audit_servers_file", None)
        self.margin = 60 * getattr(settings, "audit_stop_before_end_minutes", 15)
        self._clients: Dict[str, openai.OpenAI] = {}
        self._ends: Dict[str, float] = {
            base.strip(): float("inf") for base in (self.base_url or "").split(",")
            if base.strip()}
        self._read_at: Optional[float] = None
        self._dead: Dict[str, str] = {}
        self._turn = 0
        self._lock = threading.Lock()

    def _client(self, base: str) -> openai.OpenAI:
        if base not in self._clients:
            self._clients[base] = openai.OpenAI(base_url=base, api_key=self.key,
                                                timeout=self.timeout, max_retries=2)
        return self._clients[base]

    def _refresh(self) -> None:
        """Read the servers file again if it changed (under the lock)."""
        if not self.servers_file:
            return
        try:
            stamp = os.stat(self.servers_file).st_mtime_ns
        except OSError:
            stamp = None
        if stamp == self._read_at:
            return
        self._read_at, ends = stamp, {}
        try:
            for line in open(self.servers_file).read().splitlines():
                parts = line.split()
                if len(parts) == 2:
                    ends[parts[0]] = float(parts[1])
        except (OSError, ValueError):
            pass
        self._ends = ends

    def live(self) -> list:
        """The engines that may take a new request now, in turn order."""
        with self._lock:
            self._refresh()
            now = time.time()
            return [b for b, end in self._ends.items()
                    if b not in self._dead and end - now > self.margin]

    def _next(self) -> str:
        with self._lock:
            self._refresh()
            now = time.time()
            live = [b for b, end in self._ends.items()
                    if b not in self._dead and end - now > self.margin]
            if not live:
                gone = "; ".join(f"{b}: {why}" for b, why in self._dead.items())
                raise ModelUnavailable(
                    f"no {self.model} engine left with {self.margin // 60} minutes to run"
                    + (f" (stopped answering: {gone})" if gone else ""))
            self._turn += 1
            return live[self._turn % len(live)]

    def budget(self, system: str, user: str, max_tokens: Optional[int] = None) -> int:
        room = self.max_model_len - (len(system) + len(user)) // 3 - 512
        return max(1024, min(max_tokens or self.max_tokens, room))

    def request(self, system: str, user: str, max_tokens: Optional[int] = None) -> Dict[str, Any]:
        return {"model": self.model, "max_tokens": self.budget(system, user, max_tokens),
                "messages": [{"role": "system", "content": system},
                             {"role": "user", "content": user}],
                **SAMPLING}

    def ask(self, system: str, user: str, max_tokens: Optional[int] = None) -> Reply:
        while True:
            base = self._next()
            client = self._client(base)
            started = time.monotonic()
            try:
                response = client.chat.completions.create(
                    **self.request(system, user, max_tokens))
            except (openai.APIConnectionError, openai.InternalServerError,
                    openai.RateLimitError) as exc:
                last = f"{type(exc).__name__}: {exc}"
            except openai.BadRequestError:
                raise  # this input only (too long for the model, say)
            except openai.APIStatusError as exc:
                raise ModelUnavailable(
                    f"{base} answered HTTP {exc.status_code} for {self.model}: {exc}") from exc
            else:
                choice = response.choices[0]
                usage = response.usage
                return Reply(content=choice.message.content or "", finish=choice.finish_reason,
                             completion_tokens=usage.completion_tokens if usage else None,
                             seconds=round(time.monotonic() - started, 1))
            tries = client.max_retries + 1
            if self._healthy(client):
                raise RuntimeError(f"server error on this input after {tries} tries: {last}")
            with self._lock:
                self._dead.setdefault(base, f"no answer in {tries} tries: {last}"[:200])
            # The next engine takes it; with none left, `_next` stops the stage.

    def _healthy(self, client: openai.OpenAI) -> bool:
        try:
            listed = client.with_options(max_retries=0).models.list()
            return any(m.id == self.model for m in listed.data)
        except Exception:  # noqa: BLE001 - any failure to answer is an outage
            return False


#: The final object the fallback must return: the prompt's Output section as a strict schema
#: (every object all-required, no extra keys; a point is six values, numbers, text or null).
_VALUE = {"anyOf": [{"type": "number"}, {"type": "string"}, {"type": "null"}]}
_ANSWER = {
    "type": "object", "additionalProperties": False, "required": ["space", "analyses"],
    "properties": {
        "space": {"anyOf": [{"type": "string", "enum": ["MNI", "TAL"]}, {"type": "null"}]},
        "analyses": {"type": "array", "items": {
            "type": "object", "additionalProperties": False,
            "required": ["name", "measure", "points"],
            "properties": {
                "name": {"type": "string"},
                "measure": {"anyOf": [{"type": "string", "enum": ["voxels", "mm^3"]},
                                      {"type": "null"}]},
                "points": {"type": "array", "items": {"type": "array", "items": _VALUE}},
            }}},
    },
}
REPLY_SCHEMA: Dict[str, Any] = {
    "type": "object", "additionalProperties": False,
    "required": ["verdict", "confidence", "doubts", "changes", "target_json"],
    "properties": {
        "verdict": {"type": "string", "enum": ["unchanged", "fixed", "unsure"]},
        "confidence": {"type": "string", "enum": ["high", "low"]},
        "doubts": {"type": "array", "items": {"type": "string"}},
        "changes": {"type": "array", "items": {"type": "string"}},
        "target_json": _ANSWER,
    },
}


class FallbackUnavailable(RuntimeError):
    """The fallback model cannot be asked (no key, a key refused, the gateway down): the table
    keeps its answer and is offered to the fallback again on the next run."""


class FallbackClient:
    """A hosted model for the tables the auditor runs out of room on: `audit_fallback_model`
    (Luna on the Portkey gateway, a fully namespaced id such as
    `@psyc-aid338-ope-333f18/gpt-6-luna`) at `audit_fallback_api_base`, with the key in
    `audit_fallback_api_key` (AUDIT_FALLBACK_API_KEY)."""

    def __init__(self, settings) -> None:
        self.model = settings.audit_fallback_model
        self.max_tokens = settings.audit_fallback_reply_budget
        self.reasoning_effort = settings.audit_fallback_reasoning_effort
        key = settings.audit_fallback_api_key
        self.client = (openai.OpenAI(base_url=settings.audit_fallback_api_base, api_key=key,
                                     timeout=settings.audit_timeout, max_retries=2)
                       if key and settings.audit_fallback_api_base else None)
        self._refused: Optional[str] = None
        self._lock = threading.Lock()

    def request(self, system: str, user: str) -> Dict[str, Any]:
        return {"model": self.model, "max_completion_tokens": self.max_tokens,
                "reasoning_effort": self.reasoning_effort,
                "messages": [{"role": "system", "content": system},
                             {"role": "user", "content": user}],
                "response_format": {"type": "json_schema", "json_schema": {
                    "name": "audit_reply", "schema": REPLY_SCHEMA, "strict": True}}}

    def ask(self, system: str, user: str) -> Reply:
        if self.client is None:
            raise FallbackUnavailable("no fallback key or gateway is configured "
                                      "(audit_fallback_api_key, audit_fallback_api_base)")
        if self._refused:
            raise FallbackUnavailable(self._refused)
        started = time.monotonic()
        try:
            response = self.client.chat.completions.create(**self.request(system, user))
        except (openai.AuthenticationError, openai.PermissionDeniedError,
                openai.NotFoundError) as exc:
            # A key or model refused is refused for every table: asked once per run.
            with self._lock:
                self._refused = self._refused or f"{self.model}: {type(exc).__name__}: {exc}"[:300]
            raise FallbackUnavailable(self._refused) from exc
        except (openai.APIConnectionError, openai.InternalServerError,
                openai.RateLimitError) as exc:
            raise FallbackUnavailable(f"{self.model}: {type(exc).__name__}: {exc}"[:300]) from exc
        choice = response.choices[0]
        usage = response.usage
        # The schema makes the whole reply the final object; the stage reads it as it reads
        # the auditor's (the last object with a verdict).
        return Reply(content=choice.message.content or "", finish=choice.finish_reason,
                     completion_tokens=usage.completion_tokens if usage else None,
                     seconds=round(time.monotonic() - started, 1))
