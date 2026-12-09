"""The auditor: one table to an OpenAI-compatible server (vLLM serving Qwen4), its reply back.

Sampling is the bake-off's (LS6 auditor-pilot configs/qwen4-modular.json): Qwen's recommended
thinking settings at reasoning effort "high". `max_tokens` shrinks to fit a long prompt in
`audit_max_model_len` (about 3 characters a token, with 512 tokens to spare). A server that
stops answering is `ModelUnavailable`, so the stage stops and its articles stay pending; a server
that answers but fails one input fails that table only. `audit_api_base` may name several
servers, comma-separated (one engine per GPU, as `scripts/audit/ls6-serve-qwen4.sbatch` serves
them): requests take them in turn.

`ask(..., max_tokens=)` raises the reply's budget for a retry of a reply cut off at its limit,
still within the context. `FallbackClient` asks a hosted model (Luna, gpt-*-luna on the Portkey
gateway) for a table the auditor could not finish even then, with the same prompt and a strict
JSON schema for its final object.
"""

from __future__ import annotations

import itertools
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
    def __init__(self, settings) -> None:
        self.model = settings.audit_model
        self.base_url = settings.audit_api_base
        self.max_tokens = settings.audit_reply_budget
        self.max_model_len = settings.audit_max_model_len
        key = getattr(settings, "llm_api_key", None) or "none"
        self.clients = [openai.OpenAI(base_url=base.strip(), api_key=key,
                                      timeout=settings.audit_timeout, max_retries=2)
                        for base in (self.base_url or "").split(",") if base.strip()]
        self._turn = itertools.cycle(range(len(self.clients)))
        self._down: Optional[str] = None
        self._lock = threading.Lock()

    def _next(self) -> openai.OpenAI:
        with self._lock:
            return self.clients[next(self._turn)]

    def budget(self, system: str, user: str, max_tokens: Optional[int] = None) -> int:
        room = self.max_model_len - (len(system) + len(user)) // 3 - 512
        return max(1024, min(max_tokens or self.max_tokens, room))

    def request(self, system: str, user: str, max_tokens: Optional[int] = None) -> Dict[str, Any]:
        return {"model": self.model, "max_tokens": self.budget(system, user, max_tokens),
                "messages": [{"role": "system", "content": system},
                             {"role": "user", "content": user}],
                **SAMPLING}

    def ask(self, system: str, user: str, max_tokens: Optional[int] = None) -> Reply:
        if self._down:
            raise ModelUnavailable(self._down)
        started = time.monotonic()
        client = self._next()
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
                f"{client.base_url} answered HTTP {exc.status_code} for {self.model}: {exc}"
            ) from exc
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
            self._down = self._down or (
                f"{self.model} at {client.base_url} did not answer in {tries} tries: {last}")
        raise ModelUnavailable(self._down)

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
