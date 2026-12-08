"""The auditor: one table to an OpenAI-compatible server (vLLM serving Qwen4), its reply back.

Sampling is the bake-off's (LS6 auditor-pilot configs/qwen4-modular.json): Qwen's recommended
thinking settings at reasoning effort "high". `max_tokens` shrinks to fit a long prompt in
`audit_max_model_len` (about 3 characters a token, with 512 tokens to spare). A server that
stops answering is `ModelUnavailable`, so the stage stops and its articles stay pending; a server
that answers but fails one input fails that table only. `audit_api_base` may name several
servers, comma-separated (one engine per GPU, as `scripts/audit/ls6-serve-qwen4.sbatch` serves
them): requests take them in turn.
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
        self.max_tokens = settings.audit_max_tokens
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

    def budget(self, system: str, user: str) -> int:
        room = self.max_model_len - (len(system) + len(user)) // 3 - 512
        return max(1024, min(self.max_tokens, room))

    def request(self, system: str, user: str) -> Dict[str, Any]:
        return {"model": self.model, "max_tokens": self.budget(system, user),
                "messages": [{"role": "system", "content": system},
                             {"role": "user", "content": user}],
                **SAMPLING}

    def ask(self, system: str, user: str) -> Reply:
        if self._down:
            raise ModelUnavailable(self._down)
        started = time.monotonic()
        client = self._next()
        try:
            response = client.chat.completions.create(**self.request(system, user))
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
