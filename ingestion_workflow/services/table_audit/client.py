"""The auditor: one table to an OpenAI-compatible server (vLLM serving Qwen4), its reply back.

Sampling is the bake-off's (LS6 auditor-pilot configs/qwen4-modular.json): Qwen's recommended
thinking settings at reasoning effort "high". `max_tokens` shrinks to fit a long prompt in
`audit_max_model_len` (about 3 characters a token, with 512 tokens to spare). A server that
stops answering is `ModelUnavailable`, so the stage stops and its articles stay pending; a server
that answers but fails one input fails that table only. `audit_api_base` may name several
servers, comma-separated (one engine per GPU, as `scripts/audit/ls6-serve-qwen4.sbatch` serves
them): each request goes to the one with fewest of this process's requests in
flight. With several LS6 jobs, `audit_servers_file` lists the engines
and when each job ends (`scripts/audit/audit-ls6.sh` keeps it).

With `reply_schema`, the server holds the reply after the reasoning to that JSON schema (vLLM
structured output, applied once the qwen4 reasoning parser sees the reasoning end): of the first
11,900 tables of the nspond re-audit, 7 came back "fixed" with no answer object (James,
2026-12-12). The schema is not part of `request`, so the keys of replies read without it still
match and those replies are reused.

`ask(..., max_tokens=)` raises the reply's budget for a retry of a reply cut off at its limit,
still within the context. A table the auditor could not finish even then goes to a hosted model
(Luna), with the same prompt and a strict JSON schema for its final object, by one of two routes
(`audit_fallback_route`): `CodexFallbackClient`, `codex exec` on the `codex login` account, or
`FallbackClient`, the Portkey gateway with an API key.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass
from pathlib import Path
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
    """The auditor's servers, each request to the least busy: `audit_api_base` (fixed), or the
    engines listed in `audit_servers_file`, which the runner rewrites as LS6 serving jobs start
    and end.

    Each line of the servers file is `<base url> <job end, unix seconds>`, then, for an engine
    another LS6 job serves (a guest: the same weights under another name), the name it serves
    them as, a file holding its API key and, optionally, how many requests this process may have
    in flight there (so the guest's own work keeps its share). The file is read again when it changes, so a job
    that starts mid-run joins it. An engine whose job ends within
    `audit_stop_before_end_minutes` gets no new request; one that stops answering is dropped for
    the run, and its request goes to the next engine. Only when no engine is left is the server
    `ModelUnavailable`: the stage stops and its articles stay pending.
    """

    def __init__(self, settings, reply_schema: Optional[Dict[str, Any]] = None) -> None:
        self.model = settings.audit_model
        self.reply_format = ({"response_format": {"type": "json_schema", "json_schema": {
            "name": "audit_reply", "schema": reply_schema, "strict": True}}}
            if reply_schema else {})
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
        #: base -> (the model name it serves, its API key file) for a guest engine.
        self._guests: Dict[str, tuple] = {}
        #: base -> the semaphore holding a guest to its requests in flight.
        self._caps: Dict[str, threading.Semaphore] = {}
        self._read_at: Optional[float] = None
        self._dead: Dict[str, str] = {}
        self._turn = 0
        #: base -> this process's requests in flight there.
        self._busy: Dict[str, int] = {}
        self._lock = threading.Lock()

    def _client(self, base: str) -> openai.OpenAI:
        if base not in self._clients:
            key = self.key
            guest = self._guests.get(base)
            if guest and guest[1]:
                with open(guest[1]) as fh:
                    key = fh.read().strip()
            self._clients[base] = openai.OpenAI(base_url=base, api_key=key,
                                                timeout=self.timeout, max_retries=2)
        return self._clients[base]

    def served(self, base: str) -> str:
        """The model name `base` serves the auditor's weights as: `audit_model`, or a guest's."""
        guest = self._guests.get(base)
        return guest[0] if guest else self.model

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
        self._read_at, ends, guests = stamp, {}, {}
        try:
            for line in open(self.servers_file).read().splitlines():
                parts = line.split()
                if len(parts) in (2, 4, 5):
                    ends[parts[0]] = float(parts[1])
                if len(parts) in (4, 5):
                    guests[parts[0]] = (parts[2], parts[3])
                if len(parts) == 5 and parts[0] not in self._caps:
                    self._caps[parts[0]] = threading.Semaphore(max(1, int(parts[4])))
        except (OSError, ValueError):
            pass
        for base in set(self._clients) & {b for b in ends if guests.get(b) != self._guests.get(b)}:
            del self._clients[base]  # its name or key changed
        self._ends, self._guests = ends, guests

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
            # The engine with fewest of this process's requests in flight: replies vary in length,
            # so taking engines in turn queued on one while another had free slots (2026-12-10:
            # 16 running and 93 waiting on one small-node engine, 9 running on another). Ties go
            # in turn.
            self._turn += 1
            turn = live[self._turn % len(live):] + live[:self._turn % len(live)]
            base = min(turn, key=lambda b: self._busy.get(b, 0))
            self._busy[base] = self._busy.get(base, 0) + 1
            return base

    def _done(self, base: str) -> None:
        with self._lock:
            self._busy[base] -= 1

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
            cap = self._caps.get(base)
            started = time.monotonic()
            try:
                if cap is not None:
                    cap.acquire()
                try:
                    response = client.chat.completions.create(
                        **{**self.request(system, user, max_tokens), **self.reply_format,
                           "model": self.served(base)})
                finally:
                    if cap is not None:
                        cap.release()
                    self._done(base)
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
            if self._healthy(client, base):
                raise RuntimeError(f"server error on this input after {tries} tries: {last}")
            with self._lock:
                self._dead.setdefault(base, f"no answer in {tries} tries: {last}"[:200])
            # The next engine takes it; with none left, `_next` stops the stage.

    def _healthy(self, client: openai.OpenAI, base: str) -> bool:
        try:
            listed = client.with_options(max_retries=0).models.list()
            return any(m.id == self.served(base) for m in listed.data)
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


#: Codex's tools, off: an audit is one prompt and one JSON answer (pondie's `CodexCaller`, which
#: measured them at about 9k input tokens a call). Only the names the installed codex lists are
#: passed, since an unknown `--disable` name fails the call.
_CODEX_TOOLS = ("apps", "browser_use", "browser_use_external", "computer_use", "goals", "hooks",
                "image_generation", "in_app_browser", "multi_agent", "plugins", "shell_tool",
                "skill_search", "sleep_tool", "tool_suggest", "unified_exec", "view_image")
#: One turn, no session saved, no user config or rules, no write access.
_CODEX_EXEC_FLAGS = ("--json", "--ephemeral", "--skip-git-repo-check", "--sandbox", "read-only",
                     "--ignore-user-config", "--ignore-rules")
#: A codex answer that holds for every table: a spent allowance, an account or model refused.
REFUSED = re.compile(r"usage limit|401|403|unauthori[sz]ed|not logged in|model_not_found|"
                     r"not supported", re.I)
#: Credentials that would make codex bill an API key instead of the `codex login` account.
_API_KEY_ENV = ("OPENAI_API_KEY", "CODEX_API_KEY", "OPENAI_BASE_URL", "AUDIT_FALLBACK_API_KEY")


class CodexFallbackClient:
    """The fallback through `codex exec` (`audit_codex_binary`) on the `codex login` account, as
    pondie's `CodexCaller` sends a call: the audit's system prompt as codex's instructions, the
    table as the prompt, `REPLY_SCHEMA` as `--output-schema`, codex's tools off, an empty
    directory per call. `audit_fallback_model` may be a gateway id (`@provider/gpt-6-luna`): the
    model name after the slash is sent. Codex reports no finish reason, so a reply is "stop".

    A codex that cannot be run, a usage limit spent, or an account refused is
    `FallbackUnavailable` for the rest of the run; the table keeps its answer and is offered to
    the fallback again on the next run."""

    def __init__(self, settings) -> None:
        model = settings.audit_fallback_model or ""
        self.model = model.split("/", 1)[1] if model.startswith("@") else model
        self.reasoning_effort = settings.audit_fallback_reasoning_effort
        self.binary = settings.audit_codex_binary
        self.timeout = settings.audit_timeout
        self._disabled: Optional[tuple] = None
        self._refused: Optional[str] = None
        self._lock = threading.Lock()

    def _features(self) -> tuple:
        with self._lock:
            if self._disabled is None:
                try:
                    listed = subprocess.run([self.binary, "features", "list"], capture_output=True,
                                            text=True, check=True, timeout=120).stdout
                except (OSError, subprocess.SubprocessError) as exc:
                    self._refused = f"cannot run `{self.binary} features list`: {exc}"[:300]
                    raise FallbackUnavailable(self._refused) from exc
                known = {line.split()[0] for line in listed.splitlines() if line.strip()}
                self._disabled = tuple(name for name in _CODEX_TOOLS if name in known)
            return self._disabled

    def args(self, work: Path, system: str) -> list:
        """The `codex exec` command for one call in directory `work` (instructions and schema
        written there)."""
        instructions, schema = work / "instructions.md", work / "schema.json"
        instructions.write_text(system, encoding="utf-8")
        schema.write_text(json.dumps(REPLY_SCHEMA), encoding="utf-8")
        config = {"model_reasoning_effort": json.dumps(self.reasoning_effort),
                  "model_instructions_file": json.dumps(str(instructions)),
                  "include_environment_context": "false",
                  "include_permissions_instructions": "false",
                  "include_apps_instructions": "false", "web_search": '"disabled"'}
        return [self.binary, "exec", *_CODEX_EXEC_FLAGS, "-m", self.model,
                *(a for k, v in config.items() for a in ("-c", f"{k}={v}")),
                *(a for name in self._features() for a in ("--disable", name)),
                "--output-schema", str(schema), "-"]

    def ask(self, system: str, user: str) -> Reply:
        if self._refused:
            raise FallbackUnavailable(self._refused)
        env = {k: v for k, v in os.environ.items() if k not in _API_KEY_ENV}
        started = time.monotonic()
        with tempfile.TemporaryDirectory(prefix="audit-codex-") as work:
            args = self.args(Path(work), system)
            try:
                done = subprocess.run(args, input=user, capture_output=True, text=True, cwd=work,
                                      env=env, timeout=self.timeout)
            except subprocess.TimeoutExpired as exc:
                raise FallbackUnavailable(
                    f"codex exec gave no answer in {self.timeout:.0f}s") from exc
            except OSError as exc:
                with self._lock:
                    self._refused = self._refused or f"cannot run {self.binary}: {exc}"[:300]
                raise FallbackUnavailable(self._refused) from exc
        body, output_tokens, failure = codex_events(done.stdout)
        if output_tokens is None:
            detail = failure or done.stderr.strip()[-300:] or f"exit status {done.returncode}"
            why = f"codex exec ({self.model}): {detail}"[:300]
            if REFUSED.search(detail):
                with self._lock:  # spent or refused for every table: asked once per run
                    self._refused = self._refused or why
            raise FallbackUnavailable(why)
        return Reply(content=body, finish="stop", completion_tokens=output_tokens,
                     seconds=round(time.monotonic() - started, 1))


def codex_events(stdout: str):
    """(final message, output tokens or None when the turn did not complete, failure) out of
    `codex exec --json`'s event stream."""
    body = failure = ""
    tokens = None
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        kind = event.get("type")
        if kind == "item.completed" and (event.get("item") or {}).get("type") == "agent_message":
            body = event["item"].get("text", "")
        elif kind == "turn.completed":
            tokens = ((event.get("usage") or {}).get("output_tokens") or 0)
        elif kind == "turn.failed":
            failure = (event.get("error") or {}).get("message", "")
        elif kind == "error":
            failure = failure or event.get("message", "")
    return body, tokens, failure
