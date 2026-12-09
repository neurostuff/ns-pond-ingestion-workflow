"""Generic LLM client utilities.

A server that does not answer is asked again by the SDK. When it still does not
answer, the server's model listing is asked: if it lists the model, the server is
up and fails on this input alone, which is that input's failure; otherwise
`ModelUnavailable` is raised, and the client stays down without asking again.
"""

from __future__ import annotations

import os
import threading
from typing import Any, Dict, Optional, Type

import openai
from openai import OpenAI
from pydantic import BaseModel, TypeAdapter

from ingestion_workflow.clients.model_server import ModelUnavailable
from ingestion_workflow.config import Settings


class GenericLLMClient:
    """Generic helper around the OpenAI client with Settings integration."""

    def __init__(
        self,
        settings: Optional[Settings] = None,
        *,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        default_model: Optional[str] = None,
    ) -> None:
        self.settings = settings
        self.api_key = self._resolve_api_key(api_key)
        # OPENAI_API_GATEWAY is how the Portkey gateway is named across these
        # projects; a gateway routes by an `@provider/model` id, so the model
        # name carries the provider and only the base url changes here.
        self.base_url = (
            base_url
            or (settings.llm_api_base if settings and settings.llm_api_base else None)
            or os.getenv("OPENAI_API_GATEWAY")
        )
        if not self.api_key:
            raise ValueError(
                "LLM API key must be provided via arguments, "
                "settings.llm_api_key, or environment variables.",
            )
        timeout = settings.llm_timeout if settings and settings.llm_timeout else None
        retries = settings.llm_max_retries if settings and settings.llm_max_retries else None
        # The SDK already backs off exponentially on 429 and 5xx; this only
        # widens the budget, which flex needs and the default tier does not.
        self.client = OpenAI(
            api_key=self.api_key,
            base_url=self.base_url,
            **({"timeout": timeout} if timeout else {}),
            **({"max_retries": retries} if retries else {}),
        )
        if default_model:
            self.default_model = default_model
        elif settings and settings.llm_model:
            self.default_model = settings.llm_model
        elif os.getenv("OPENAI_EMBEDDING_MODEL"):
            self.default_model = os.environ["OPENAI_EMBEDDING_MODEL"]
        else:
            self.default_model = "gpt-4o-mini"
        self._down: Optional[str] = None
        self._lock = threading.Lock()

    def _healthy(self, model: str) -> bool:
        """Whether the server answers its model listing and lists `model`."""
        try:
            listed = self.client.with_options(max_retries=0).models.list()
            return any(m.id == model for m in listed.data)
        except Exception:  # noqa: BLE001 - any failure to answer is an outage
            return False

    def _answer(self, request: Dict[str, Any]):
        """The server's answer to a chat request; `ModelUnavailable` when the server is down
        or will not serve the model, and the error itself when it refuses this input."""
        if self._down:
            raise ModelUnavailable(self._down)
        model = request.get("model") or self.default_model
        try:
            return self.client.chat.completions.create(**request)
        except (openai.APIConnectionError, openai.InternalServerError,
                openai.RateLimitError) as exc:
            # timeouts, refused and dropped connections, 5xx and 429, after the SDK's tries
            last = f"{type(exc).__name__}: {exc}"
        except openai.BadRequestError:
            # The server refused this input (one too long for the model, say): this input only.
            raise
        except openai.APIStatusError as exc:
            raise ModelUnavailable(
                f"{self.base_url} answered HTTP {exc.status_code} for {model}: {exc}"
            ) from exc
        tries = self.client.max_retries + 1
        if self._healthy(model):
            # Up, and failing on this input every time: this input's failure, not an
            # outage, so the ones after it are still asked.
            raise RuntimeError(f"server error on this input after {tries} tries: {last}")
        with self._lock:
            self._down = self._down or (
                f"{model} at {self.base_url} did not answer in {tries} tries: {last}"
            )
        raise ModelUnavailable(self._down)

    def _resolve_api_key(self, override: Optional[str]) -> Optional[str]:
        if override:
            return override
        if self.settings and self.settings.llm_api_key:
            return self.settings.llm_api_key
        for env_var in ("LLM_API_KEY", "OPENAI_API_KEY"):
            candidate = os.getenv(env_var)
            if candidate:
                return candidate
        return None

    def _generate_function_schema(
        self,
        model_class: Type[Any],
        function_name: str,
    ) -> Dict[str, Any]:
        """Generate an OpenAI function-call schema from a Pydantic model or dataclass."""

        def convert_field(field_info: Dict[str, Any]) -> Dict[str, Any]:
            result: Dict[str, Any] = {}
            if "type" in field_info:
                result["type"] = field_info["type"]
            if "description" in field_info:
                result["description"] = field_info["description"]
            if "enum" in field_info:
                result["enum"] = field_info["enum"]
            if "anyOf" in field_info:
                for option in field_info["anyOf"]:
                    enum_values = option.get("enum")
                    if enum_values:
                        result["enum"] = enum_values
                        if option.get("type"):
                            result["type"] = option["type"]
                        break
            if "items" in field_info:
                result["items"] = convert_field(field_info["items"])
            if "minItems" in field_info:
                result["minItems"] = field_info["minItems"]
            if "maxItems" in field_info:
                result["maxItems"] = field_info["maxItems"]
            if field_info.get("type") == "number":
                if "minimum" in field_info:
                    result["minimum"] = field_info["minimum"]
                if "maximum" in field_info:
                    result["maximum"] = field_info["maximum"]
            if "$ref" in field_info:
                result["$ref"] = field_info["$ref"]
            return result

        if isinstance(model_class, type) and issubclass(model_class, BaseModel):
            full_schema = model_class.model_json_schema(
                ref_template="#/$defs/{model}",
            )
        else:
            full_schema = TypeAdapter(model_class).json_schema(ref_template="#/$defs/{model}")
        properties = {
            field_name: convert_field(field_info)
            for field_name, field_info in full_schema.get("properties", {}).items()
        }
        return {
            "name": function_name,
            "description": f"Process a task using the {function_name} function",
            "parameters": {
                "type": "object",
                "properties": properties,
                "required": full_schema.get("required", []),
                "$defs": full_schema.get("$defs", {}),
            },
        }


__all__ = ["GenericLLMClient"]
