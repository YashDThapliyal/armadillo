"""OpenAI adapter: Chat Completions over plain HTTP, with a strict ``json_schema`` format."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field, SecretStr

from phalanx.llm.client import (
    AdapterReply,
    checked_api_key,
    checked_deadline,
    encode_body,
    parse_envelope,
    post_json,
    strict_schema,
)
from phalanx.llm.interface import Message, Provider, Usage

DEFAULT_BASE_URL = "https://api.openai.com"
# OpenRouter speaks the OpenAI Chat Completions API; this adapter reaches it by base_url.
OPENROUTER_BASE_URL = "https://openrouter.ai/api"
# Z.ai (GLM) also speaks the OpenAI Chat Completions API, but under its own path, and its models
# honor only JSON mode -- not server-side ``json_schema`` -- so it uses ``json_object`` output.
ZAI_BASE_URL = "https://api.z.ai/api/paas/v4"
COMPLETIONS_PATH = "/v1/chat/completions"
ZAI_COMPLETIONS_PATH = "/chat/completions"
OUTPUT_SCHEMA_NAME = "structured_output"
CONTENT_FILTER_CATEGORY = "content_filter"
# Structured-output modes. ``json_schema`` is server-enforced (OpenAI, OpenRouter). ``json_object``
# is JSON mode only, so the exact schema is stated to the model and validated by the caller.
SCHEMA_ENFORCED = "json_schema"
JSON_OBJECT = "json_object"
_JSON_OBJECT_INSTRUCTION = (
    "Reply with exactly one JSON object and nothing else: no prose, no code fences. "
    "It must conform to this JSON schema:\n"
)


class _Envelope(BaseModel):
    model_config = ConfigDict(frozen=True)


class _WireMessage(_Envelope):
    content: str | None = None
    refusal: str | None = None


class _Choice(_Envelope):
    message: _WireMessage
    finish_reason: str | None = None


class _WireUsage(_Envelope):
    prompt_tokens: int
    completion_tokens: int


class _CompletionBody(_Envelope):
    choices: list[_Choice] = Field(min_length=1)
    usage: _WireUsage


class OpenAIAdapter:
    """One attempt against one OpenAI model. See ``ProviderAdapter``."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        api_key: SecretStr,
        model: str,
        timeout: httpx.Timeout,
        deadline_s: float,
        base_url: str = DEFAULT_BASE_URL,
        provider: Provider = Provider.OPENAI,
        completions_path: str = COMPLETIONS_PATH,
        structured_output: str = SCHEMA_ENFORCED,
        reasoning_effort: str | None = None,
    ) -> None:
        self._client = client
        self._api_key = checked_api_key(api_key)
        self._model = model
        self._timeout = timeout
        self._deadline_s = checked_deadline(deadline_s)
        self._url = f"{base_url}{completions_path}"
        self._provider = provider
        if structured_output not in (SCHEMA_ENFORCED, JSON_OBJECT):
            raise ValueError(f"unknown structured_output mode: {structured_output}")
        self._structured_output = structured_output
        self._reasoning_effort = reasoning_effort

    @property
    def provider(self) -> Provider:
        return self._provider

    @property
    def model(self) -> str:
        return self._model

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        response = await post_json(
            self._client,
            provider=self.provider,
            url=self._url,
            headers={"Authorization": f"Bearer {self._api_key.get_secret_value()}"},
            body=self.build_body(
                system=system,
                messages=messages,
                schema=schema,
                max_output_tokens=max_output_tokens,
            ),
            http_timeout=self._timeout,
            deadline_s=self._deadline_s,
            api_key=self._api_key,
        )
        return _to_reply(parse_envelope(self.provider, response, _CompletionBody))

    def build_body(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> bytes:
        """The request body ``send`` posts, byte for byte. See ``ProviderAdapter.build_body``."""
        return encode_body(self._body_fields(system, messages, schema, max_output_tokens))

    def _body_fields(
        self,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> dict[str, Any]:
        strict = strict_schema(schema)
        instructions = [{"role": "developer", "content": system}] if system else []
        if self._structured_output == JSON_OBJECT:
            # The provider does not enforce a schema server-side, so state it to the model; the
            # caller still validates the parsed object against the same schema.
            instructions.append(
                {"role": "developer", "content": _JSON_OBJECT_INSTRUCTION + json.dumps(strict)}
            )
            response_format: dict[str, Any] = {"type": JSON_OBJECT}
        else:
            response_format = {
                "type": "json_schema",
                "json_schema": {"name": OUTPUT_SCHEMA_NAME, "strict": True, "schema": strict},
            }
        body: dict[str, Any] = {
            "model": self._model,
            "max_completion_tokens": max_output_tokens,
            "messages": [
                *instructions,
                *({"role": m.role, "content": m.content} for m in messages),
            ],
            "response_format": response_format,
        }
        if self._reasoning_effort is not None:
            body["reasoning_effort"] = self._reasoning_effort
        return body


def _to_reply(body: _CompletionBody) -> AdapterReply:
    choice = body.choices[0]
    usage = Usage(input_tokens=body.usage.prompt_tokens, output_tokens=body.usage.completion_tokens)
    text = choice.message.content or choice.message.refusal or ""
    if choice.message.refusal:
        return AdapterReply(text=text, usage=usage, refusal_reason=choice.message.refusal)
    if choice.finish_reason == "content_filter":
        return AdapterReply(
            text=text,
            usage=usage,
            refusal_reason="the provider's content filter removed the output",
            refusal_category=CONTENT_FILTER_CATEGORY,
        )
    return AdapterReply(text=text, usage=usage, malformed_reason=_malformed_reason(choice))


def _malformed_reason(choice: _Choice) -> str | None:
    if choice.finish_reason == "length":
        return "the output was cut off by the output token limit"
    if not choice.message.content:
        return "the model returned no content"
    return None
