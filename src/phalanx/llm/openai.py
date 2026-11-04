"""OpenAI adapter: Chat Completions over plain HTTP, with a strict ``json_schema`` format."""

from __future__ import annotations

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
COMPLETIONS_PATH = "/v1/chat/completions"
OUTPUT_SCHEMA_NAME = "structured_output"
CONTENT_FILTER_CATEGORY = "content_filter"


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
    ) -> None:
        self._client = client
        self._api_key = checked_api_key(api_key)
        self._model = model
        self._timeout = timeout
        self._deadline_s = checked_deadline(deadline_s)
        self._url = f"{base_url}{COMPLETIONS_PATH}"
        self._provider = provider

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
        instructions = [{"role": "developer", "content": system}] if system else []
        return {
            "model": self._model,
            "max_completion_tokens": max_output_tokens,
            "messages": [
                *instructions,
                *({"role": m.role, "content": m.content} for m in messages),
            ],
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": OUTPUT_SCHEMA_NAME,
                    "strict": True,
                    "schema": strict_schema(schema),
                },
            },
        }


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
