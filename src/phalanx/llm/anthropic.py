"""Anthropic adapter: the Messages API over plain HTTP, with output carried by one tool call."""

from __future__ import annotations

import json
from collections.abc import Mapping
from enum import StrEnum
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, SecretStr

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

DEFAULT_BASE_URL = "https://api.anthropic.com"
MESSAGES_PATH = "/v1/messages"
API_VERSION = "2026-10-21"
OUTPUT_TOOL_NAME = "structured_output"
OUTPUT_TOOL_DESCRIPTION = "Record the final output of this request."
USE_TOOL_INSTRUCTION = f"Give your final answer only by calling the {OUTPUT_TOOL_NAME} tool."


class AnthropicToolChoice(StrEnum):
    """How the output tool is demanded. Which one works depends on the model.

    Some current models, including claude-opus-5-5, claude-sonnet-5-5, and claude-fable-5-1, answer
    a forced ``tool_choice`` with a 400. For those, ``AUTO`` asks in the system prompt, and a reply
    without the call counts as malformed output and is re-prompted.
    """

    FORCED = "forced"
    AUTO = "auto"


class _Envelope(BaseModel):
    model_config = ConfigDict(frozen=True)


class _Block(_Envelope):
    type: str
    text: str | None = None
    name: str | None = None
    input: dict[str, Any] | None = None


class _StopDetails(_Envelope):
    category: str | None = None
    explanation: str | None = None


class _WireUsage(_Envelope):
    input_tokens: int
    output_tokens: int
    cache_creation_input_tokens: int | None = None
    cache_read_input_tokens: int | None = None


class _MessageBody(_Envelope):
    content: list[_Block]
    stop_reason: str | None = None
    stop_details: _StopDetails | None = None
    usage: _WireUsage


class AnthropicAdapter:
    """One attempt against one Anthropic model. See ``ProviderAdapter``."""

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        api_key: SecretStr,
        model: str,
        tool_choice: AnthropicToolChoice,
        timeout: httpx.Timeout,
        deadline_s: float,
        base_url: str = DEFAULT_BASE_URL,
    ) -> None:
        self._client = client
        self._api_key = checked_api_key(api_key)
        self._model = model
        self._tool_choice = tool_choice
        self._timeout = timeout
        self._deadline_s = checked_deadline(deadline_s)
        self._url = f"{base_url}{MESSAGES_PATH}"

    @property
    def provider(self) -> Provider:
        return Provider.ANTHROPIC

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
            headers={
                "x-api-key": self._api_key.get_secret_value(),
                "anthropic-version": API_VERSION,
            },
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
        return _to_reply(parse_envelope(self.provider, response, _MessageBody))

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
        forced = self._tool_choice is AnthropicToolChoice.FORCED
        full_system = system if forced else f"{system}\n\n{USE_TOOL_INSTRUCTION}".strip()
        choice: dict[str, Any] = (
            {"type": "tool", "name": OUTPUT_TOOL_NAME} if forced else {"type": "auto"}
        )
        return {
            "model": self._model,
            "max_tokens": max_output_tokens,
            **({"system": full_system} if full_system else {}),
            "messages": [{"role": m.role, "content": m.content} for m in messages],
            "tools": [
                {
                    "name": OUTPUT_TOOL_NAME,
                    "description": OUTPUT_TOOL_DESCRIPTION,
                    "input_schema": strict_schema(schema),
                    "strict": True,
                }
            ],
            "tool_choice": {**choice, "disable_parallel_tool_use": True},
        }


def _to_reply(body: _MessageBody) -> AdapterReply:
    call = next(
        (b for b in body.content if b.type == "tool_use" and b.name == OUTPUT_TOOL_NAME), None
    )
    said = "".join(b.text or "" for b in body.content if b.type == "text")
    text = json.dumps(call.input) if call is not None else said
    usage = _to_usage(body.usage)
    if body.stop_reason == "refusal":
        details = body.stop_details
        return AdapterReply(
            text=text,
            usage=usage,
            refusal_reason=(details.explanation if details else None) or "no explanation given",
            refusal_category=details.category if details else None,
        )
    return AdapterReply(text=text, usage=usage, malformed_reason=_malformed_reason(body, call))


def _malformed_reason(body: _MessageBody, call: _Block | None) -> str | None:
    if body.stop_reason == "max_tokens":
        return "the output was cut off by the output token limit"
    if call is None:
        return f"the model did not call the {OUTPUT_TOOL_NAME} tool"
    return None


def _to_usage(wire: _WireUsage) -> Usage:
    """Count cache tokens as input. Requests set no caching, so at worst this overstates spend."""
    cached = (wire.cache_creation_input_tokens or 0) + (wire.cache_read_input_tokens or 0)
    return Usage(input_tokens=wire.input_tokens + cached, output_tokens=wire.output_tokens)
