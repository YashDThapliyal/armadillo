"""Validated structured output over one provider adapter: one provider, one model, no retries.

``StructuredClient`` owns validation, re-prompting, and cost. Adapters own the wire format. Retrying
transient errors and failing over belong to the router, so transient errors pass through unchanged.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Iterable, Mapping
from decimal import Decimal
from http import HTTPStatus
from typing import Any, Protocol

import httpx
from pydantic import BaseModel, Field, SecretStr, ValidationError

from phalanx.core.errors import (
    MalformedModelOutputError,
    ModelContentFlaggedError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    PermanentError,
    PhalanxError,
)
from phalanx.core.types import Dollars, Frozen
from phalanx.llm.interface import Message, ModelRequest, ModelResponse, Provider, Usage

TOKENS_PER_MILLION = 1_000_000
MAX_ERROR_DETAIL_CHARS = 500
REDACTED = "[redacted]"

# Keywords one or both providers refuse in strict mode. Pydantic still enforces them on the reply,
# and a violation comes back to the model as a validation error.
_UNSUPPORTED_KEYWORDS = frozenset(
    {
        "default",
        "discriminator",
        "exclusiveMaximum",
        "exclusiveMinimum",
        "maxItems",
        "maxLength",
        "maximum",
        "minItems",
        "minLength",
        "minimum",
        "multipleOf",
        "pattern",
        "uniqueItems",
    }
)
_NAME_TO_SCHEMA_KEYWORDS = frozenset({"$defs", "properties"})
_SCHEMA_LIST_KEYWORDS = frozenset({"allOf", "anyOf", "oneOf", "prefixItems"})
_SCHEMA_KEYWORDS = frozenset({"additionalProperties", "items"})
_REF_KEYWORDS = frozenset({"$defs", "$ref"})
_HIDDEN_BODY_STATUSES = frozenset({HTTPStatus.UNAUTHORIZED, HTTPStatus.FORBIDDEN})


class UnpricedModelError(PermanentError):
    """A client was built for a model with no price, so its spending could not be measured."""


class MalformedOutputExhaustedError(MalformedModelOutputError):
    """Re-prompts ran out. ``usage`` is what the failed attempts cost, so it can be settled."""

    def __init__(self, message: str, usage: Usage) -> None:
        super().__init__(message)
        self.usage = usage


class ModelRefusedError(PermanentError):
    """The model declined. This is an answer, not a fault: nothing retries or re-routes it.

    ``usage`` is what the refused call cost, so a run can settle it and report it honestly.
    """

    def __init__(
        self,
        message: str,
        *,
        usage: Usage,
        provider: Provider,
        model: str,
        category: str | None = None,
    ) -> None:
        super().__init__(message)
        self.usage = usage
        self.provider = provider
        self.model = model
        self.category = category

    def with_usage(self, usage: Usage) -> ModelRefusedError:
        """The same refusal, reporting ``usage`` instead."""
        return ModelRefusedError(
            str(self),
            usage=usage,
            provider=self.provider,
            model=self.model,
            category=self.category,
        )


class LongPromptPrice(Frozen):
    """Rates for the whole request, input and output, once its prompt passes a length."""

    above_input_tokens: int = Field(ge=0)
    input_usd_per_mtok: Dollars
    output_usd_per_mtok: Dollars


class ModelPrice(Frozen):
    input_usd_per_mtok: Dollars
    output_usd_per_mtok: Dollars
    long_prompt: LongPromptPrice | None = None

    def cost_usd(self, *, input_tokens: int, output_tokens: int) -> Decimal:
        """What one HTTP attempt costs. Rates depend on that attempt's own prompt length."""
        long = self.long_prompt
        rates = long if long is not None and input_tokens > long.above_input_tokens else self
        return (
            input_tokens * Decimal(str(rates.input_usd_per_mtok))
            + output_tokens * Decimal(str(rates.output_usd_per_mtok))
        ) / TOKENS_PER_MILLION


class AdapterReply(Frozen):
    """One HTTP attempt's result. Spent tokens are reported even when the output is unusable.

    ``malformed_reason`` is set when the provider's answer holds no usable output, such as a
    missing tool call. ``refusal_reason`` is set when the model or the provider's safety system
    declined, which is not malformed output and is never re-prompted. ``text`` is what the model
    said, and may be empty.
    """

    text: str
    usage: Usage
    malformed_reason: str | None = None
    refusal_reason: str | None = None
    refusal_category: str | None = None


class ProviderAdapter(Protocol):
    """One provider, one model, one HTTP attempt."""

    @property
    def provider(self) -> Provider:
        """The provider this adapter calls."""
        ...

    @property
    def model(self) -> str:
        """The model this adapter requests, and the key into the price table."""
        ...

    def build_body(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> bytes:
        """The exact request body ``send`` posts for these arguments, with nothing left out.

        ``send`` posts these very bytes, so what the router measures cannot drift from what goes
        on the wire: instructions, tool names, and descriptions an adapter adds are all in it.
        """
        ...

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        """Make one attempt, forcing output into ``schema``.

        Raises ``ModelTimeoutError``, ``ModelRateLimitedError``, ``ModelServerError``, or
        ``ModelRequestError``. Never puts the API key in an error or a log. The attempt as a whole
        has a deadline, which a server that keeps sending cannot extend.
        """
        ...


class StructuredClient:
    """A ``ModelClient`` for one adapter. Budget checks and failover live in the router above it."""

    def __init__(
        self, adapter: ProviderAdapter, *, prices: Mapping[str, ModelPrice], max_reprompts: int
    ) -> None:
        if max_reprompts < 0:
            raise ValueError("max_reprompts must not be negative")
        if adapter.model not in prices:
            raise UnpricedModelError(f"no price configured for model {adapter.model!r}")
        self._adapter = adapter
        self._price = prices[adapter.model]
        self._max_reprompts = max_reprompts

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        """Return output validated against ``schema``, charged with every attempt's tokens.

        A refusal raises ``ModelRefusedError`` at once, without a re-prompt.
        """
        json_schema = schema.model_json_schema()
        messages = request.messages
        spent: tuple[Usage, ...] = ()
        problem = ""
        for _ in range(self._max_reprompts + 1):
            reply = await self._adapter.send(
                system=request.system,
                messages=messages,
                schema=json_schema,
                max_output_tokens=request.max_output_tokens,
            )
            spent = (*spent, reply.usage)
            if reply.refusal_reason is not None:
                raise ModelRefusedError(
                    f"{self._adapter.model} refused: {reply.refusal_reason}",
                    usage=self._total(spent),
                    provider=self._adapter.provider,
                    model=self._adapter.model,
                    category=reply.refusal_category,
                )
            parsed = _parse(reply, schema)
            if not isinstance(parsed, str):
                return ModelResponse[T](
                    output=parsed,
                    usage=self._total(spent),
                    provider=self._adapter.provider,
                    model=self._adapter.model,
                )
            problem = parsed
            messages = (*messages, *_reprompt_turns(reply.text, problem))
        raise MalformedOutputExhaustedError(
            f"{self._adapter.model} output still malformed after "
            f"{self._max_reprompts} re-prompts: {problem}",
            usage=self._total(spent),
        )

    def _total(self, attempts: Iterable[Usage]) -> Usage:
        """Add up attempts, each priced on its own: rates can depend on the prompt's length."""
        counted = tuple(attempts)
        cost = sum(
            (
                self._price.cost_usd(input_tokens=u.input_tokens, output_tokens=u.output_tokens)
                for u in counted
            ),
            Decimal(0),
        )
        return Usage(
            input_tokens=sum(u.input_tokens for u in counted),
            output_tokens=sum(u.output_tokens for u in counted),
            cost_usd=float(cost),
        )


def _parse[T: BaseModel](reply: AdapterReply, schema: type[T]) -> T | str:
    """Return the validated output, or a description of what is wrong with it."""
    if reply.malformed_reason is not None:
        return reply.malformed_reason
    try:
        return schema.model_validate_json(reply.text)
    except ValidationError as exc:
        return _describe(exc)


def _describe(exc: ValidationError) -> str:
    errors = exc.errors(include_url=False, include_context=False, include_input=False)
    return "; ".join(
        f"{'.'.join(str(part) for part in error['loc']) or 'output'}: {error['msg']}"
        for error in errors
    )


def _reprompt_turns(text: str, problem: str) -> tuple[Message, ...]:
    """Build the turns that show the model its mistake. Providers reject empty assistant turns."""
    correction = Message(
        role="user",
        content=f"Your previous output was rejected: {problem}\n"
        "Respond again with output that satisfies the required schema.",
    )
    if not text.strip():
        return (correction,)
    return (Message(role="assistant", content=text), correction)


def strict_schema(schema: Mapping[str, Any]) -> dict[str, Any]:
    """Rewrite a Pydantic JSON schema into the subset the providers' strict modes accept.

    Every object closes and requires all of its properties. Open maps cannot be expressed, so they
    are left as they are and the provider rejects the request, rather than the model being forced
    to return an empty map.
    """
    if "$ref" in schema:
        return {key: _strict_value(key, schema[key]) for key in schema if key in _REF_KEYWORDS}
    rewritten = {
        ("anyOf" if keyword == "oneOf" else keyword): _strict_value(keyword, value)
        for keyword, value in schema.items()
        if keyword not in _UNSUPPORTED_KEYWORDS
    }
    is_closable = schema.get("additionalProperties", False) is False
    if schema.get("type") != "object" or not is_closable:
        return rewritten
    return {
        **rewritten,
        "additionalProperties": False,
        "required": list(schema.get("properties", {})),
    }


def _strict_value(keyword: str, value: Any) -> Any:
    if keyword in _NAME_TO_SCHEMA_KEYWORDS:
        return {name: strict_schema(child) for name, child in value.items()}
    if keyword in _SCHEMA_LIST_KEYWORDS:
        return [strict_schema(child) for child in value]
    if keyword in _SCHEMA_KEYWORDS and isinstance(value, Mapping):
        return strict_schema(value)
    return value


def checked_api_key(api_key: SecretStr) -> SecretStr:
    """Reject a key that cannot be a header value, before an encoding error can quote it."""
    value = api_key.get_secret_value()
    if not value or not (value.isascii() and value.isprintable()) or " " in value:
        raise ModelRequestError("API key is empty or contains characters invalid in a header")
    return api_key


def checked_deadline(deadline_s: float) -> float:
    """Reject a deadline that would fire at once or never."""
    if not (math.isfinite(deadline_s) and deadline_s > 0):
        raise ValueError(f"deadline_s must be positive and finite, got {deadline_s}")
    return deadline_s


def encode_body(body: Mapping[str, Any]) -> bytes:
    """Serialize a request body once, compactly, so measuring it and sending it agree."""
    return json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


async def post_json(
    client: httpx.AsyncClient,
    *,
    provider: Provider,
    url: str,
    headers: Mapping[str, str],
    body: bytes,
    http_timeout: httpx.Timeout,
    deadline_s: float,
    api_key: SecretStr,
) -> httpx.Response:
    """Make one POST of ``body`` as JSON: a 2xx response, or the matching typed error.

    ``http_timeout`` limits silence, so a server sending slow fragments never trips it. Only
    ``deadline_s`` limits the whole attempt. When it expires ``asyncio.timeout`` raises
    ``TimeoutError``. Cancellation from outside, even a caller's own ``asyncio.timeout``, leaves
    this block as ``CancelledError``, so it is never mistaken for a provider that was too slow.

    The httpx exception is dropped from the chain because its request carries the key's header.
    """
    try:
        async with asyncio.timeout(deadline_s):
            response = await client.post(
                url,
                headers={**headers, "content-type": "application/json"},
                content=body,
                timeout=http_timeout,
            )
    except TimeoutError:
        raise ModelTimeoutError(f"{provider} did not finish within {deadline_s}s") from None
    except httpx.TimeoutException:
        raise ModelTimeoutError(f"{provider} did not answer within the deadline") from None
    except httpx.RequestError as exc:
        raise ModelServerError(f"{provider} connection failed: {type(exc).__name__}") from None
    if not response.is_success:
        raise _status_error(provider, response, api_key)
    return response


def parse_envelope[E: BaseModel](provider: Provider, response: httpx.Response, model: type[E]) -> E:
    """Read a 2xx body. One we cannot read is the provider's fault and may not recur."""
    try:
        return model.model_validate_json(response.content)
    except ValidationError:
        raise ModelServerError(f"{provider} returned an unreadable response body") from None


def _status_error(provider: Provider, response: httpx.Response, api_key: SecretStr) -> PhalanxError:
    status = response.status_code
    if status == HTTPStatus.TOO_MANY_REQUESTS:
        return ModelRateLimitedError(
            f"{provider} rate limited the request",
            retry_after_s=_retry_after_seconds(response.headers.get("retry-after")),
        )
    if status >= HTTPStatus.INTERNAL_SERVER_ERROR:
        return ModelServerError(f"{provider} returned HTTP {status}")
    detail = _error_detail(response, api_key)
    low = detail.lower()
    if "cybersecur" in low or "flagged" in low or "content was flagged" in low:
        return ModelContentFlaggedError(
            f"{provider} flagged the request content: HTTP {status}{detail}"
        )
    return ModelRequestError(f"{provider} rejected the request: HTTP {status}{detail}")


def _retry_after_seconds(header: str | None) -> float | None:
    """Parse the seconds form, the only one the providers send. Anything else means no hint."""
    if header is None:
        return None
    try:
        seconds = float(header)
    except ValueError:
        return None
    return seconds if math.isfinite(seconds) and seconds >= 0 else None


class _ErrorInfo(BaseModel):
    message: str


class _ErrorBody(BaseModel):
    error: _ErrorInfo


def _error_detail(response: httpx.Response, api_key: SecretStr) -> str:
    """Quote the provider's reason, scrubbed. Auth failures are not quoted: they can echo a key."""
    if response.status_code in _HIDDEN_BODY_STATUSES:
        return ""
    try:
        message = _ErrorBody.model_validate_json(response.content).error.message
    except ValidationError:
        return ""
    scrubbed = message.replace(api_key.get_secret_value(), REDACTED)
    return f": {scrubbed[:MAX_ERROR_DETAIL_CHARS]}"
