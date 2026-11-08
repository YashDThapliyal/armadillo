"""Per-role routing with budgets, rate limits, retries, and failover behind ``ModelClient``.

Every HTTP attempt, whether a first try, a retry, or a re-prompt, goes through ``_MeteredAdapter``,
which sits between ``StructuredClient`` and the real adapter. So each attempt is reserved before it
is sent and settled after, and ``StructuredClient`` needs no knowledge of budgets.

Reservation is measured from the request body the adapter would send, at one byte per token, plus
a positive framing margin. Residual: providers do not publish how they frame a request into tokens,
so the margin is conservative rather than proven.

The budget guarantee is conditional: spending stays within budget provided billing stays within the
reservation bound. A provider that bills above it is recorded at the true cost, because the money
is gone either way, so spending can then exceed the budget, and later reservations are refused.

A call can wait a long time for a rate limit token, so permission to send is checked again at the
last moment. A provider blocked meanwhile wakes its queue at once: those calls release their
reservations, take no token, and fail over.

A refusal is the model's answer, not a provider fault. It is settled at what it cost and raised to
the caller: never retried, never sent to another provider.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import math
import random
import time
import uuid
from collections.abc import Awaitable, Callable, Coroutine, Mapping
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import Any, Protocol, Self

import httpx
import yaml
from pydantic import BaseModel, Field, ValidationError, model_validator

from phalanx.config import Settings
from phalanx.core.errors import (
    DatabaseUnavailableError,
    ModelContentFlaggedError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    NotFoundError,
    PermanentError,
    ProvidersExhaustedError,
    TransientError,
)
from phalanx.core.types import Frozen, Reservation
from phalanx.llm.anthropic import AnthropicAdapter, AnthropicToolChoice
from phalanx.llm.breaker import CircuitBreaker, CircuitBreakerConfig, Permit
from phalanx.llm.budget import to_ledger_usd
from phalanx.llm.client import (
    AdapterReply,
    MalformedOutputExhaustedError,
    ModelPrice,
    ModelRefusedError,
    ProviderAdapter,
    StructuredClient,
)
from phalanx.llm.interface import (
    BudgetLedger,
    Message,
    ModelRequest,
    ModelResponse,
    ModelRole,
    Provider,
    Usage,
)
from phalanx.llm.openai import (
    JSON_OBJECT,
    OPENROUTER_BASE_URL,
    ZAI_BASE_URL,
    ZAI_COMPLETIONS_PATH,
    OpenAIAdapter,
)
from phalanx.llm.ratelimit import TokenBucket

_LOG = logging.getLogger(__name__)

# What a retry or a failover can fix. Database errors are not here: another provider cannot help.
# A content-safety flag is not here either: it is a respected refusal, so retrying it with identical
# content or routing it to another provider would only try to evade the refusal (see ``complete``).
_PROVIDER_FAILURES = (
    ModelTimeoutError,
    ModelRateLimitedError,
    ModelServerError,
)
_ProviderFailure = ModelTimeoutError | ModelRateLimitedError | ModelServerError
# The provider definitely turned these away, so they were not billed. A 5xx is not on this list: it
# can arrive after the work was done, so it stays charged like any other unknown outcome.
_NOT_BILLED = (ModelRateLimitedError, ModelRequestError, ModelContentFlaggedError)


class RoutingConfigError(PermanentError):
    """The routing file is missing, unreadable, or inconsistent."""


class Route(Frozen):
    provider: Provider
    model: str = Field(min_length=1)


class ReasoningEffort(StrEnum):
    """A reasoning-model's effort level. GLM-5.3 defaults to ``max``; lower levels think less."""

    LOW = "low"
    HIGH = "high"
    MAX = "max"


class ModelSpec(ModelPrice):
    """A model's price and declared request bounds.

    ``tool_choice`` is consumed only by the Anthropic adapter. The optional context/output bounds
    let a route reject an impossible request before spending money; omitted bounds preserve legacy
    configurations whose providers did not publish a stable limit. ``reasoning_effort`` and
    ``request_timeout_s`` are per-model inference settings: the first is sent to providers that
    accept it (Z.ai GLM), the second overrides the global request timeout for slow reasoning models.
    Both are recorded in the frozen routing config, so they enter the routing fingerprint.
    """

    tool_choice: AnthropicToolChoice | None = None
    context_window_tokens: int | None = Field(default=None, ge=1)
    max_output_tokens: int | None = Field(default=None, ge=1)
    reasoning_effort: ReasoningEffort | None = None
    request_timeout_s: float | None = Field(default=None, gt=0)


class FailoverPair(Frozen):
    primary: Route
    fallback: Route


class RateLimit(Frozen):
    """What the provider allows the whole account, however many processes share it."""

    requests_per_second: float = Field(gt=0, allow_inf_nan=False)
    burst: int = Field(ge=1)

    def for_process_share(self, process_share: int) -> RateLimit:
        """One process's part. Together, ``process_share`` processes stay within this limit.

        Burst rounds down, and a share too small to hold one token is refused rather than rounded
        up, because rounding up would let the processes exceed the limit together.
        """
        if process_share < 1:
            raise RoutingConfigError(f"process_share must be at least 1, got {process_share}")
        burst = self.burst // process_share
        if burst < 1:
            raise RoutingConfigError(
                f"burst {self.burst} cannot give each of {process_share} processes one token"
            )
        return RateLimit(requests_per_second=self.requests_per_second / process_share, burst=burst)


class AccountingConfig(Frozen):
    reservation_ttl_s: float = Field(gt=0, allow_inf_nan=False)
    ledger_timeout_s: float = Field(gt=0, allow_inf_nan=False)
    # One byte per token is the only figure that bounds what a byte-based tokenizer can produce.
    # Anything above 1 would under-reserve some prompts, so a config cannot ask for it.
    input_bytes_per_token: int = Field(ge=1, le=1)
    # Added to the measured request body for what the provider counts that the body does not show.
    # Positive: a zero margin would claim the body's bytes are the provider's exact count.
    framing_margin_tokens: int = Field(ge=1)


class RoutingConfig(Frozen):
    """The validated contents of ``config/routing.yaml``."""

    models: dict[str, ModelSpec]
    roles: dict[ModelRole, Route]
    # Explicit task categories override role defaults. Keys come from trusted task metadata.
    task_types: dict[str, Route] = Field(default_factory=dict)
    # Optional: a strict single-provider run has no failover entry.
    failover: tuple[FailoverPair, ...] = ()
    rate_limits: dict[Provider, RateLimit]
    circuit_breaker: CircuitBreakerConfig
    accounting: AccountingConfig

    @model_validator(mode="after")
    def _check_consistent(self) -> Self:
        missing_roles = set(ModelRole) - set(self.roles)
        if missing_roles:
            raise ValueError(f"roles without a model: {sorted(missing_roles)}")
        fallbacks = {pair.primary: pair.fallback for pair in self.failover}
        if len(fallbacks) != len(self.failover):
            raise ValueError("a primary is listed in failover more than once")
        for pair in self.failover:
            if pair.primary.provider is pair.fallback.provider:
                raise ValueError(f"failover for {pair.primary.model} stays on the same provider")
        if any(not key.strip() for key in self.task_types):
            raise ValueError("task type routing keys must not be blank")
        self._check_routes(
            (*self.roles.values(), *self.task_types.values(), *fallbacks, *fallbacks.values())
        )
        return self

    def _check_routes(self, routes: tuple[Route, ...]) -> None:
        for route in routes:
            spec = self.models.get(route.model)
            if spec is None:
                raise ValueError(f"no price for model {route.model}")
            if route.provider is Provider.ANTHROPIC and spec.tool_choice is None:
                raise ValueError(f"no tool_choice for Anthropic model {route.model}")
            if route.provider not in self.rate_limits:
                raise ValueError(f"no rate limit for provider {route.provider}")

    def routes_for(self, role: ModelRole, routing_key: str = "") -> tuple[Route, ...]:
        """The explicit task override or role primary, followed by its optional failover."""
        primary = self.task_types.get(routing_key, self.roles[role])
        fallback = next(
            (pair.fallback for pair in self.failover if pair.primary == primary), None
        )
        return (primary,) if fallback is None else (primary, fallback)

    def all_routes(self) -> frozenset[Route]:
        """Every route workers may need, including task overrides and declared fallbacks."""
        primaries = {*self.roles.values(), *self.task_types.values()}
        fallbacks = {pair.fallback for pair in self.failover if pair.primary in primaries}
        return frozenset(primaries | fallbacks)


def load_routing_config(path: Path) -> RoutingConfig:
    """Read and validate a routing file, raising ``RoutingConfigError`` with what is wrong."""
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
        return RoutingConfig.model_validate(raw)
    except (OSError, yaml.YAMLError, ValidationError) as exc:
        raise RoutingConfigError(f"invalid routing config {path}: {exc}") from exc


class RetryPolicy(Frozen):
    """Backoff and attempt limits. See ``from_settings`` for where each one comes from."""

    max_retries: int = Field(ge=0)
    backoff_base_s: float = Field(gt=0, allow_inf_nan=False)
    backoff_max_s: float = Field(gt=0, allow_inf_nan=False)
    max_reprompts: int = Field(ge=0)

    @classmethod
    def from_settings(cls, settings: Settings) -> RetryPolicy:
        return cls(
            max_retries=settings.llm_max_retries,
            backoff_base_s=settings.llm_backoff_base_s,
            backoff_max_s=settings.llm_backoff_max_s,
            max_reprompts=settings.llm_malformed_output_retries,
        )


class Rng(Protocol):
    def uniform(self, a: float, b: float) -> float:
        """Return a random float between ``a`` and ``b``."""
        ...


class _ProviderSkippedError(TransientError):
    """The circuit is open or the provider asked us to wait, so no call was made."""


class _Tally:
    """Everything one ``complete`` call has been charged, across attempts and providers.

    An attempt with an unknown outcome adds its full reservation to the cost and no tokens, so the
    reported cost matches what the ledger charged.
    """

    def __init__(self) -> None:
        self._charges: tuple[Usage, ...] = ()

    def add(self, usage: Usage) -> None:
        self._charges = (*self._charges, usage)

    def total(self) -> Usage:
        cost = sum((Decimal(str(u.cost_usd)) for u in self._charges), Decimal(0))
        return Usage(
            input_tokens=sum(u.input_tokens for u in self._charges),
            output_tokens=sum(u.output_tokens for u in self._charges),
            cost_usd=float(cost),
        )


@dataclass(frozen=True)
class _Shared:
    """What every call on one ``RoutedModelClient`` uses."""

    ledger: BudgetLedger
    retry: RetryPolicy
    accounting: AccountingConfig
    buckets: Mapping[Provider, TokenBucket]
    breakers: Mapping[Provider, CircuitBreaker]
    sleep: Callable[[float], Awaitable[None]]
    rng: Rng
    new_id: Callable[[], str]


class _MeteredAdapter:
    """A ``ProviderAdapter`` that reserves, rate limits, retries, and settles each attempt."""

    def __init__(
        self,
        shared: _Shared,
        *,
        adapter: ProviderAdapter,
        price: ModelPrice,
        request: ModelRequest,
        tally: _Tally,
    ) -> None:
        self._shared = shared
        self._adapter = adapter
        self._price = price
        self._request = request
        self._tally = tally
        self._breaker = shared.breakers[adapter.provider]

    @property
    def provider(self) -> Provider:
        return self._adapter.provider

    @property
    def model(self) -> str:
        return self._adapter.model

    def build_body(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> bytes:
        return self._adapter.build_body(
            system=system, messages=messages, schema=schema, max_output_tokens=max_output_tokens
        )

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        """One logical attempt: retries transient failures, each retry reserved afresh."""

        async def call() -> AdapterReply:
            return await self._adapter.send(
                system=system,
                messages=messages,
                schema=schema,
                max_output_tokens=max_output_tokens,
            )

        amount = self._worst_case(system, messages, schema, max_output_tokens)
        for attempt in itertools.count():
            try:
                return await self._guarded(call, amount)
            except _PROVIDER_FAILURES as exc:
                delay = self._retry_delay(exc, attempt)
                if delay is None:
                    raise
            await self._shared.sleep(delay)
        raise AssertionError("unreachable")  # pragma: no cover

    def _worst_case(
        self,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> Decimal:
        """An upper bound on one attempt's cost: the adapter's exact request body at the configured
        bytes per token, a framing margin, and the output limit.

        The body is what the adapter will send, including text it adds itself, so a re-prompt's
        larger body is measured when that re-prompt is reserved.
        """
        body = self._adapter.build_body(
            system=system, messages=messages, schema=schema, max_output_tokens=max_output_tokens
        )
        accounting = self._shared.accounting
        input_tokens = (
            math.ceil(len(body) / accounting.input_bytes_per_token)
            + accounting.framing_margin_tokens
        )
        return to_ledger_usd(
            self._price.cost_usd(input_tokens=input_tokens, output_tokens=max_output_tokens)
        )

    def _retry_delay(
        self,
        exc: ModelTimeoutError | ModelRateLimitedError | ModelServerError,
        attempt: int,
    ) -> float | None:
        """How long to wait before retrying, or ``None`` to leave this provider."""
        retry = self._shared.retry
        retry_after = exc.retry_after_s if isinstance(exc, ModelRateLimitedError) else None
        if attempt >= retry.max_retries or (retry_after or 0.0) > retry.backoff_max_s:
            return None  # a Retry-After beyond the backoff cap means: go elsewhere
        ceiling = min(retry.backoff_max_s, retry.backoff_base_s * 2**attempt)
        delay = max(self._shared.rng.uniform(0.0, ceiling), retry_after or 0.0)
        # A circuit opened meanwhile, or a pause longer than this wait, ends the retries here.
        return delay if self._breaker.accepting_after(delay) else None

    def _report_failure(
        self,
        permit: Permit,
        exc: ModelTimeoutError | ModelRateLimitedError | ModelServerError,
    ) -> None:
        self._breaker.failed(permit)
        retry_after = exc.retry_after_s if isinstance(exc, ModelRateLimitedError) else None
        if retry_after is not None:
            self._breaker.hold_for(retry_after)

    async def _guarded(
        self, call: Callable[[], Awaitable[AdapterReply]], amount: Decimal
    ) -> AdapterReply:
        """One HTTP attempt, reporting what it showed about the provider's health.

        The report comes the moment the provider answers, before settling awaits the ledger, so
        calls queued behind this one cannot send during that wait.
        """
        permit = self._breaker.enter()
        if permit is None:
            raise _ProviderSkippedError(f"{self.provider} is not taking calls right now")

        async def reported() -> AdapterReply:
            try:
                reply = await call()
            except _PROVIDER_FAILURES as exc:
                self._report_failure(permit, exc)
                raise
            self._breaker.succeeded(permit)
            return reply

        try:
            return await self._metered(reported, amount, permit)
        except BaseException:
            self._breaker.abandoned(permit)
            raise

    async def _take_rate_token(self, permit: Permit) -> None:
        """Wait for a token, raising ``_ProviderSkippedError`` if sending is no longer allowed.

        A block cancels the wait, and a cancelled waiter has taken no token. A token that arrives in
        the same instant as a block goes unspent: the limit is under-used, never exceeded.
        """
        if self._breaker.may_send(permit):
            acquire = asyncio.ensure_future(self._shared.buckets[self.provider].acquire())
            try:
                await asyncio.wait(
                    {acquire, self._breaker.next_block()}, return_when=asyncio.FIRST_COMPLETED
                )
            finally:
                if not acquire.done():
                    acquire.cancel()
                    await asyncio.wait({acquire})
            if not acquire.cancelled():
                acquire.result()
                if self._breaker.may_send(permit):
                    return
        raise _ProviderSkippedError(f"{self.provider} became blocked before this call was sent")

    async def _metered(
        self, call: Callable[[], Awaitable[AdapterReply]], amount: Decimal, permit: Permit
    ) -> AdapterReply:
        """Expire, reserve, take a rate limit token, recheck, call, and settle, in that order.

        Nothing awaits between the recheck in ``_take_rate_token`` and the send.
        """
        reservation = Reservation(
            id=self._shared.new_id(),
            run_id=self._request.run_id,
            amount_usd=float(amount),
            role=self._request.role.value,
            provider=self.provider.value,
            model=self.model,
        )
        await self._shared.ledger.expire(self._request.run_id)
        await self._reserve(reservation)
        try:
            await self._take_rate_token(permit)
        except BaseException:
            await self._settle_quietly(reservation.id, Usage())  # nothing was sent
            raise
        try:
            reply = await call()
        except _NOT_BILLED:
            await self._settle_quietly(reservation.id, Usage())
            raise
        except BaseException:
            charged = Usage(cost_usd=reservation.amount_usd)
            self._tally.add(charged)
            await self._settle_quietly(reservation.id, charged)
            raise
        priced = self._priced(reply.usage)
        self._tally.add(priced)
        await self._shielded(lambda: self._shared.ledger.settle(reservation.id, usage=priced))
        return reply

    def _priced(self, usage: Usage) -> Usage:
        cost = self._price.cost_usd(
            input_tokens=usage.input_tokens, output_tokens=usage.output_tokens
        )
        return usage.model_copy(update={"cost_usd": float(cost)})

    async def _reserve(self, reservation: Reservation) -> None:
        ttl = self._shared.accounting.reservation_ttl_s
        try:
            await self._shielded(lambda: self._shared.ledger.reserve(reservation, expires_in_s=ttl))
        except asyncio.CancelledError:
            await self._settle_quietly(reservation.id, Usage())  # it may have landed; nothing sent
            raise

    async def _settle_quietly(self, reservation_id: str, usage: Usage) -> None:
        """Settle on a path already raising something else, which must stay what is raised.

        If this fails the reservation stays open, so ``expire`` charges it in full later. That
        overstates spending rather than risking an overrun.
        """
        try:
            await self._shielded(lambda: self._shared.ledger.settle(reservation_id, usage=usage))
        except NotFoundError:
            _LOG.debug("reservation %s never landed, so there is nothing to settle", reservation_id)
        except TransientError:
            _LOG.exception("could not settle reservation %s; it stays charged", reservation_id)

    async def _shielded(self, operation: Callable[[], Coroutine[Any, Any, None]]) -> None:
        """Finish a ledger write even if the caller is cancelled, then let the cancellation out.

        Only the deadline can abandon the write, so cancellation never loses accounting.
        """
        timeout_s = self._shared.accounting.ledger_timeout_s
        task = asyncio.ensure_future(asyncio.wait_for(operation(), timeout_s))
        cancellation: asyncio.CancelledError | None = None
        while not task.done():
            try:
                await asyncio.wait({task})
            except asyncio.CancelledError as exc:
                cancellation = exc
        if cancellation is not None:
            _log_abandoned_failure(task)
            raise cancellation
        try:
            task.result()
        except TimeoutError as exc:
            raise DatabaseUnavailableError(f"ledger gave no answer in {timeout_s}s") from exc


def _log_abandoned_failure(task: asyncio.Future[None]) -> None:
    """A write that failed while its caller was being cancelled has nowhere else to report."""
    failure = None if task.cancelled() else task.exception()
    if failure is not None:
        _LOG.error("ledger write failed during cancellation: %s", type(failure).__name__)


class RoutedModelClient:
    """A ``ModelClient`` that routes by role and shifts traffic away from a failing provider.

    Spending stays within the run's budget provided billing stays within the reservation bound.

    Raises ``ProvidersExhaustedError`` when every provider has failed or is being avoided,
    ``BudgetExhaustedError`` when an attempt's worst case does not fit, ``ModelRefusedError`` on a
    refusal, and ``DatabaseUnavailableError`` or ``SerializationConflictError`` when the ledger
    cannot record an attempt. ``usage`` on a response or on an error is everything the call
    was charged, including retries, re-prompts, and attempts on another provider.

    ``process_share`` is how many worker processes share the provider limits in ``config``. Each
    client takes its part, so together they stay within those limits.
    """

    def __init__(
        self,
        *,
        config: RoutingConfig,
        adapters: Mapping[Route, ProviderAdapter],
        ledger: BudgetLedger,
        retry: RetryPolicy,
        clock: Callable[[], float],
        sleep: Callable[[float], Awaitable[None]],
        rng: Rng,
        new_id: Callable[[], str],
        process_share: int,
    ) -> None:
        self._config = config
        self._adapters = dict(adapters)
        # Validate every configured route at startup. Selection itself stays request-local so an
        # explicit task category can override its role without creating a separate worker.
        for role in ModelRole:
            self._available_routes(role)
        for routing_key in config.task_types:
            self._available_routes(ModelRole.SPECIALIST, routing_key)
        shares = {
            provider: limit.for_process_share(process_share)
            for provider, limit in config.rate_limits.items()
        }
        self._shared = _Shared(
            ledger=ledger,
            retry=retry,
            accounting=config.accounting,
            buckets={
                provider: TokenBucket(
                    rate_per_s=share.requests_per_second,
                    burst=share.burst,
                    clock=clock,
                    sleep=sleep,
                )
                for provider, share in shares.items()
            },
            # Breakers stay per process on purpose. A limit is a promise to the provider, so it is
            # divided. A breaker is only this process's own evidence: each process learns of an
            # outage from its own calls, at the cost of up to one probe per process after cooldown.
            breakers={
                provider: CircuitBreaker(config.circuit_breaker, clock)
                for provider in config.rate_limits
            },
            sleep=sleep,
            rng=rng,
            new_id=new_id,
        )

    def _available_routes(self, role: ModelRole, routing_key: str = "") -> tuple[Route, ...]:
        routes = tuple(
            r for r in self._config.routes_for(role, routing_key) if r in self._adapters
        )
        if not routes:
            label = routing_key or role.value
            raise RoutingConfigError(f"no adapter for any route of {label}")
        return routes

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        """See ``ModelClient.complete``."""
        tally = _Tally()
        last_failure: TransientError | None = None
        routes = self._available_routes(request.role, request.routing_key)
        for route in routes:
            try:
                self._check_model_bounds(route, request, schema)
                response = await self._client(route, request, tally).complete(request, schema)
            except ModelContentFlaggedError as exc:
                # A respected refusal: do not fail over to another provider to evade it.
                _LOG.warning(
                    "%s refused content for %s: %s", route.provider, request.role.value, exc
                )
                raise
            except (*_PROVIDER_FAILURES, _ProviderSkippedError) as exc:
                _LOG.warning("%s failed for %s: %s", route.provider, request.role.value, exc)
                last_failure = exc
                continue
            except ModelRefusedError as exc:
                raise exc.with_usage(tally.total()) from exc
            except MalformedOutputExhaustedError as exc:
                raise MalformedOutputExhaustedError(str(exc), usage=tally.total()) from exc
            return ModelResponse[T](
                output=response.output,
                usage=tally.total(),
                provider=response.provider,
                model=response.model,
            )
        raise ProvidersExhaustedError(
            f"every provider for role {request.role.value} failed; last: {last_failure}"
        ) from last_failure

    def _check_model_bounds[T: BaseModel](
        self, route: Route, request: ModelRequest, schema: type[T]
    ) -> None:
        """Reject declared model-limit violations before reserving or sending an attempt."""
        spec = self._config.models[route.model]
        if (
            spec.max_output_tokens is not None
            and request.max_output_tokens > spec.max_output_tokens
        ):
            raise ModelRequestError(
                f"{route.model} output limit is {spec.max_output_tokens}, "
                f"requested {request.max_output_tokens}"
            )
        if spec.context_window_tokens is None:
            return
        body = self._adapters[route].build_body(
            system=request.system,
            messages=request.messages,
            schema=schema.model_json_schema(),
            max_output_tokens=request.max_output_tokens,
        )
        accounting = self._config.accounting
        estimated_input = (
            math.ceil(len(body) / accounting.input_bytes_per_token)
            + accounting.framing_margin_tokens
        )
        if estimated_input + request.max_output_tokens > spec.context_window_tokens:
            raise ModelRequestError(
                f"{route.model} context limit is {spec.context_window_tokens} tokens; "
                f"conservative request bound is {estimated_input + request.max_output_tokens}"
            )

    def _client(self, route: Route, request: ModelRequest, tally: _Tally) -> StructuredClient:
        metered = _MeteredAdapter(
            self._shared,
            adapter=self._adapters[route],
            price=self._config.models[route.model],
            request=request,
            tally=tally,
        )
        return StructuredClient(
            metered,
            prices=self._config.models,
            max_reprompts=self._shared.retry.max_reprompts,
        )


def _build_adapter(
    route: Route,
    *,
    settings: Settings,
    config: RoutingConfig,
    http_client: httpx.AsyncClient,
    timeout: httpx.Timeout,
) -> ProviderAdapter | None:
    """The adapter for a route, or ``None`` if its provider has no API key.

    A model may override the global request timeout (``request_timeout_s``); a model without one
    keeps the global, so GPT request semantics are unchanged. The per-route timeout bounds both
    httpx inactivity and the total deadline.
    """
    spec = config.models[route.model]
    deadline = spec.request_timeout_s or settings.llm_request_timeout_s
    route_timeout = timeout if spec.request_timeout_s is None else httpx.Timeout(deadline)
    if route.provider is Provider.ANTHROPIC and settings.anthropic_api_key is not None:
        return AnthropicAdapter(
            client=http_client,
            api_key=settings.anthropic_api_key,
            model=route.model,
            tool_choice=spec.tool_choice or AnthropicToolChoice.AUTO,
            timeout=route_timeout,
            deadline_s=deadline,
        )
    if route.provider is Provider.OPENAI and settings.openai_api_key is not None:
        return OpenAIAdapter(
            client=http_client,
            api_key=settings.openai_api_key,
            model=route.model,
            timeout=route_timeout,
            deadline_s=deadline,
        )
    if route.provider is Provider.OPENROUTER and settings.openrouter_api_key is not None:
        return OpenAIAdapter(
            client=http_client,
            api_key=settings.openrouter_api_key,
            model=route.model,
            timeout=route_timeout,
            deadline_s=deadline,
            base_url=OPENROUTER_BASE_URL,
            provider=Provider.OPENROUTER,
        )
    if route.provider is Provider.ZAI and settings.zai_api_key is not None:
        # Direct Z.ai GLM is OpenAI-compatible but under its own path and JSON-mode only.
        return OpenAIAdapter(
            client=http_client,
            api_key=settings.zai_api_key,
            model=route.model,
            timeout=route_timeout,
            deadline_s=deadline,
            reasoning_effort=None if spec.reasoning_effort is None else spec.reasoning_effort.value,
            base_url=ZAI_BASE_URL,
            provider=Provider.ZAI,
            completions_path=ZAI_COMPLETIONS_PATH,
            structured_output=JSON_OBJECT,
        )
    return None


def build_routed_client(
    *,
    settings: Settings,
    config: RoutingConfig,
    ledger: BudgetLedger,
    http_client: httpx.AsyncClient,
    process_share: int,
) -> RoutedModelClient:
    """Wire a router for a process entrypoint: real clock, real sleep, adapters for known keys.

    ``llm_request_timeout_s`` bounds each attempt twice: as httpx's inactivity timeout, and as the
    total deadline that a server sending slow fragments cannot extend.
    """
    if config.accounting.reservation_ttl_s <= settings.llm_request_timeout_s:
        raise RoutingConfigError("reservation_ttl_s must outlast llm_request_timeout_s")
    slowest = max(
        (spec.request_timeout_s for spec in config.models.values() if spec.request_timeout_s),
        default=0.0,
    )
    if slowest >= config.accounting.reservation_ttl_s:
        raise RoutingConfigError("reservation_ttl_s must outlast every model's request_timeout_s")
    if config.accounting.ledger_timeout_s <= settings.db_command_timeout_s:
        raise RoutingConfigError("ledger_timeout_s must outlast db_command_timeout_s")
    timeout = httpx.Timeout(settings.llm_request_timeout_s)
    routes = config.all_routes()
    built = {
        route: _build_adapter(
            route, settings=settings, config=config, http_client=http_client, timeout=timeout
        )
        for route in routes
    }
    return RoutedModelClient(
        config=config,
        adapters={route: adapter for route, adapter in built.items() if adapter is not None},
        ledger=ledger,
        retry=RetryPolicy.from_settings(settings),
        clock=time.monotonic,
        sleep=asyncio.sleep,
        rng=random.SystemRandom(),
        new_id=lambda: uuid.uuid4().hex,
        process_share=process_share,
    )
