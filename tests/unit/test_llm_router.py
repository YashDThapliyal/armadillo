"""The router on fake providers, a fake clock, and a seeded RNG. Nothing waits on real time."""

import asyncio
import json
import random
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

import httpx
import pytest
from pydantic import BaseModel, SecretStr

from phalanx.config import Settings
from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    MalformedModelOutputError,
    ModelRateLimitedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    ProvidersExhaustedError,
)
from phalanx.core.types import BudgetSnapshot, Reservation, RunId
from phalanx.llm.anthropic import AnthropicToolChoice
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import AdapterReply, MalformedOutputExhaustedError, ModelRefusedError
from phalanx.llm.interface import (
    BudgetLedger,
    Message,
    ModelClient,
    ModelRequest,
    ModelRole,
    Provider,
    Usage,
)
from phalanx.llm.router import (
    AccountingConfig,
    CircuitBreakerConfig,
    FailoverPair,
    ModelSpec,
    RateLimit,
    RetryPolicy,
    Route,
    RoutedModelClient,
    RoutingConfig,
    RoutingConfigError,
    _CircuitBreaker,
    build_routed_client,
    load_routing_config,
)

RUN = RunId("run-1")
ROUTING_YAML = Path(__file__).resolve().parents[2] / "config" / "routing.yaml"
VALID = '{"name": "web01"}'
BUDGET = 1000.0
THRESHOLD = 5
COOLDOWN_S = 30.0
TTL_S = 300.0
MAX_RETRIES = 3
# $1 per million tokens both ways, so a cost in microdollars reads as a token count.
CHEAP = Route(provider=Provider.ANTHROPIC, model="a-model")
BACKUP = Route(provider=Provider.OPENAI, model="o-model")
ANTHROPIC_CALL = AdapterReply(text=VALID, usage=Usage(input_tokens=100, output_tokens=50))


class Host(BaseModel):
    name: str


class FakeTime:
    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


Step = AdapterReply | Exception | Callable[[], AdapterReply]


class FakeProvider:
    """Plays a script, then a default behavior. Records every attempt it receives."""

    def __init__(self, route: Route, *script: Step, default: Step = ANTHROPIC_CALL) -> None:
        self._route = route
        self._script = list(script)
        self.default = default
        self.calls: list[tuple[Message, ...]] = []
        self.block: asyncio.Event | None = None
        self.entered = asyncio.Event()

    @property
    def provider(self) -> Provider:
        return self._route.provider

    @property
    def model(self) -> str:
        return self._route.model

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        self.calls.append(messages)
        self.entered.set()
        if self.block is not None:
            await self.block.wait()
        step = self._script.pop(0) if self._script else self.default
        if isinstance(step, Exception):
            raise step
        return step() if callable(step) else step


def routing_config(
    *, burst: int = 1000, threshold: int = THRESHOLD, ledger_timeout_s: float = 1.0
) -> RoutingConfig:
    price = ModelSpec(input_usd_per_mtok=1.0, output_usd_per_mtok=1.0)
    anthropic_price = price.model_copy(update={"tool_choice": AnthropicToolChoice.FORCED})
    limit = RateLimit(requests_per_second=1000.0, burst=burst)
    return RoutingConfig(
        models={CHEAP.model: anthropic_price, BACKUP.model: price},
        roles=dict.fromkeys(ModelRole, CHEAP),
        failover=(
            FailoverPair(primary=CHEAP, fallback=BACKUP),
            FailoverPair(primary=BACKUP, fallback=CHEAP),
        ),
        rate_limits={Provider.ANTHROPIC: limit, Provider.OPENAI: limit},
        circuit_breaker=CircuitBreakerConfig(failure_threshold=threshold, cooldown_s=COOLDOWN_S),
        accounting=AccountingConfig(
            reservation_ttl_s=TTL_S,
            ledger_timeout_s=ledger_timeout_s,
            input_bytes_per_token=1,
            request_overhead_tokens=0,
        ),
    )


class Rig:
    def __init__(
        self,
        primary: FakeProvider | None = None,
        backup: FakeProvider | None = None,
        *,
        budget: float = BUDGET,
        max_retries: int = MAX_RETRIES,
        max_reprompts: int = 1,
        threshold: int = THRESHOLD,
        burst: int = 1000,
        ledger: BudgetLedger | None = None,
        wrap_ledger: Callable[[BudgetLedger], BudgetLedger] | None = None,
        ledger_timeout_s: float = 1.0,
    ) -> None:
        self.time = FakeTime()
        self.primary = primary or FakeProvider(CHEAP)
        self.backup = backup or FakeProvider(BACKUP)
        self.memory = MemoryBudgetLedger(clock=self.time.clock)
        self.memory.add_run(RUN, budget_usd=budget)
        base = ledger or self.memory
        self.ledger = wrap_ledger(base) if wrap_ledger else base
        self.sleep_hook: Callable[[], Awaitable[None]] | None = None
        self._ids = iter(range(1_000_000))
        self.client = RoutedModelClient(
            config=routing_config(
                threshold=threshold, burst=burst, ledger_timeout_s=ledger_timeout_s
            ),
            adapters={CHEAP: self.primary, BACKUP: self.backup},
            ledger=self.ledger,
            retry=RetryPolicy(
                max_retries=max_retries,
                backoff_base_s=1.0,
                backoff_max_s=8.0,
                max_reprompts=max_reprompts,
            ),
            clock=self.time.clock,
            sleep=self._sleep,
            rng=random.Random(7),  # noqa: S311  # a seeded RNG is the point: tests are deterministic
            new_id=lambda: f"res-{next(self._ids)}",
        )

    async def _sleep(self, seconds: float) -> None:
        if self.sleep_hook is not None:
            await self.sleep_hook()
        await self.time.sleep(seconds)

    async def complete(self, content: str = "scan") -> Any:
        return await self.client.complete(request(content), Host)

    async def snapshot(self) -> BudgetSnapshot:
        return await self.memory.snapshot(RUN)


def request(content: str = "scan", *, max_output_tokens: int = 1000) -> ModelRequest:
    return ModelRequest(
        run_id=RUN,
        role=ModelRole.RECON,
        system="",
        messages=(Message(role="user", content=content),),
        max_output_tokens=max_output_tokens,
    )


def worst_case_usd(content: str = "scan", *, max_output_tokens: int = 1000) -> float:
    """Tokens at $1 per million: one input token per byte, plus the output limit."""
    prompt = len(content.encode()) + len(json.dumps(Host.model_json_schema()).encode())
    return (prompt + max_output_tokens) / 1_000_000


def refusal(*, tokens: int = 200) -> AdapterReply:
    return AdapterReply(
        text="",
        usage=Usage(input_tokens=tokens, output_tokens=0),
        refusal_reason="out of scope",
        refusal_category="cyber",
    )


def server_error() -> ModelServerError:
    return ModelServerError("HTTP 500")


def rate_limited(retry_after_s: float | None = None) -> ModelRateLimitedError:
    return ModelRateLimitedError("HTTP 429", retry_after_s=retry_after_s)


# Routing and the plain path


async def test_satisfies_model_client_and_uses_the_roles_primary() -> None:
    rig = Rig()
    client: ModelClient = rig.client

    response = await client.complete(request(), Host)

    assert response.output == Host(name="web01")
    assert response.provider is Provider.ANTHROPIC
    assert response.model == CHEAP.model
    assert len(rig.primary.calls) == 1
    assert rig.backup.calls == []


async def test_success_settles_at_actual_cost_and_holds_no_reservation() -> None:
    rig = Rig()

    response = await rig.complete()

    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(150 / 1_000_000)
    assert response.usage == Usage(input_tokens=100, output_tokens=50, cost_usd=150 / 1_000_000)


# Budget gating


async def test_budget_too_small_for_the_worst_case_raises_without_calling_a_provider() -> None:
    rig = Rig(budget=worst_case_usd() - 0.00001)

    with pytest.raises(BudgetExhaustedError):
        await rig.complete()

    assert rig.primary.calls == []
    assert rig.backup.calls == []


async def test_budget_exactly_covering_the_worst_case_is_enough() -> None:
    rig = Rig(budget=worst_case_usd())

    await rig.complete()

    assert len(rig.primary.calls) == 1


async def test_budget_exhaustion_does_not_fail_over_or_retry() -> None:
    rig = Rig(budget=0.0)

    with pytest.raises(BudgetExhaustedError):
        await rig.complete()

    assert rig.time.sleeps == []
    assert rig.backup.calls == []


async def test_the_long_prompt_rate_applies_to_the_reservation() -> None:
    long_price = ModelSpec.model_validate(
        {
            "input_usd_per_mtok": 1.0,
            "output_usd_per_mtok": 1.0,
            "tool_choice": "forced",
            "long_prompt": {
                "above_input_tokens": 10,
                "input_usd_per_mtok": 1000.0,
                "output_usd_per_mtok": 1000.0,
            },
        }
    )
    time = FakeTime()
    ledger = MemoryBudgetLedger(clock=time.clock)
    ledger.add_run(RUN, budget_usd=worst_case_usd("scan") * 10)
    config = routing_config().model_copy(
        update={"models": {**routing_config().models, CHEAP.model: long_price}}
    )
    client = RoutedModelClient(
        config=config,
        adapters={CHEAP: FakeProvider(CHEAP), BACKUP: FakeProvider(BACKUP)},
        ledger=ledger,
        retry=RetryPolicy(max_retries=0, backoff_base_s=1.0, backoff_max_s=1.0, max_reprompts=0),
        clock=time.clock,
        sleep=time.sleep,
        rng=random.Random(1),  # noqa: S311
        new_id=lambda: "only",
    )

    with pytest.raises(BudgetExhaustedError):
        await client.complete(request("scan"), Host)


# Every attempt is reserved


class RecordingLedger:
    """Delegates to a real ledger, recording the order of everything it is asked to do."""

    def __init__(self, inner: BudgetLedger) -> None:
        self._inner = inner
        self.events: list[str] = []
        self.reserved: list[float] = []
        self.settled: list[Usage] = []

    async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
        self.events.append("reserve")
        self.reserved.append(reservation.amount_usd)
        assert expires_in_s == TTL_S
        await self._inner.reserve(reservation, expires_in_s=expires_in_s)

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        self.events.append("settle")
        self.settled.append(usage)
        await self._inner.settle(reservation_id, usage=usage)

    async def expire(self, run_id: RunId) -> int:
        self.events.append("expire")
        return await self._inner.expire(run_id)

    async def snapshot(self, run_id: RunId) -> BudgetSnapshot:
        return await self._inner.snapshot(run_id)


def recording_rig(*steps: Step, **kwargs: Any) -> tuple[Rig, RecordingLedger]:
    recordings: list[RecordingLedger] = []

    def wrap(inner: BudgetLedger) -> BudgetLedger:
        recordings.append(RecordingLedger(inner))
        return recordings[0]

    rig = Rig(FakeProvider(CHEAP, *steps), wrap_ledger=wrap, **kwargs)
    return rig, recordings[0]


async def test_order_is_expire_reserve_call_settle_for_each_attempt() -> None:
    rig, recording = recording_rig()

    await rig.complete()

    assert recording.events == ["expire", "reserve", "settle"]


async def test_each_retry_is_reserved_again() -> None:
    rig, recording = recording_rig(server_error(), server_error())

    await rig.complete()

    assert recording.events.count("reserve") == 3
    assert recording.events.count("expire") == 3
    assert recording.events.count("settle") == 3


async def test_each_reprompt_is_reserved_and_grows_with_the_longer_prompt() -> None:
    bad = AdapterReply(text="not json", usage=Usage(input_tokens=10, output_tokens=10))
    rig, recording = recording_rig(bad, max_reprompts=2)

    await rig.complete()

    assert recording.events.count("reserve") == 2
    assert recording.reserved[1] > recording.reserved[0]
    assert len(rig.primary.calls) == 2


async def test_a_reprompt_that_no_longer_fits_the_budget_is_refused_before_sending() -> None:
    bad = AdapterReply(text="not json", usage=Usage(input_tokens=1, output_tokens=1))
    rig = Rig(
        FakeProvider(CHEAP, bad),
        budget=worst_case_usd() + 0.00001,  # room for the first attempt, not its longer re-prompt
        max_reprompts=2,
    )

    with pytest.raises(BudgetExhaustedError):
        await rig.complete()

    assert len(rig.primary.calls) == 1
    assert (await rig.snapshot()).spent_usd == pytest.approx(2 / 1_000_000, abs=1e-6)


async def test_expired_reservations_are_collected_before_reserving() -> None:
    rig = Rig()
    abandoned = Reservation(id="died", run_id=RUN, amount_usd=1.0)
    await rig.memory.reserve(abandoned, expires_in_s=10.0)
    rig.time.now += 10.0

    await rig.complete()

    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(1.0 + 150 / 1_000_000)


# What each outcome costs


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(ModelTimeoutError("slow"), id="timeout"),
        pytest.param(ModelServerError("connection lost"), id="connection-or-5xx"),
    ],
)
async def test_unknown_outcome_stays_charged_in_full(error: Exception) -> None:
    rig = Rig(FakeProvider(CHEAP, error))

    response = await rig.complete()

    snapshot = await rig.snapshot()
    charged = worst_case_usd() + 150 / 1_000_000
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(charged, abs=2e-6)
    assert response.usage.cost_usd == pytest.approx(snapshot.spent_usd, abs=2e-6)


@pytest.mark.parametrize(
    "error",
    [pytest.param(rate_limited(), id="429"), pytest.param(ModelRequestError("400"), id="400")],
)
async def test_definite_rejection_settles_at_zero(error: Exception) -> None:
    rig = Rig(
        FakeProvider(CHEAP, default=error), FakeProvider(BACKUP, default=error), max_retries=0
    )

    with pytest.raises((ProvidersExhaustedError, ModelRequestError)):
        await rig.complete()

    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == 0.0


async def test_reported_usage_matches_the_ledger_across_retries_and_failover() -> None:
    primary = FakeProvider(CHEAP, default=ModelTimeoutError("slow"))
    rig = Rig(primary, max_retries=1)

    response = await rig.complete()

    snapshot = await rig.snapshot()
    assert response.provider is Provider.OPENAI
    assert response.usage.input_tokens == 100
    assert response.usage.cost_usd == pytest.approx(snapshot.spent_usd, abs=3e-6)
    assert response.usage.cost_usd > 2 * worst_case_usd()


# Retries and backoff


async def test_transient_failures_retry_up_to_the_limit_then_fail_over() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=2, threshold=100)

    response = await rig.complete()

    assert len(primary.calls) == 3
    assert response.provider is Provider.OPENAI


async def test_backoff_is_full_jitter_under_an_exponential_cap() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=6, threshold=100)

    await rig.complete()

    expected_rng = random.Random(7)  # noqa: S311
    expected = [expected_rng.uniform(0.0, cap) for cap in (1.0, 2.0, 4.0, 8.0, 8.0, 8.0)]
    assert rig.time.sleeps == pytest.approx(expected)


async def test_same_seed_means_same_delays() -> None:
    async def delays() -> list[float]:
        rig = Rig(FakeProvider(CHEAP, default=server_error()), threshold=100)
        await rig.complete()
        return rig.time.sleeps

    assert await delays() == await delays()


async def test_retry_after_is_honored_when_longer_than_the_jitter() -> None:
    rig = Rig(FakeProvider(CHEAP, rate_limited(retry_after_s=7.5)))

    await rig.complete()

    assert rig.time.sleeps == [7.5]
    assert len(rig.primary.calls) == 2


async def test_shorter_retry_after_does_not_shorten_the_backoff() -> None:
    rig = Rig(FakeProvider(CHEAP, rate_limited(retry_after_s=0.0)))

    await rig.complete()

    expected = random.Random(7).uniform(0.0, 1.0)  # noqa: S311
    assert rig.time.sleeps == [pytest.approx(expected)]


async def test_long_retry_after_shifts_traffic_at_once_and_is_honored_for_everyone() -> None:
    primary = FakeProvider(CHEAP, rate_limited(retry_after_s=3600.0))
    rig = Rig(primary)

    first = await rig.complete()
    assert first.provider is Provider.OPENAI
    assert rig.time.sleeps == []

    second = await rig.complete()
    assert second.provider is Provider.OPENAI
    assert len(primary.calls) == 1

    rig.time.now += 3600.0
    third = await rig.complete()
    assert third.provider is Provider.ANTHROPIC


async def test_nothing_is_reserved_while_backing_off() -> None:
    observed: list[float] = []
    rig = Rig(FakeProvider(CHEAP, server_error()))

    async def watch() -> None:
        observed.append((await rig.snapshot()).reserved_usd)

    rig.sleep_hook = watch

    await rig.complete()

    assert observed == [0.0]


# Traffic shifting and the circuit breaker


@pytest.mark.parametrize(
    "failure",
    [pytest.param(rate_limited(), id="429s"), pytest.param(server_error(), id="5xxs")],
)
async def test_sustained_failures_shift_traffic_and_it_returns_after_the_cooldown(
    failure: Exception,
) -> None:
    primary = FakeProvider(CHEAP, default=failure)
    backup = FakeProvider(BACKUP)
    rig = Rig(primary, backup, max_retries=0)

    # Each call tries the primary until the circuit opens.
    for _ in range(THRESHOLD):
        assert (await rig.complete()).provider is Provider.OPENAI
    assert len(primary.calls) == THRESHOLD

    # Now the primary is not even tried.
    for _ in range(10):
        assert (await rig.complete()).provider is Provider.OPENAI
    assert len(primary.calls) == THRESHOLD

    # The provider recovers, but traffic stays away until the cooldown passes.
    primary.default = ANTHROPIC_CALL
    rig.time.now += COOLDOWN_S - 0.001
    assert (await rig.complete()).provider is Provider.OPENAI
    assert len(primary.calls) == THRESHOLD

    # The first call after the cooldown is the probe; its success brings traffic back.
    rig.time.now += 0.001
    backup_calls = len(backup.calls)
    for _ in range(5):
        assert (await rig.complete()).provider is Provider.ANTHROPIC
    assert len(backup.calls) == backup_calls


async def test_a_call_moves_to_the_other_provider_as_soon_as_the_circuit_opens() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=100, threshold=3)

    response = await rig.complete()

    assert response.provider is Provider.OPENAI
    assert len(primary.calls) == 3


async def test_success_resets_the_consecutive_failure_count() -> None:
    primary = FakeProvider(
        CHEAP, *([server_error()] * 2), ANTHROPIC_CALL, *([server_error()] * 2), ANTHROPIC_CALL
    )
    rig = Rig(primary, max_retries=2, threshold=3)

    await rig.complete()
    response = await rig.complete()

    assert response.provider is Provider.ANTHROPIC
    assert len(primary.calls) == 6


async def test_failed_probe_reopens_for_a_full_cooldown_and_its_call_fails_over() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=0, threshold=1)
    await rig.complete()
    assert len(primary.calls) == 1

    rig.time.now += COOLDOWN_S
    probe = await rig.complete()

    assert probe.provider is Provider.OPENAI
    assert len(primary.calls) == 2
    rig.time.now += COOLDOWN_S - 0.001
    await rig.complete()
    assert len(primary.calls) == 2


async def test_only_one_probe_runs_at_a_time_while_the_others_use_the_failover() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=0, threshold=1)
    await rig.complete()
    rig.time.now += COOLDOWN_S
    primary.default = ANTHROPIC_CALL
    primary.block = asyncio.Event()
    primary.entered.clear()

    probe = asyncio.create_task(rig.complete())
    await primary.entered.wait()
    others = [await rig.complete() for _ in range(5)]
    primary.block.set()

    assert all(other.provider is Provider.OPENAI for other in others)
    assert (await probe).provider is Provider.ANTHROPIC
    assert (await rig.complete()).provider is Provider.ANTHROPIC


def test_a_late_success_from_before_the_circuit_opened_does_not_close_it() -> None:
    time = FakeTime()
    breaker = _CircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, cooldown_s=COOLDOWN_S), time.clock
    )
    straggler = breaker.enter()
    failing = breaker.enter()
    assert straggler is not None
    assert failing is not None

    breaker.failed(failing)
    breaker.succeeded(straggler)

    assert breaker.enter() is None


def test_a_late_failure_from_before_the_circuit_opened_does_not_extend_the_cooldown() -> None:
    time = FakeTime()
    breaker = _CircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, cooldown_s=COOLDOWN_S), time.clock
    )
    straggler = breaker.enter()
    failing = breaker.enter()
    assert straggler is not None
    assert failing is not None

    breaker.failed(failing)
    time.now += COOLDOWN_S - 1.0
    breaker.failed(straggler)
    time.now += 1.0

    probe = breaker.enter()
    assert probe is not None
    assert probe.is_probe


@pytest.mark.parametrize(
    "interruption",
    [pytest.param("cancel", id="cancelled"), pytest.param("budget", id="out-of-budget")],
)
async def test_a_probe_that_says_nothing_about_health_does_not_wedge_the_circuit(
    interruption: str,
) -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=0, threshold=1, budget=worst_case_usd() * 4)
    await rig.complete()
    rig.time.now += COOLDOWN_S
    primary.default = ANTHROPIC_CALL

    if interruption == "cancel":
        primary.block = asyncio.Event()
        primary.entered.clear()
        probe = asyncio.create_task(rig.complete())
        await primary.entered.wait()
        probe.cancel()
        await asyncio.gather(probe, return_exceptions=True)
        primary.block = None
    else:
        with pytest.raises(BudgetExhaustedError):
            await rig.client.complete(request("x" * 100_000_000), Host)

    assert (await rig.complete()).provider is Provider.ANTHROPIC


async def test_when_every_provider_fails_it_raises_providers_exhausted() -> None:
    rig = Rig(
        FakeProvider(CHEAP, default=server_error()),
        FakeProvider(BACKUP, default=ModelTimeoutError("slow")),
        max_retries=1,
    )

    with pytest.raises(ProvidersExhaustedError, match="slow") as caught:
        await rig.complete()

    assert len(rig.primary.calls) == 2
    assert len(rig.backup.calls) == 2
    assert isinstance(caught.value.__cause__, ModelTimeoutError)


async def test_when_every_circuit_is_open_it_raises_without_any_call() -> None:
    rig = Rig(
        FakeProvider(CHEAP, default=server_error()),
        FakeProvider(BACKUP, default=server_error()),
        max_retries=0,
        threshold=1,
    )
    with pytest.raises(ProvidersExhaustedError):
        await rig.complete()
    calls = len(rig.primary.calls) + len(rig.backup.calls)

    with pytest.raises(ProvidersExhaustedError):
        await rig.complete()

    assert len(rig.primary.calls) + len(rig.backup.calls) == calls
    assert rig.time.sleeps == []


async def test_permanent_request_error_neither_retries_nor_fails_over() -> None:
    rig = Rig(FakeProvider(CHEAP, default=ModelRequestError("HTTP 400")))

    with pytest.raises(ModelRequestError):
        await rig.complete()

    assert len(rig.primary.calls) == 1
    assert rig.backup.calls == []


async def test_a_database_failure_is_not_mistaken_for_a_provider_failure() -> None:
    class DownLedger(RecordingLedger):
        async def expire(self, run_id: RunId) -> int:
            raise DatabaseUnavailableError("down")

    rig = Rig(ledger=DownLedger(MemoryBudgetLedger(clock=lambda: 0.0)))

    with pytest.raises(DatabaseUnavailableError):
        await rig.complete()

    assert rig.primary.calls == []
    assert rig.backup.calls == []


# Refusals: the project lead's ruling


async def test_refusal_does_not_retry_reprompt_or_fail_over() -> None:
    rig = Rig(FakeProvider(CHEAP, default=refusal()), max_reprompts=5)

    with pytest.raises(ModelRefusedError, match="out of scope") as caught:
        await rig.complete()

    assert len(rig.primary.calls) == 1
    assert rig.backup.calls == []
    assert rig.time.sleeps == []
    assert caught.value.provider is Provider.ANTHROPIC
    assert caught.value.category == "cyber"


async def test_refused_call_is_settled_at_cost_and_reported_on_the_exception() -> None:
    rig = Rig(FakeProvider(CHEAP, default=refusal(tokens=200)))

    with pytest.raises(ModelRefusedError) as caught:
        await rig.complete()

    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(200 / 1_000_000)
    assert caught.value.usage == Usage(input_tokens=200, cost_usd=200 / 1_000_000)


async def test_refusal_reports_the_whole_calls_spend_including_earlier_attempts() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    backup = FakeProvider(BACKUP, default=refusal(tokens=200))
    rig = Rig(primary, backup, max_retries=0)

    with pytest.raises(ModelRefusedError) as caught:
        await rig.complete()

    snapshot = await rig.snapshot()
    assert caught.value.usage.input_tokens == 200
    assert caught.value.usage.cost_usd == pytest.approx(snapshot.spent_usd, abs=2e-6)
    assert caught.value.usage.cost_usd > worst_case_usd()
    assert caught.value.provider is Provider.OPENAI


async def test_refusal_is_not_a_provider_failure_so_it_cannot_shift_traffic() -> None:
    primary = FakeProvider(CHEAP, default=refusal())
    rig = Rig(primary, threshold=1)

    for _ in range(5):
        with pytest.raises(ModelRefusedError):
            await rig.complete()

    assert len(primary.calls) == 5
    assert rig.backup.calls == []


async def test_a_refused_probe_closes_the_circuit_because_the_provider_answered() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, max_retries=0, threshold=1)
    await rig.complete()
    rig.time.now += COOLDOWN_S
    primary.default = refusal()

    with pytest.raises(ModelRefusedError):
        await rig.complete()

    primary.default = ANTHROPIC_CALL
    assert (await rig.complete()).provider is Provider.ANTHROPIC


# Malformed output


async def test_exhausted_reprompts_do_not_fail_over_and_report_the_whole_spend() -> None:
    bad = AdapterReply(text="not json", usage=Usage(input_tokens=10, output_tokens=10))
    rig = Rig(FakeProvider(CHEAP, default=bad), max_reprompts=2)

    with pytest.raises(MalformedModelOutputError) as caught:
        await rig.complete()

    assert len(rig.primary.calls) == 3
    assert rig.backup.calls == []
    assert isinstance(caught.value, MalformedOutputExhaustedError)
    assert caught.value.usage.input_tokens == 30
    assert (await rig.snapshot()).spent_usd == pytest.approx(60 / 1_000_000)


# Cancellation and death


async def test_cancellation_during_a_call_stays_charged_and_propagates() -> None:
    primary = FakeProvider(CHEAP)
    primary.block = asyncio.Event()
    rig = Rig(primary)

    task = asyncio.create_task(rig.complete())
    await primary.entered.wait()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(worst_case_usd(), abs=1e-6)


async def test_cancellation_while_queued_for_a_rate_limit_refunds_and_takes_no_token() -> None:
    rig = Rig(burst=1)
    await rig.complete()  # empties the bucket; the fake clock has not moved
    spent = (await rig.snapshot()).spent_usd
    gate = asyncio.Event()

    async def blocked_sleep(_: float) -> None:
        await gate.wait()

    bucket = rig.client._shared.buckets[Provider.ANTHROPIC]
    bucket._sleep = blocked_sleep
    task = asyncio.create_task(rig.complete())
    for _ in range(20):
        await asyncio.sleep(0)
    assert (await rig.snapshot()).reserved_usd > 0.0
    calls = len(rig.primary.calls)
    available = bucket.available()

    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert len(rig.primary.calls) == calls
    assert bucket.available() == pytest.approx(available)
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == spent


async def test_many_cancelled_calls_leave_no_reservation_open_and_no_task_behind() -> None:
    primary = FakeProvider(CHEAP)
    primary.block = asyncio.Event()
    rig = Rig(primary)

    tasks = [asyncio.create_task(rig.complete()) for _ in range(100)]
    for _ in range(10):
        await asyncio.sleep(0)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    for _ in range(5):
        await asyncio.sleep(0)

    assert all(task.cancelled() for task in tasks)
    assert (await rig.snapshot()).reserved_usd == 0.0
    assert {t for t in asyncio.all_tasks() if t is not asyncio.current_task()} == set()


class GatedLedger(RecordingLedger):
    """Holds settles and reserves until released, so a cancellation can land during one."""

    def __init__(self, inner: BudgetLedger) -> None:
        super().__init__(inner)
        self.gate = asyncio.Event()
        self.waiting = asyncio.Event()

    async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
        self.waiting.set()
        await self.gate.wait()
        await self._inner.reserve(reservation, expires_in_s=expires_in_s)

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        self.waiting.set()
        await self.gate.wait()
        await self._inner.settle(reservation_id, usage=usage)


async def test_cancellation_during_reserve_releases_what_landed_and_never_calls() -> None:
    clock_ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    clock_ledger.add_run(RUN, budget_usd=BUDGET)
    gated = GatedLedger(clock_ledger)
    rig = Rig(ledger=gated)

    task = asyncio.create_task(rig.complete())
    await gated.waiting.wait()
    task.cancel()
    await asyncio.sleep(0)
    assert not task.done()  # the shield keeps the write going before the cancellation gets out
    gated.gate.set()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert rig.primary.calls == []
    snapshot = await clock_ledger.snapshot(RUN)
    assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, 0.0)


async def test_cancellation_during_settle_lets_the_settle_finish_first() -> None:
    clock_ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    clock_ledger.add_run(RUN, budget_usd=BUDGET)

    class SettleGated(GatedLedger):
        async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
            await self._inner.reserve(reservation, expires_in_s=expires_in_s)

    gated = SettleGated(clock_ledger)
    rig = Rig(ledger=gated)

    task = asyncio.create_task(rig.complete())
    await gated.waiting.wait()
    task.cancel()
    await asyncio.sleep(0)
    task.cancel()  # a second cancellation must not abandon the write either
    await asyncio.sleep(0)
    assert not task.done()
    gated.gate.set()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    snapshot = await clock_ledger.snapshot(RUN)
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(150 / 1_000_000)


async def test_a_settle_that_hangs_is_abandoned_at_its_timeout_and_stays_charged() -> None:
    clock_ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    clock_ledger.add_run(RUN, budget_usd=BUDGET)

    class HangingSettle(RecordingLedger):
        async def settle(self, reservation_id: str, *, usage: Usage) -> None:
            await asyncio.Event().wait()

    rig = Rig(ledger=HangingSettle(clock_ledger), ledger_timeout_s=0.001)

    with pytest.raises(DatabaseUnavailableError):
        await rig.complete()

    assert (await clock_ledger.snapshot(RUN)).reserved_usd > 0.0


class DyingLedger(RecordingLedger):
    """The worker has lost the database: nothing after the reservation reaches the ledger."""

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        raise DatabaseUnavailableError("worker lost the database")


async def test_kill_mid_call_keeps_the_reservation_charged_until_expiry_charges_it() -> None:
    now = [0.0]
    survivor = MemoryBudgetLedger(clock=lambda: now[0])
    survivor.add_run(RUN, budget_usd=BUDGET)
    rig = Rig(FakeProvider(CHEAP, ModelTimeoutError("lost")), ledger=DyingLedger(survivor))

    # The first attempt times out, its settle cannot land, and the retry's settle cannot either.
    with pytest.raises(DatabaseUnavailableError):
        await rig.complete()

    before = await survivor.snapshot(RUN)
    assert before.spent_usd == 0.0
    assert before.reserved_usd == pytest.approx(2 * worst_case_usd(), abs=2e-6)

    now[0] += TTL_S
    assert await survivor.expire(RUN) == 2
    after = await survivor.snapshot(RUN)
    assert after.reserved_usd == 0.0
    assert after.spent_usd == before.reserved_usd


async def test_provider_error_stays_what_is_raised_when_its_settle_also_fails() -> None:
    survivor = MemoryBudgetLedger(clock=lambda: 0.0)
    survivor.add_run(RUN, budget_usd=BUDGET)
    rig = Rig(FakeProvider(CHEAP, default=ModelRequestError("400")), ledger=DyingLedger(survivor))

    with pytest.raises(ModelRequestError):
        await rig.complete()

    assert (await survivor.snapshot(RUN)).reserved_usd > 0.0  # overstated, never lost


async def test_cancellation_stays_what_is_raised_when_its_settle_fails() -> None:
    survivor = MemoryBudgetLedger(clock=lambda: 0.0)
    survivor.add_run(RUN, budget_usd=BUDGET)
    primary = FakeProvider(CHEAP)
    primary.block = asyncio.Event()
    rig = Rig(primary, ledger=DyingLedger(survivor))

    task = asyncio.create_task(rig.complete())
    await primary.entered.wait()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)

    assert task.cancelled()
    assert (await survivor.snapshot(RUN)).reserved_usd > 0.0


async def test_concurrent_calls_share_one_budget_and_never_overshoot() -> None:
    rig = Rig(budget=worst_case_usd() * 5)
    observed: list[float] = []

    async def call() -> bool:
        try:
            await rig.complete()
        except BudgetExhaustedError:
            return False
        snapshot = await rig.snapshot()
        observed.append(snapshot.spent_usd + snapshot.reserved_usd)
        return True

    await asyncio.gather(*(call() for _ in range(200)))

    assert max(observed) <= worst_case_usd() * 5 + 1e-9


# Configuration


def raw_config() -> dict[str, Any]:
    return routing_config().model_dump(mode="json")


def test_shipped_routing_file_is_valid_and_covers_every_role() -> None:
    config = load_routing_config(ROUTING_YAML)

    assert set(config.roles) == set(ModelRole)


def test_shipped_routes_send_cheap_and_strong_roles_to_matching_models_on_both_providers() -> None:
    config = load_routing_config(ROUTING_YAML)
    rate = {role: config.models[r.model].output_usd_per_mtok for role, r in config.roles.items()}

    cheap = {rate[ModelRole.RECON], rate[ModelRole.SPECIALIST]}
    strong = {rate[ModelRole.CHAINER], rate[ModelRole.VALIDATOR], rate[ModelRole.JUDGE]}
    assert max(cheap) < min(strong)
    assert {route.provider for route in config.roles.values()} == {
        Provider.ANTHROPIC,
        Provider.OPENAI,
    }
    assert config.roles[ModelRole.RECON].model == "claude-haiku-5-5"
    assert config.roles[ModelRole.JUDGE].model == "claude-opus-5-5"


def test_shipped_failover_always_crosses_providers_at_a_similar_tier() -> None:
    config = load_routing_config(ROUTING_YAML)

    for role in ModelRole:
        primary, fallback = config.routes_for(role)
        assert primary.provider is not fallback.provider
        primary_rate = config.models[primary.model].output_usd_per_mtok
        fallback_rate = config.models[fallback.model].output_usd_per_mtok
        assert (primary_rate < 1.0) == (fallback_rate < 1.0)


def test_shipped_prices_and_tool_choices_match_the_docs_they_came_from() -> None:
    models = load_routing_config(ROUTING_YAML).models

    haiku = models["claude-haiku-5-5"]
    opus = models["claude-opus-5-5"]
    assert (haiku.input_usd_per_mtok, haiku.output_usd_per_mtok) == (0.10, 0.50)
    assert haiku.long_prompt is not None
    assert haiku.long_prompt.above_input_tokens == 100_000
    assert (opus.input_usd_per_mtok, opus.output_usd_per_mtok) == (4.0, 20.0)
    assert opus.tool_choice is AnthropicToolChoice.AUTO  # a forced choice is a 400 on this model
    assert haiku.tool_choice is AnthropicToolChoice.FORCED


@pytest.mark.parametrize(
    ("change", "complaint"),
    [
        pytest.param(lambda c: c["roles"].pop("judge"), "without a model", id="role-missing"),
        pytest.param(lambda c: c["models"].pop("o-model"), "no price", id="unpriced"),
        pytest.param(lambda c: c["rate_limits"].pop("openai"), "no rate limit", id="no-limit"),
        pytest.param(lambda c: c["failover"].pop(0), "no failover", id="no-failover"),
        pytest.param(
            lambda c: c["failover"].append(c["failover"][0]), "more than once", id="duplicate"
        ),
        pytest.param(
            lambda c: c["failover"][0].update(fallback=c["failover"][0]["primary"]),
            "same provider",
            id="same-provider",
        ),
        pytest.param(
            lambda c: c["models"]["a-model"].update(tool_choice=None),
            "no tool_choice",
            id="no-tool-choice",
        ),
        pytest.param(lambda c: c.update(unexpected=1), "Extra inputs", id="unknown-key"),
    ],
)
def test_inconsistent_routing_is_refused(
    change: Callable[[dict[str, Any]], Any], complaint: str, tmp_path: Path
) -> None:
    raw = raw_config()
    change(raw)
    path = tmp_path / "routing.json"
    path.write_text(json.dumps(raw))  # JSON is YAML

    with pytest.raises(RoutingConfigError, match=complaint):
        load_routing_config(path)


def test_missing_routing_file_is_a_typed_error(tmp_path: Path) -> None:
    with pytest.raises(RoutingConfigError):
        load_routing_config(tmp_path / "nope.yaml")


def test_router_without_any_adapter_for_a_role_is_refused() -> None:
    time = FakeTime()
    with pytest.raises(RoutingConfigError, match="no adapter"):
        RoutedModelClient(
            config=routing_config(),
            adapters={},
            ledger=MemoryBudgetLedger(clock=time.clock),
            retry=RetryPolicy(
                max_retries=0, backoff_base_s=1.0, backoff_max_s=1.0, max_reprompts=0
            ),
            clock=time.clock,
            sleep=time.sleep,
            rng=random.Random(1),  # noqa: S311
            new_id=lambda: "x",
        )


def test_retry_policy_comes_from_settings() -> None:
    settings = Settings(
        llm_max_retries=9,
        llm_backoff_base_s=0.25,
        llm_backoff_max_s=4.0,
        llm_malformed_output_retries=3,
    )

    assert RetryPolicy.from_settings(settings) == RetryPolicy(
        max_retries=9, backoff_base_s=0.25, backoff_max_s=4.0, max_reprompts=3
    )


# The whole stack with the shipped config, over mocked HTTP


def anthropic_body(*, stop_reason: str = "tool_use", **extra: Any) -> dict[str, Any]:
    return {
        "content": [{"type": "tool_use", "name": "structured_output", "input": {"name": "web01"}}],
        "stop_reason": stop_reason,
        "usage": {"input_tokens": 1000, "output_tokens": 100},
        **extra,
    }


def openai_body(content: str | None = VALID, *, refusal: str | None = None) -> dict[str, Any]:
    return {
        "choices": [{"message": {"content": content, "refusal": refusal}, "finish_reason": "stop"}],
        "usage": {"prompt_tokens": 1000, "completion_tokens": 100},
    }


async def stack(
    handler: Callable[[httpx.Request], httpx.Response], **settings: Any
) -> tuple[RoutedModelClient, MemoryBudgetLedger]:
    ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    ledger.add_run(RUN, budget_usd=BUDGET)
    client = build_routed_client(
        settings=Settings(
            ANTHROPIC_API_KEY=SecretStr("fake-anthropic"),
            OPENAI_API_KEY=SecretStr("fake-openai"),
            **settings,
        ),
        config=load_routing_config(ROUTING_YAML),
        ledger=ledger,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )
    return client, ledger


async def test_shipped_config_prices_real_responses_and_reports_them() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=anthropic_body())

    client, ledger = await stack(handler)

    response = await client.complete(request(), Host)

    assert response.model == "claude-haiku-5-5"
    assert response.usage.cost_usd == pytest.approx((1000 * 0.10 + 100 * 0.50) / 1_000_000)
    assert (await ledger.snapshot(RUN)).spent_usd == pytest.approx(0.00015)


async def test_shipped_config_shifts_a_real_429_storm_to_the_other_provider() -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        if req.url.host == "api.anthropic.com":
            # Longer than any backoff, so traffic moves at once and nothing really sleeps.
            headers = {"retry-after": "3600"}
            return httpx.Response(429, headers=headers, json={"error": {"message": "slow"}})
        return httpx.Response(200, json=openai_body())

    client, ledger = await stack(handler)

    response = await client.complete(request(), Host)

    assert response.provider is Provider.OPENAI
    assert response.model == "gpt-6-luna"
    assert hosts == ["api.anthropic.com", "api.openai.com"]
    assert (await ledger.snapshot(RUN)).reserved_usd == 0.0


async def test_shipped_config_sends_no_fallback_or_bypass_on_any_role() -> None:
    bodies: list[dict[str, Any]] = []
    headers: list[httpx.Headers] = []

    def handler(req: httpx.Request) -> httpx.Response:
        bodies.append(json.loads(req.content))
        headers.append(req.headers)
        if req.url.host == "api.anthropic.com":
            return httpx.Response(200, json=anthropic_body())
        return httpx.Response(200, json=openai_body())

    client, _ = await stack(handler)

    for role in ModelRole:
        await client.complete(request().model_copy(update={"role": role}), Host)

    assert len(bodies) == len(ModelRole)
    assert not any({"fallbacks", "fallback_credit_token"} & set(body) for body in bodies)
    assert not any("anthropic-beta" in header for header in headers)
    tool_choices = {b["model"]: b["tool_choice"]["type"] for b in bodies if "tools" in b}
    assert tool_choices["claude-opus-5-5"] == "auto"
    assert tool_choices["claude-haiku-5-5"] == "tool"


@pytest.mark.parametrize(
    "refused",
    [
        pytest.param(
            anthropic_body(
                stop_reason="refusal",
                stop_details={"type": "refusal", "category": "cyber", "explanation": "no"},
            ),
            id="anthropic",
        ),
    ],
)
async def test_real_refusal_never_reaches_the_other_provider(refused: dict[str, Any]) -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        return httpx.Response(200, json=refused)

    client, ledger = await stack(handler)

    with pytest.raises(ModelRefusedError) as caught:
        await client.complete(request(), Host)

    assert hosts == ["api.anthropic.com"]
    assert caught.value.usage.cost_usd == pytest.approx(0.00015)
    assert (await ledger.snapshot(RUN)).spent_usd == pytest.approx(0.00015)


async def test_real_openai_refusal_never_reaches_the_other_provider() -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        return httpx.Response(200, json=openai_body(None, refusal="I can't help with that."))

    client, _ = await stack(handler)
    specialist = request().model_copy(update={"role": ModelRole.SPECIALIST})

    with pytest.raises(ModelRefusedError):
        await client.complete(specialist, Host)

    assert hosts == ["api.openai.com"]


async def test_a_missing_key_leaves_only_the_other_provider_in_play() -> None:
    hosts: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        hosts.append(req.url.host)
        return httpx.Response(200, json=openai_body())

    ledger = MemoryBudgetLedger(clock=lambda: 0.0)
    ledger.add_run(RUN, budget_usd=BUDGET)
    client = build_routed_client(
        settings=Settings(ANTHROPIC_API_KEY=None, OPENAI_API_KEY=SecretStr("fake")),
        config=load_routing_config(ROUTING_YAML),
        ledger=ledger,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    await client.complete(request(), Host)

    assert hosts == ["api.openai.com"]


def test_a_reservation_shorter_than_a_request_timeout_is_refused() -> None:
    config = load_routing_config(ROUTING_YAML)
    ledger = MemoryBudgetLedger(clock=lambda: 0.0)

    with pytest.raises(RoutingConfigError, match="reservation_ttl_s"):
        build_routed_client(
            settings=Settings(llm_request_timeout_s=config.accounting.reservation_ttl_s),
            config=config,
            ledger=ledger,
            http_client=httpx.AsyncClient(),
        )
