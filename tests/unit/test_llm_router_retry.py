"""Router: retries, backoff, and the circuit breaker."""

import asyncio
import random
from typing import Any

import pytest
from test_llm_router_support import (
    ANTHROPIC_CALL,
    BACKUP,
    CHEAP,
    COOLDOWN_S,
    THRESHOLD,
    FakeProvider,
    FakeTime,
    Host,
    Rig,
    rate_limited,
    request,
    server_error,
    worst_case_usd,
)

from phalanx.core.errors import (
    BudgetExhaustedError,
)
from phalanx.llm.breaker import CircuitBreaker, CircuitBreakerConfig
from phalanx.llm.interface import (
    Provider,
)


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


async def test_a_short_retry_after_pauses_the_provider_for_a_concurrent_caller() -> None:
    primary = FakeProvider(CHEAP, rate_limited(retry_after_s=7.5))  # under the 8 s backoff cap
    rig = Rig(primary)
    second: list[asyncio.Task[Any]] = []

    async def second_caller_arrives_during_the_pause() -> None:
        if not second:
            second.append(asyncio.ensure_future(rig.complete("other")))
            for _ in range(50):
                await asyncio.sleep(0)

    rig.sleep_hook = second_caller_arrives_during_the_pause

    first = await rig.complete()
    other = await second[0]

    assert other.provider is Provider.OPENAI  # failed over without touching the paused provider
    assert [len(calls) for calls in primary.calls] == [1, 1]  # the first caller and its one retry
    assert first.provider is Provider.ANTHROPIC
    assert rig.time.sleeps == [7.5]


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
    breaker = CircuitBreaker(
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
    breaker = CircuitBreaker(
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
