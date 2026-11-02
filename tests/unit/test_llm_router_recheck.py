"""Router: a call waiting for a rate limit token must not send to a provider blocked meanwhile."""

import asyncio

import pytest
from test_llm_router_support import (
    CHEAP,
    COOLDOWN_S,
    FakeProvider,
    FakeTime,
    RecordingLedger,
    Rig,
    rate_limited,
    server_error,
)

from phalanx.llm.interface import BudgetLedger, Provider, Usage
from phalanx.llm.ratelimit import TokenBucket
from phalanx.llm.router import CircuitBreakerConfig, _CircuitBreaker

STORM = 20
# Real seconds a test may take before a call stuck in the queue counts as a failure.
STUCK_S = 1.0
LONG_RETRY_AFTER_S = 3600.0
CALL_COST_USD = 150 / 1_000_000  # ANTHROPIC_CALL's usage at $1 per million tokens


def count_tokens_taken(bucket: TokenBucket) -> list[int]:
    """Record every token ``bucket`` hands out. The list holds one number: read it afterwards."""
    taken = [0]
    acquire = bucket.acquire

    async def counted() -> None:
        await acquire()
        taken[0] += 1

    bucket.acquire = counted
    return taken


async def never_wakes(_: float) -> None:
    await asyncio.Event().wait()


def primary_bucket(rig: Rig) -> TokenBucket:
    return rig.client._shared.buckets[Provider.ANTHROPIC]


def primary_breaker(rig: Rig) -> _CircuitBreaker:
    return rig.client._shared.breakers[Provider.ANTHROPIC]


async def run_loop_for(iterations: int = 20) -> None:
    for _ in range(iterations):
        await asyncio.sleep(0)


async def open_circuit_and_wait_out_the_cooldown(rig: Rig) -> None:
    healthy = rig.primary.default
    rig.primary.default = server_error()
    await rig.complete()
    rig.primary.default = healthy
    rig.time.now += COOLDOWN_S
    assert primary_breaker(rig).accepting() is False


# The reproduction from the review


async def test_a_long_retry_after_stops_the_whole_queue_reaching_that_provider() -> None:
    primary = FakeProvider(CHEAP, rate_limited(retry_after_s=LONG_RETRY_AFTER_S))
    rig = Rig(primary, rate=10.0, burst=1)

    responses = await asyncio.gather(*(rig.complete() for _ in range(STORM)))

    assert len(primary.calls) == 1
    assert len(rig.backup.calls) == STORM
    assert all(response.provider is Provider.OPENAI for response in responses)
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    # The 429 was not billed, so the only spending is what the backup really served.
    assert snapshot.spent_usd == pytest.approx(STORM * CALL_COST_USD)


async def test_an_opened_circuit_stops_the_whole_queue_reaching_that_provider() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, rate=10.0, burst=1, threshold=1, max_retries=0)

    await asyncio.gather(*(rig.complete() for _ in range(STORM)))

    assert len(primary.calls) == 1
    assert len(rig.backup.calls) == STORM
    assert (await rig.snapshot()).reserved_usd == 0.0


async def test_queued_calls_fail_over_at_once_and_take_no_token_from_the_blocked_provider() -> None:
    primary = FakeProvider(CHEAP, rate_limited(retry_after_s=LONG_RETRY_AFTER_S))
    rig = Rig(primary, rate=10.0, burst=1)
    bucket = primary_bucket(rig)
    bucket._sleep = never_wakes  # no next token ever comes, so only the block can free the queue
    taken = count_tokens_taken(bucket)

    async with asyncio.timeout(STUCK_S):
        await asyncio.gather(*(rig.complete() for _ in range(STORM)))

    assert taken[0] == 1
    assert len(primary.calls) == 1
    assert len(rig.backup.calls) == STORM
    assert not bucket._waiters
    assert (await rig.snapshot()).reserved_usd == 0.0


async def test_a_block_arriving_with_the_token_still_stops_the_send() -> None:
    rig = Rig(rate=10.0, burst=1)
    await rig.complete()  # the bucket is empty now, and the clock has not moved
    calls_before = len(rig.primary.calls)
    spent_before = (await rig.snapshot()).spent_usd

    async def token_and_block_together(seconds: float) -> None:
        rig.time.now += seconds
        primary_breaker(rig).hold_for(LONG_RETRY_AFTER_S)

    primary_bucket(rig)._sleep = token_and_block_together

    response = await rig.complete()

    assert response.provider is Provider.OPENAI
    assert len(rig.primary.calls) == calls_before
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(spent_before + CALL_COST_USD)


class SettleGate(RecordingLedger):
    def __init__(self, inner: BudgetLedger) -> None:
        super().__init__(inner)
        self.gate = asyncio.Event()
        self.waiting = asyncio.Event()

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        self.waiting.set()
        await self.gate.wait()
        await self._inner.settle(reservation_id, usage=usage)


@pytest.mark.parametrize(
    ("failure", "threshold"),
    [
        pytest.param(rate_limited(retry_after_s=LONG_RETRY_AFTER_S), 100, id="retry-after"),
        pytest.param(server_error(), 1, id="circuit-opens"),
    ],
)
async def test_a_slow_settle_does_not_delay_the_block(failure: Exception, threshold: int) -> None:
    gated: list[SettleGate] = []

    def wrap(inner: BudgetLedger) -> BudgetLedger:
        gated.append(SettleGate(inner))
        return gated[0]

    rig = Rig(FakeProvider(CHEAP, failure), threshold=threshold, max_retries=0, wrap_ledger=wrap)

    task = asyncio.create_task(rig.complete())
    await gated[0].waiting.wait()

    assert primary_breaker(rig).accepting() is False  # while the settle is still in progress
    gated[0].gate.set()
    await task


def test_only_the_current_probe_may_send_after_a_circuit_opens() -> None:
    time = FakeTime()
    breaker = _CircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, cooldown_s=COOLDOWN_S), time.clock
    )
    stale = breaker.enter()
    failing = breaker.enter()
    assert stale is not None
    assert failing is not None
    breaker.failed(failing)
    time.now += COOLDOWN_S

    assert breaker.may_send(stale) is False  # the cooldown is over, but only a probe may test it

    probe = breaker.enter()
    assert probe is not None
    assert breaker.may_send(probe) is True
    assert breaker.may_send(stale) is False
    assert breaker.enter() is None

    breaker.hold_for(LONG_RETRY_AFTER_S)
    assert breaker.may_send(probe) is False


def test_a_probes_late_abandon_cannot_reopen_a_circuit_it_already_closed() -> None:
    time = FakeTime()
    breaker = _CircuitBreaker(
        CircuitBreakerConfig(failure_threshold=1, cooldown_s=COOLDOWN_S), time.clock
    )
    failing = breaker.enter()
    assert failing is not None
    breaker.failed(failing)
    time.now += COOLDOWN_S
    probe = breaker.enter()
    assert probe is not None

    breaker.succeeded(probe)
    breaker.abandoned(probe)  # say the settle after the reply was then cancelled

    assert breaker.accepting() is True


# Half-open probes


async def test_only_one_probe_is_sent_under_concurrency() -> None:
    rig = Rig(rate=10.0, burst=1, threshold=1, max_retries=0)
    await open_circuit_and_wait_out_the_cooldown(rig)
    before = len(rig.primary.calls)
    rig.primary.block = asyncio.Event()
    rig.primary.entered.clear()

    probe, *others = [asyncio.create_task(rig.complete()) for _ in range(STORM)]
    await rig.primary.entered.wait()
    finished = await asyncio.gather(*others)

    assert len(rig.primary.calls) == before + 1
    assert all(response.provider is Provider.OPENAI for response in finished)
    rig.primary.block.set()
    assert (await probe).provider is Provider.ANTHROPIC
    assert len(rig.primary.calls) == before + 1
    assert (await rig.snapshot()).reserved_usd == 0.0


async def test_a_queue_from_before_the_circuit_opened_cannot_join_the_probe() -> None:
    primary = FakeProvider(CHEAP, default=server_error())
    rig = Rig(primary, rate=10.0, burst=1, threshold=1, max_retries=0)

    async def wake_past_the_cooldown(seconds: float) -> None:
        await primary.entered.wait()
        rig.time.now += seconds + COOLDOWN_S

    primary_bucket(rig)._sleep = wake_past_the_cooldown

    await asyncio.gather(*(rig.complete() for _ in range(STORM)))

    assert len(primary.calls) == 1
    assert (await rig.snapshot()).reserved_usd == 0.0


async def test_a_probe_queued_for_a_token_gives_way_to_a_block_and_a_later_call_probes() -> None:
    rig = Rig(rate=10.0, burst=1, threshold=1, max_retries=0)
    await open_circuit_and_wait_out_the_cooldown(rig)
    bucket = primary_bucket(rig)
    await bucket.acquire()  # drain what the cooldown earned, so the probe has to queue
    before = len(rig.primary.calls)
    spent_before = (await rig.snapshot()).spent_usd
    bucket._sleep = never_wakes
    taken = count_tokens_taken(bucket)

    probe = asyncio.create_task(rig.complete())
    await run_loop_for()
    assert bucket._waiters  # the probe is queued, holding the only permit
    primary_breaker(rig).hold_for(LONG_RETRY_AFTER_S)

    async with asyncio.timeout(STUCK_S):
        response = await probe

    assert response.provider is Provider.OPENAI
    assert len(rig.primary.calls) == before
    assert taken[0] == 0
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(spent_before + CALL_COST_USD)
    # Ownership went back: once the hold is over, a new caller may probe.
    rig.time.now += LONG_RETRY_AFTER_S
    next_probe = primary_breaker(rig).enter()
    assert next_probe is not None
    assert next_probe.is_probe


# Cancellation


async def test_cancelled_queued_calls_leak_nothing() -> None:
    rig = Rig(rate=10.0, burst=1)
    await rig.complete()
    spent = (await rig.snapshot()).spent_usd
    bucket = primary_bucket(rig)
    bucket._sleep = never_wakes
    available = bucket.available()
    taken = count_tokens_taken(bucket)

    tasks = [asyncio.create_task(rig.complete()) for _ in range(STORM)]
    await run_loop_for()
    assert (await rig.snapshot()).reserved_usd > 0.0
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await run_loop_for()

    assert all(task.cancelled() for task in tasks)
    assert taken[0] == 0
    assert bucket.available() == pytest.approx(available)
    assert not bucket._waiters
    snapshot = await rig.snapshot()
    assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, spent)
    assert {t for t in asyncio.all_tasks() if t is not asyncio.current_task()} == set()


async def test_a_cancelled_queued_probe_hands_the_probe_on() -> None:
    rig = Rig(rate=10.0, burst=1, threshold=1, max_retries=0)
    await open_circuit_and_wait_out_the_cooldown(rig)
    bucket = primary_bucket(rig)
    await bucket.acquire()
    spent = (await rig.snapshot()).spent_usd
    before = len(rig.primary.calls)
    bucket._sleep = never_wakes

    probe = asyncio.create_task(rig.complete())
    await run_loop_for()
    assert primary_breaker(rig).enter() is None  # the queued call owns the probe
    probe.cancel()
    await asyncio.gather(probe, return_exceptions=True)

    assert probe.cancelled()
    assert len(rig.primary.calls) == before
    snapshot = await rig.snapshot()
    assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, spent)
    next_probe = primary_breaker(rig).enter()
    assert next_probe is not None
    assert next_probe.is_probe


@pytest.mark.parametrize("iterations", range(12))
async def test_cancelling_the_queue_at_any_step_around_the_block_leaks_nothing(
    iterations: int,
) -> None:
    primary = FakeProvider(CHEAP, rate_limited(retry_after_s=LONG_RETRY_AFTER_S))
    rig = Rig(primary, rate=10.0, burst=1)
    bucket = primary_bucket(rig)
    bucket._sleep = never_wakes

    first = asyncio.create_task(rig.complete())
    queued = [asyncio.create_task(rig.complete()) for _ in range(STORM - 1)]
    await run_loop_for(iterations)
    for task in queued:
        task.cancel()
    await asyncio.gather(*queued, return_exceptions=True)
    response = await first

    assert response.provider is Provider.OPENAI
    assert len(primary.calls) == 1
    assert not bucket._waiters
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    # Queued calls that outran the cancellation failed over and really were served.
    assert snapshot.spent_usd == pytest.approx(len(rig.backup.calls) * CALL_COST_USD)
