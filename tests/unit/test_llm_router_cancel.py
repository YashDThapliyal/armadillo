"""Router: cancellation, settle failures, and concurrency."""

import asyncio

import pytest
from test_llm_router_support import (
    BUDGET,
    CHEAP,
    RUN,
    TTL_S,
    FakeProvider,
    RecordingLedger,
    Rig,
    worst_case_usd,
)

from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    ModelRequestError,
    ModelTimeoutError,
)
from phalanx.core.types import Reservation
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.interface import (
    BudgetLedger,
    Provider,
    Usage,
)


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
