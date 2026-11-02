"""The one contract every ``BudgetLedger`` meets, run here against the memory ledger.

``tests/integration/test_budget_postgres.py`` runs the same class against real Postgres.
"""

import asyncio
from decimal import Decimal
from typing import Protocol

import asyncpg
import pytest

from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    NotFoundError,
    SerializationConflictError,
)
from phalanx.core.types import BudgetSnapshot, Reservation, RunId
from phalanx.llm.budget import (
    BudgetHeldError,
    MemoryBudgetLedger,
    PostgresBudgetLedger,
    to_ledger_usd,
)
from phalanx.llm.interface import BudgetLedger, Usage

LATER_S = 3600.0
RUN = RunId("run-1")


class Harness(Protocol):
    ledger: BudgetLedger

    async def add_run(self, run_id: RunId, *, budget_usd: float) -> None: ...


def reservation(res_id: str, amount: float, *, run_id: RunId = RUN) -> Reservation:
    return Reservation(id=res_id, run_id=run_id, amount_usd=amount, role="recon", model="m")


def exact(value: float) -> Decimal:
    """Snapshot floats hold at most 14 digits, so their shortest repr is the stored value."""
    return Decimal(str(value))


def committed(snapshot: BudgetSnapshot) -> Decimal:
    return exact(snapshot.spent_usd) + exact(snapshot.reserved_usd)


class BudgetLedgerContract:
    """Subclass and override the ``harness`` fixture. Not collected until then."""

    @pytest.fixture
    async def harness(self) -> Harness:
        raise NotImplementedError

    async def test_reserving_holds_dollars_without_spending_them(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=10.0)

        await harness.ledger.reserve(reservation("a", 2.5), expires_in_s=LATER_S)

        assert await harness.ledger.snapshot(RUN) == BudgetSnapshot(
            budget_usd=10.0, reserved_usd=2.5, spent_usd=0.0
        )

    async def test_reservation_that_does_not_fit_is_refused_and_leaves_no_trace(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.75), expires_in_s=LATER_S)

        with pytest.raises(BudgetExhaustedError):
            await harness.ledger.reserve(reservation("b", 0.5), expires_in_s=LATER_S)

        snapshot = await harness.ledger.snapshot(RUN)
        assert snapshot.reserved_usd == 0.75
        with pytest.raises(NotFoundError):
            await harness.ledger.settle("b", usage=Usage())

    async def test_reservation_that_exactly_fits_is_accepted(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)

        await harness.ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)

        assert (await harness.ledger.snapshot(RUN)).remaining_usd == 0.0

    async def test_refused_reservation_can_be_tried_again_once_room_appears(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)
        with pytest.raises(BudgetExhaustedError):
            await harness.ledger.reserve(reservation("b", 1.0), expires_in_s=LATER_S)

        await harness.ledger.settle("a", usage=Usage())
        await harness.ledger.reserve(reservation("b", 1.0), expires_in_s=LATER_S)

        assert (await harness.ledger.snapshot(RUN)).reserved_usd == 1.0

    async def test_reserve_is_idempotent_on_id(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.75), expires_in_s=LATER_S)

        await harness.ledger.reserve(reservation("a", 0.75), expires_in_s=LATER_S)

        assert (await harness.ledger.snapshot(RUN)).reserved_usd == 0.75

    async def test_repeating_a_settled_reservation_does_not_charge_it_again(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.75), expires_in_s=LATER_S)
        await harness.ledger.settle("a", usage=Usage(cost_usd=0.5))

        await harness.ledger.reserve(reservation("a", 0.75), expires_in_s=LATER_S)

        snapshot = await harness.ledger.snapshot(RUN)
        assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, 0.5)

    async def test_an_id_used_by_another_run_is_refused_rather_than_going_uncharged(
        self, harness: Harness
    ) -> None:
        other = RunId("run-2")
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.add_run(other, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.5), expires_in_s=LATER_S)

        with pytest.raises(ValueError, match="already belongs"):
            await harness.ledger.reserve(reservation("a", 0.5, run_id=other), expires_in_s=LATER_S)

    async def test_settle_replaces_the_reservation_with_the_real_cost(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("a", 2.0), expires_in_s=LATER_S)

        await harness.ledger.settle("a", usage=Usage(input_tokens=5, cost_usd=0.5))

        assert await harness.ledger.snapshot(RUN) == BudgetSnapshot(
            budget_usd=10.0, reserved_usd=0.0, spent_usd=0.5
        )

    async def test_settle_is_idempotent_and_the_first_answer_stands(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("a", 2.0), expires_in_s=LATER_S)
        await harness.ledger.settle("a", usage=Usage(cost_usd=0.5))

        await harness.ledger.settle("a", usage=Usage(cost_usd=0.5))
        await harness.ledger.settle("a", usage=Usage(cost_usd=1.5))

        assert (await harness.ledger.snapshot(RUN)).spent_usd == 0.5

    async def test_settle_records_the_truth_even_past_the_reservation_and_the_budget(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.5), expires_in_s=LATER_S)

        await harness.ledger.settle("a", usage=Usage(cost_usd=3.0))

        snapshot = await harness.ledger.snapshot(RUN)
        assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, 3.0)
        with pytest.raises(BudgetExhaustedError):
            await harness.ledger.reserve(reservation("b", 0.01), expires_in_s=LATER_S)

    async def test_settling_at_zero_gives_the_money_back(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)

        await harness.ledger.settle("a", usage=Usage())

        assert (await harness.ledger.snapshot(RUN)).remaining_usd == 1.0

    async def test_settling_an_unknown_reservation_is_not_found(self, harness: Harness) -> None:
        with pytest.raises(NotFoundError):
            await harness.ledger.settle("nope", usage=Usage())

    async def test_reservation_for_an_unknown_run_is_not_found(self, harness: Harness) -> None:
        with pytest.raises(NotFoundError):
            await harness.ledger.reserve(reservation("a", 0.5), expires_in_s=LATER_S)

    async def test_snapshot_of_an_unknown_run_is_not_found(self, harness: Harness) -> None:
        with pytest.raises(NotFoundError):
            await harness.ledger.snapshot(RUN)

    async def test_expire_charges_only_what_is_past_due(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("due", 1.0), expires_in_s=0.0)
        await harness.ledger.reserve(reservation("live", 2.0), expires_in_s=LATER_S)

        assert await harness.ledger.expire(RUN) == 1

        assert await harness.ledger.snapshot(RUN) == BudgetSnapshot(
            budget_usd=10.0, reserved_usd=2.0, spent_usd=1.0
        )

    async def test_expire_counts_each_reservation_once(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("due", 1.0), expires_in_s=0.0)
        await harness.ledger.expire(RUN)

        assert await harness.ledger.expire(RUN) == 0
        assert (await harness.ledger.snapshot(RUN)).spent_usd == 1.0

    async def test_expire_only_touches_its_own_run(self, harness: Harness) -> None:
        other = RunId("run-2")
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.add_run(other, budget_usd=10.0)
        await harness.ledger.reserve(reservation("mine", 1.0), expires_in_s=0.0)
        await harness.ledger.reserve(reservation("theirs", 1.0, run_id=other), expires_in_s=0.0)

        assert await harness.ledger.expire(RUN) == 1
        assert (await harness.ledger.snapshot(other)).reserved_usd == 1.0

    async def test_expire_does_not_touch_a_settled_reservation(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("a", 1.0), expires_in_s=0.0)
        await harness.ledger.settle("a", usage=Usage(cost_usd=0.25))

        assert await harness.ledger.expire(RUN) == 0
        assert (await harness.ledger.snapshot(RUN)).spent_usd == 0.25

    async def test_a_worker_that_died_mid_call_stays_charged_in_full(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("dead-worker", 0.75), expires_in_s=0.0)

        # Before and after expiry, the money counts against the budget. It is never released.
        with pytest.raises(BudgetExhaustedError):
            await harness.ledger.reserve(reservation("b", 0.5), expires_in_s=LATER_S)
        await harness.ledger.expire(RUN)
        with pytest.raises(BudgetExhaustedError):
            await harness.ledger.reserve(reservation("c", 0.5), expires_in_s=LATER_S)

        snapshot = await harness.ledger.snapshot(RUN)
        assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, 0.75)

    async def test_a_refusal_with_money_only_held_says_so(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.6), expires_in_s=LATER_S)
        with pytest.raises(BudgetHeldError):
            await harness.ledger.reserve(reservation("b", 0.6), expires_in_s=LATER_S)
        assert (await harness.ledger.snapshot(RUN)).reserved_usd == 0.6, "a refusal holds nothing"

    async def test_a_request_too_big_for_the_budget_is_a_final_refusal(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.1), expires_in_s=LATER_S)
        with pytest.raises(BudgetExhaustedError) as refused:
            await harness.ledger.reserve(reservation("b", 1.01), expires_in_s=LATER_S)
        assert not isinstance(refused.value, BudgetHeldError)

    async def test_spending_alone_makes_a_refusal_final(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("a", 0.6), expires_in_s=LATER_S)
        await harness.ledger.settle("a", usage=Usage(cost_usd=0.6))
        with pytest.raises(BudgetExhaustedError) as refused:
            await harness.ledger.reserve(reservation("b", 0.5), expires_in_s=LATER_S)
        assert not isinstance(refused.value, BudgetHeldError)

    async def test_a_request_that_exactly_fits_the_unspent_money_is_only_held(
        self, harness: Harness
    ) -> None:
        """The boundary is exact in microdollars: 0.1 + 0.2 must not read as over 0.3."""
        await harness.add_run(RUN, budget_usd=0.3)
        await harness.ledger.reserve(reservation("a", 0.1), expires_in_s=LATER_S)
        await harness.ledger.settle("a", usage=Usage(cost_usd=0.1))
        await harness.ledger.reserve(reservation("b", 0.1), expires_in_s=LATER_S)
        with pytest.raises(BudgetHeldError):
            await harness.ledger.reserve(reservation("c", 0.2), expires_in_s=LATER_S)

    async def test_a_held_refusal_turns_final_once_the_holder_expires_charged(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        await harness.ledger.reserve(reservation("dead", 0.6), expires_in_s=0.0)
        with pytest.raises(BudgetHeldError):
            await harness.ledger.reserve(reservation("b", 0.6), expires_in_s=LATER_S)
        await harness.ledger.expire(RUN)
        with pytest.raises(BudgetExhaustedError) as refused:
            await harness.ledger.reserve(reservation("c", 0.6), expires_in_s=LATER_S)
        assert not isinstance(refused.value, BudgetHeldError)

    async def test_late_settle_after_expiry_corrects_the_charge_exactly_once(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("a", 2.0), expires_in_s=0.0)
        await harness.ledger.expire(RUN)

        await harness.ledger.settle("a", usage=Usage(cost_usd=0.5))
        await harness.ledger.settle("a", usage=Usage(cost_usd=0.5))
        assert await harness.ledger.expire(RUN) == 0

        assert await harness.ledger.snapshot(RUN) == BudgetSnapshot(
            budget_usd=10.0, reserved_usd=0.0, spent_usd=0.5
        )

    async def test_late_settle_can_also_correct_upward(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=10.0)
        await harness.ledger.reserve(reservation("a", 2.0), expires_in_s=0.0)
        await harness.ledger.expire(RUN)

        await harness.ledger.settle("a", usage=Usage(cost_usd=3.0))

        assert (await harness.ledger.snapshot(RUN)).spent_usd == 3.0

    async def test_costs_below_a_microdollar_round_up_and_never_vanish(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=1.0)
        for index in range(10):
            res_id = f"tiny-{index}"
            await harness.ledger.reserve(reservation(res_id, 0.0000001), expires_in_s=LATER_S)
            assert (await harness.ledger.snapshot(RUN)).reserved_usd == pytest.approx(0.000001)
            await harness.ledger.settle(res_id, usage=Usage(cost_usd=0.0000001))

        assert exact((await harness.ledger.snapshot(RUN)).spent_usd) == Decimal("0.00001")

    async def test_many_small_settlements_do_not_accumulate_float_error(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=100.0)
        for index in range(100):
            res_id = f"dime-{index}"
            await harness.ledger.reserve(reservation(res_id, 0.1), expires_in_s=LATER_S)
            await harness.ledger.settle(res_id, usage=Usage(cost_usd=0.1))

        snapshot = await harness.ledger.snapshot(RUN)
        assert exact(snapshot.spent_usd) == Decimal(10)
        assert snapshot.reserved_usd == 0.0

    async def test_absurdly_large_reservation_is_budget_exhausted(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)

        with pytest.raises(BudgetExhaustedError):
            await harness.ledger.reserve(reservation("a", 1e300), expires_in_s=LATER_S)

    async def test_negative_expiry_is_refused(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=1.0)

        with pytest.raises(ValueError, match="expires_in_s"):
            await harness.ledger.reserve(reservation("a", 0.5), expires_in_s=-1.0)

    async def test_two_hundred_concurrent_reservations_never_overshoot(
        self, harness: Harness
    ) -> None:
        budget = Decimal("5.0")
        await harness.add_run(RUN, budget_usd=float(budget))
        observed: list[Decimal] = []
        running = asyncio.Event()
        running.set()

        async def observe() -> None:
            while running.is_set():
                observed.append(committed(await harness.ledger.snapshot(RUN)))
                await asyncio.sleep(0)

        async def spend(index: int) -> bool:
            res_id = f"call-{index}"
            try:
                await harness.ledger.reserve(reservation(res_id, 0.1), expires_in_s=LATER_S)
            except BudgetExhaustedError:
                return False
            observed.append(committed(await harness.ledger.snapshot(RUN)))
            await harness.ledger.settle(res_id, usage=Usage(cost_usd=0.1))
            return True

        observer = asyncio.create_task(observe())
        outcomes = await asyncio.gather(*(spend(index) for index in range(200)))
        running.clear()
        await observer

        final = await harness.ledger.snapshot(RUN)
        assert max(observed) <= budget
        assert committed(final) <= budget
        assert sum(outcomes) == 50  # 50 at $0.10 is the whole budget, and all of it gets used
        assert exact(final.spent_usd) == budget
        assert final.reserved_usd == 0.0

    async def test_concurrent_reserves_with_nothing_settled_stop_exactly_at_the_budget(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=5.0)

        async def hold(index: int) -> bool:
            try:
                await harness.ledger.reserve(
                    reservation(f"hold-{index}", 0.1), expires_in_s=LATER_S
                )
            except BudgetExhaustedError:
                return False
            return True

        outcomes = await asyncio.gather(*(hold(index) for index in range(200)))

        assert sum(outcomes) == 50
        assert exact((await harness.ledger.snapshot(RUN)).reserved_usd) == Decimal("5.0")

    async def test_same_reservation_racing_itself_charges_once(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=5.0)

        await asyncio.gather(
            *(
                harness.ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)
                for _ in range(20)
            )
        )

        assert (await harness.ledger.snapshot(RUN)).reserved_usd == 1.0

    async def test_settle_racing_itself_charges_once(self, harness: Harness) -> None:
        await harness.add_run(RUN, budget_usd=5.0)
        await harness.ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)

        await asyncio.gather(
            *(harness.ledger.settle("a", usage=Usage(cost_usd=0.25)) for _ in range(20))
        )

        assert (await harness.ledger.snapshot(RUN)).spent_usd == 0.25

    async def test_expire_racing_settle_charges_each_reservation_exactly_once(
        self, harness: Harness
    ) -> None:
        await harness.add_run(RUN, budget_usd=100.0)
        ids = [f"race-{index}" for index in range(50)]
        for res_id in ids:
            await harness.ledger.reserve(reservation(res_id, 1.0), expires_in_s=0.0)

        await asyncio.gather(
            *(harness.ledger.expire(RUN) for _ in range(5)),
            *(harness.ledger.settle(res_id, usage=Usage(cost_usd=0.25)) for res_id in ids),
        )
        await harness.ledger.expire(RUN)

        # Every row settled in the end, whichever order the race went: only the truth remains.
        snapshot = await harness.ledger.snapshot(RUN)
        assert snapshot.reserved_usd == 0.0
        assert exact(snapshot.spent_usd) == Decimal("12.5")


class _MemoryHarness:
    def __init__(self) -> None:
        self.memory = MemoryBudgetLedger(clock=lambda: 0.0)
        self.ledger: BudgetLedger = self.memory

    async def add_run(self, run_id: RunId, *, budget_usd: float) -> None:
        self.memory.add_run(run_id, budget_usd=budget_usd)


class TestMemoryLedgerContract(BudgetLedgerContract):
    @pytest.fixture
    async def harness(self) -> Harness:
        return _MemoryHarness()


async def test_memory_ledger_expires_by_its_injected_clock() -> None:
    now = [0.0]
    ledger = MemoryBudgetLedger(clock=lambda: now[0])
    ledger.add_run(RUN, budget_usd=1.0)
    await ledger.reserve(reservation("a", 0.5), expires_in_s=30.0)

    now[0] = 29.9
    assert await ledger.expire(RUN) == 0
    now[0] = 30.0
    assert await ledger.expire(RUN) == 1


@pytest.mark.parametrize(
    ("amount", "stored"),
    [
        (0.1, "0.100000"),
        (0.0000001, "0.000001"),
        (0.000001, "0.000001"),
        (0.0000011, "0.000002"),
        (0.0, "0.000000"),
        (Decimal("1.0000001"), "1.000001"),
    ],
)
def test_ledger_amounts_round_up_to_microdollars(amount: float | Decimal, stored: str) -> None:
    assert str(to_ledger_usd(amount)) == stored


class _RaisingAcquire:
    def __init__(self, error: BaseException) -> None:
        self._error = error

    async def __aenter__(self) -> None:
        raise self._error

    async def __aexit__(self, *_: object) -> None:
        return None


class _RaisingPool:
    def __init__(self, error: BaseException) -> None:
        self._error = error

    def acquire(self) -> _RaisingAcquire:
        return _RaisingAcquire(self._error)


@pytest.mark.parametrize(
    ("raised", "typed"),
    [
        pytest.param(asyncpg.SerializationError("x"), SerializationConflictError, id="serialize"),
        pytest.param(asyncpg.DeadlockDetectedError("x"), SerializationConflictError, id="deadlock"),
        pytest.param(asyncpg.ConnectionDoesNotExistError("x"), DatabaseUnavailableError, id="gone"),
        pytest.param(asyncpg.TooManyConnectionsError("x"), DatabaseUnavailableError, id="full"),
        pytest.param(asyncpg.AdminShutdownError("x"), DatabaseUnavailableError, id="shutdown"),
        pytest.param(asyncpg.InterfaceError("x"), DatabaseUnavailableError, id="closed-pool"),
        pytest.param(ConnectionResetError("x"), DatabaseUnavailableError, id="socket"),
        pytest.param(TimeoutError(), DatabaseUnavailableError, id="timeout"),
    ],
)
async def test_database_failures_become_typed_transient_errors(
    raised: BaseException, typed: type[Exception]
) -> None:
    ledger = PostgresBudgetLedger(_RaisingPool(raised), command_timeout_s=1.0)  # type: ignore[arg-type]

    with pytest.raises(typed):
        await ledger.snapshot(RUN)


async def test_a_real_bug_in_the_sql_is_not_disguised_as_a_transient_error() -> None:
    ledger = PostgresBudgetLedger(
        _RaisingPool(asyncpg.UndefinedTableError("x")),  # type: ignore[arg-type]
        command_timeout_s=1.0,
    )

    with pytest.raises(asyncpg.UndefinedTableError):
        await ledger.snapshot(RUN)


def test_postgres_ledger_requires_a_timeout() -> None:
    with pytest.raises(ValueError, match="command_timeout_s"):
        PostgresBudgetLedger(_RaisingPool(TimeoutError()), command_timeout_s=0.0)  # type: ignore[arg-type]
