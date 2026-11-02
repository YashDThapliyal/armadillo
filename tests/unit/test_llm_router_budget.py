"""Router: routing, budget accounting, and what each attempt reserves and settles."""

import asyncio
import random

import pytest
from test_llm_router_support import (
    BACKUP,
    CHEAP,
    RUN,
    VALID,
    FakeProvider,
    FakeTime,
    Host,
    Rig,
    rate_limited,
    recording_rig,
    request,
    routing_config,
    server_error,
    worst_case_usd,
)

from phalanx.core.errors import (
    BudgetExhaustedError,
    ModelRequestError,
    ModelServerError,
    ModelTimeoutError,
    ProvidersExhaustedError,
)
from phalanx.core.types import Reservation
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import AdapterReply
from phalanx.llm.interface import (
    ModelClient,
    Provider,
    Usage,
)
from phalanx.llm.router import (
    ModelSpec,
    RetryPolicy,
    RoutedModelClient,
)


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
        process_share=1,
    )

    with pytest.raises(BudgetExhaustedError):
        await client.complete(request("scan"), Host)


# Every attempt is reserved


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


async def test_billing_above_the_reservation_is_recorded_and_refuses_what_follows() -> None:
    """The budget guarantee is conditional. This is what happens when its condition breaks."""
    reservation_tokens = round(worst_case_usd() * 1_000_000)
    overbilled_tokens = 3 * reservation_tokens  # at $1 per million, tokens read as microdollars
    overbilled = AdapterReply(
        text=VALID, usage=Usage(input_tokens=overbilled_tokens, output_tokens=0)
    )
    primary = FakeProvider(CHEAP, overbilled, default=overbilled)
    primary.block = asyncio.Event()
    budget = 2 * worst_case_usd()
    rig = Rig(primary, budget=budget)

    first = asyncio.create_task(rig.complete())
    second = asyncio.create_task(rig.complete())
    for _ in range(40):
        await asyncio.sleep(0)
    assert len(primary.calls) == 2
    assert (await rig.snapshot()).reserved_usd == pytest.approx(budget)  # fully allocated

    primary.block.set()
    responses = await asyncio.gather(first, second)

    snapshot = await rig.snapshot()
    true_cost_usd = 2 * overbilled_tokens / 1_000_000
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(true_cost_usd)
    assert snapshot.spent_usd > snapshot.budget_usd
    assert sum(r.usage.cost_usd for r in responses) == pytest.approx(true_cost_usd)

    calls_before = len(primary.calls)
    with pytest.raises(BudgetExhaustedError):
        await rig.complete()
    assert len(primary.calls) == calls_before
    assert (await rig.snapshot()).spent_usd == pytest.approx(true_cost_usd)


# Retries and backoff
