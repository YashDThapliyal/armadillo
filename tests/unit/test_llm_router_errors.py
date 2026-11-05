"""Router: error kinds, refusals, and exhausted providers."""

import pytest
from test_llm_router_support import (
    ANTHROPIC_CALL,
    BACKUP,
    CHEAP,
    COOLDOWN_S,
    FakeProvider,
    RecordingLedger,
    Rig,
    content_flagged,
    refusal,
    server_error,
    worst_case_usd,
)

from phalanx.core.errors import (
    DatabaseUnavailableError,
    MalformedModelOutputError,
    ModelContentFlaggedError,
    ModelRequestError,
    ModelTimeoutError,
    ProvidersExhaustedError,
)
from phalanx.core.types import RunId
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import AdapterReply, MalformedOutputExhaustedError, ModelRefusedError
from phalanx.llm.interface import (
    Provider,
    Usage,
)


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


async def test_a_content_flag_is_respected_not_retried_or_failed_over() -> None:
    # A provider content-safety refusal is terminal: not retried with identical content on the same
    # provider, and not routed to the backup to evade it.
    rig = Rig(FakeProvider(CHEAP, default=content_flagged()), max_retries=5)

    with pytest.raises(ModelContentFlaggedError, match="cybersecurity"):
        await rig.complete()

    assert len(rig.primary.calls) == 1  # no identical-content retry
    assert rig.backup.calls == []  # not laundered through another provider
    assert rig.time.sleeps == []  # no backoff waits


async def test_a_content_flag_is_not_billed() -> None:
    rig = Rig(FakeProvider(CHEAP, default=content_flagged()))

    with pytest.raises(ModelContentFlaggedError):
        await rig.complete()

    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0  # the reservation was released
    assert snapshot.spent_usd == 0.0  # the provider turned the request away: nothing billed


async def test_a_content_flag_does_not_trip_the_circuit_breaker() -> None:
    # One failure would open the breaker (threshold=1) if a flag counted as provider ill health.
    # It must not: a content refusal says nothing about whether the provider is up.
    rig = Rig(FakeProvider(CHEAP, content_flagged(), default=ANTHROPIC_CALL), threshold=1)

    with pytest.raises(ModelContentFlaggedError):
        await rig.complete()

    result = await rig.complete()  # breaker still closed: the very next call reaches the provider
    assert result.output.name == "web01"
    assert len(rig.primary.calls) == 2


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
