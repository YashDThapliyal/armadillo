"""The total deadline on one HTTP attempt: slow fragments cannot hold a call forever."""

import asyncio
import random
from collections.abc import AsyncIterator

import httpx
import pytest
from pydantic import SecretStr
from test_llm_router_support import (
    BUDGET,
    CHEAP,
    ROUTING_YAML,
    RUN,
    Host,
    RecordingLedger,
    request,
    routing_config,
)

from phalanx.config import Settings
from phalanx.core.errors import ModelTimeoutError, ProvidersExhaustedError
from phalanx.llm.anthropic import AnthropicAdapter, AnthropicToolChoice
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import ProviderAdapter, post_json
from phalanx.llm.interface import Message, Provider
from phalanx.llm.openai import OpenAIAdapter
from phalanx.llm.router import (
    RetryPolicy,
    RoutedModelClient,
    build_routed_client,
    load_routing_config,
)

SHORT_DEADLINE_S = 0.05
LONG_DEADLINE_S = 30.0
FRAGMENT_EVERY_S = 0.001
TEST_GUARD_S = 5.0
# Longer than the whole test, so only the deadline under test can end the call.
INACTIVITY = httpx.Timeout(600.0)
KEY = SecretStr("fake-key")
EXPECTED_ATTEMPTS = 2


class EndlessBody(httpx.AsyncByteStream):
    """A server that keeps sending, so an inactivity timeout never fires."""

    def __init__(self) -> None:
        self.started = asyncio.Event()

    async def __aiter__(self) -> AsyncIterator[bytes]:
        self.started.set()
        while True:
            await asyncio.sleep(FRAGMENT_EVERY_S)
            yield b" "


def endless_http(body: EndlessBody | None = None) -> httpx.AsyncClient:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=body or EndlessBody())

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


async def post(http: httpx.AsyncClient, *, deadline_s: float) -> httpx.Response:
    return await post_json(
        http,
        provider=Provider.OPENAI,
        url="https://example.test/x",
        headers={},
        body=b"{}",
        http_timeout=INACTIVITY,
        deadline_s=deadline_s,
        api_key=KEY,
    )


async def test_a_server_sending_fragments_forever_hits_the_deadline() -> None:
    async with endless_http() as http, asyncio.timeout(TEST_GUARD_S):
        with pytest.raises(ModelTimeoutError):
            await post(http, deadline_s=SHORT_DEADLINE_S)


async def test_outside_cancellation_is_not_mistaken_for_the_deadline() -> None:
    body = EndlessBody()
    async with endless_http(body) as http, asyncio.timeout(TEST_GUARD_S):
        task = asyncio.create_task(post(http, deadline_s=LONG_DEADLINE_S))
        await body.started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert task.cancelled()


async def test_a_callers_own_timeout_stays_the_callers() -> None:
    async with endless_http() as http:
        with pytest.raises(TimeoutError) as raised:
            async with asyncio.timeout(SHORT_DEADLINE_S):
                await post(http, deadline_s=LONG_DEADLINE_S)
    assert not isinstance(raised.value, ModelTimeoutError)


@pytest.mark.parametrize("bad", [0.0, -1.0, float("nan"), float("inf")])
def test_adapters_refuse_a_nonsense_deadline(bad: float) -> None:
    http = httpx.AsyncClient()
    with pytest.raises(ValueError, match="deadline_s"):
        OpenAIAdapter(client=http, api_key=KEY, model="m", timeout=INACTIVITY, deadline_s=bad)
    with pytest.raises(ValueError, match="deadline_s"):
        AnthropicAdapter(
            client=http,
            api_key=KEY,
            model="m",
            tool_choice=AnthropicToolChoice.AUTO,
            timeout=INACTIVITY,
            deadline_s=bad,
        )


def _adapters(http: httpx.AsyncClient) -> tuple[ProviderAdapter, ...]:
    return (
        OpenAIAdapter(
            client=http,
            api_key=KEY,
            model="m",
            timeout=INACTIVITY,
            deadline_s=SHORT_DEADLINE_S,
        ),
        AnthropicAdapter(
            client=http,
            api_key=KEY,
            model="m",
            tool_choice=AnthropicToolChoice.FORCED,
            timeout=INACTIVITY,
            deadline_s=SHORT_DEADLINE_S,
        ),
    )


async def test_both_adapters_apply_their_deadline() -> None:
    async with endless_http() as http, asyncio.timeout(TEST_GUARD_S):
        for adapter in _adapters(http):
            with pytest.raises(ModelTimeoutError):
                await adapter.send(
                    system="",
                    messages=(Message(role="user", content="hi"),),
                    schema=Host.model_json_schema(),
                    max_output_tokens=10,
                )


# What the deadline costs: the provider may have done the work, so the outcome is unknown.


def _routed(
    adapter: ProviderAdapter, ledger: RecordingLedger, *, max_retries: int
) -> RoutedModelClient:
    ids = iter(range(1000))
    now = [0.0]

    async def no_wait(seconds: float) -> None:
        now[0] += seconds  # a cold rate bucket earns its first token only as time passes
        await asyncio.sleep(0)

    return RoutedModelClient(
        config=routing_config(),
        adapters={CHEAP: adapter},
        ledger=ledger,
        retry=RetryPolicy(
            max_retries=max_retries, backoff_base_s=0.01, backoff_max_s=0.01, max_reprompts=0
        ),
        clock=lambda: now[0],
        sleep=no_wait,
        rng=random.Random(1),  # noqa: S311  # a seeded RNG is the point: tests are deterministic
        new_id=lambda: f"res-{next(ids)}",
        process_share=1,
    )


def _anthropic(http: httpx.AsyncClient, *, deadline_s: float) -> AnthropicAdapter:
    return AnthropicAdapter(
        client=http,
        api_key=KEY,
        model=CHEAP.model,
        tool_choice=AnthropicToolChoice.FORCED,
        timeout=INACTIVITY,
        deadline_s=deadline_s,
    )


async def test_an_attempt_that_hits_the_deadline_is_charged_in_full() -> None:
    memory = MemoryBudgetLedger(clock=lambda: 0.0)
    memory.add_run(RUN, budget_usd=BUDGET)
    ledger = RecordingLedger(memory)
    async with endless_http() as http, asyncio.timeout(TEST_GUARD_S):
        client = _routed(_anthropic(http, deadline_s=SHORT_DEADLINE_S), ledger, max_retries=1)
        with pytest.raises(ProvidersExhaustedError):
            await client.complete(request(), Host)

    assert len(ledger.reserved) == EXPECTED_ATTEMPTS
    assert [usage.cost_usd for usage in ledger.settled] == ledger.reserved
    snapshot = await memory.snapshot(RUN)
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(sum(ledger.reserved))


async def test_an_attempt_cancelled_from_outside_is_charged_in_full_and_stays_cancelled() -> None:
    memory = MemoryBudgetLedger(clock=lambda: 0.0)
    memory.add_run(RUN, budget_usd=BUDGET)
    ledger = RecordingLedger(memory)
    body = EndlessBody()
    async with endless_http(body) as http, asyncio.timeout(TEST_GUARD_S):
        client = _routed(_anthropic(http, deadline_s=LONG_DEADLINE_S), ledger, max_retries=0)
        task = asyncio.create_task(client.complete(request(), Host))
        await body.started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    assert task.cancelled()
    snapshot = await memory.snapshot(RUN)
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(sum(ledger.reserved))


async def test_the_shipped_wiring_applies_the_request_timeout_as_the_total_deadline() -> None:
    memory = MemoryBudgetLedger(clock=lambda: 0.0)
    memory.add_run(RUN, budget_usd=BUDGET)
    async with endless_http() as http, asyncio.timeout(TEST_GUARD_S):
        client = build_routed_client(
            settings=Settings(
                ANTHROPIC_API_KEY=KEY,
                OPENAI_API_KEY=KEY,
                llm_request_timeout_s=SHORT_DEADLINE_S,
                llm_max_retries=1,
                llm_backoff_base_s=0.001,
                llm_backoff_max_s=0.001,
            ),
            config=load_routing_config(ROUTING_YAML),
            ledger=memory,
            http_client=http,
            process_share=1,
        )
        with pytest.raises(ProvidersExhaustedError):
            await client.complete(request(), Host)

    snapshot = await memory.snapshot(RUN)
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd > 0.0
