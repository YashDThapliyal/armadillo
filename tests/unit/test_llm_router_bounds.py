"""Router: the two limits that must hold in aggregate, the budget and the provider's rate."""

import asyncio
import heapq
import itertools
import json
import random
from collections.abc import Mapping
from itertools import combinations
from typing import Any

import httpx
import pytest
from pydantic import SecretStr
from test_llm_router_support import (
    BACKUP,
    BUDGET,
    CHEAP,
    ROUTING_YAML,
    RUN,
    VALID,
    FakeProvider,
    Host,
    RecordingLedger,
    Rig,
    recording_rig,
    routing_config,
)

from phalanx.config import Settings
from phalanx.core.errors import BudgetExhaustedError
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import AdapterReply, strict_schema
from phalanx.llm.interface import BudgetLedger, Message, ModelRequest, ModelRole, Usage
from phalanx.llm.router import (
    RetryPolicy,
    RoutedModelClient,
    RoutingConfig,
    RoutingConfigError,
    build_routed_client,
    load_routing_config,
)

USD_PER_TOKEN = 1 / 1_000_000
MESSAGE_OVERHEAD = 16
MANY_MESSAGES = 200
SYSTEM = "be brief"
MAX_OUTPUT = 5
CALLERS = 12
TOLERANCE_USD = USD_PER_TOKEN / 1000
RATE = 10.0
BURST = 20
HORIZON_S = 10.0
WORKERS_PER_CLIENT = 3
YIELDS_PER_STEP = 100
# A real clock always moves. This one must too: a sleep too short to change a float would never end.
SMALLEST_SLEEP_S = 1e-6


def strict_bytes() -> int:
    return len(json.dumps(strict_schema(Host.model_json_schema())).encode())


class WireCostProvider(FakeProvider):
    """Bills what a provider really can: every byte, a framing cost per turn, the output limit."""

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        self.calls.append(messages)
        content = sum(len(message.content.encode()) for message in messages)
        wire_schema = len(json.dumps(strict_schema(schema)).encode())
        framing = MESSAGE_OVERHEAD * (len(messages) + 1)
        tokens = len(system.encode()) + wire_schema + content + framing
        return AdapterReply(
            text=VALID, usage=Usage(input_tokens=tokens, output_tokens=max_output_tokens)
        )


def short_messages(count: int = MANY_MESSAGES, *, system: str = SYSTEM) -> ModelRequest:
    return ModelRequest(
        run_id=RUN,
        role=ModelRole.RECON,
        system=system,
        messages=tuple(Message(role="user", content="a") for _ in range(count)),
        max_output_tokens=MAX_OUTPUT,
    )


def one_call_tokens() -> int:
    framing = MESSAGE_OVERHEAD * (MANY_MESSAGES + 1)
    return len(SYSTEM) + strict_bytes() + MANY_MESSAGES + framing + MAX_OUTPUT


# The reservation is an upper bound


async def test_many_short_messages_never_cost_more_than_was_reserved() -> None:
    recordings: list[RecordingLedger] = []

    def record(inner: BudgetLedger) -> BudgetLedger:
        recordings.append(RecordingLedger(inner))
        return recordings[0]

    wire = WireCostProvider(CHEAP)
    rig = Rig(wire, wrap_ledger=record, message_overhead_tokens=MESSAGE_OVERHEAD)

    await rig.client.complete(short_messages(), Host)

    assert len(wire.calls) == 1
    assert recordings[0].settled[0].cost_usd <= recordings[0].reserved[0]


@pytest.mark.parametrize("eighths", range(1, 40))
async def test_routed_calls_with_many_short_messages_cannot_overshoot_the_budget(
    eighths: int,
) -> None:
    """Sweep budgets across several calls' worth, since overshoot needs a budget that just fits."""
    budget = one_call_tokens() * USD_PER_TOKEN * eighths / 8
    rig = Rig(WireCostProvider(CHEAP), budget=budget, message_overhead_tokens=MESSAGE_OVERHEAD)

    results = await asyncio.gather(
        *(rig.client.complete(short_messages(), Host) for _ in range(CALLERS)),
        return_exceptions=True,
    )

    refused = [r for r in results if isinstance(r, BudgetExhaustedError)]
    served = [r for r in results if not isinstance(r, BaseException)]
    assert len(refused) + len(served) == CALLERS
    snapshot = await rig.snapshot()
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd <= budget + TOLERANCE_USD
    if eighths > 8:
        assert served, "a budget above one call's worst case must let a call through"


async def test_each_message_adds_the_configured_overhead_to_the_reservation() -> None:
    rig, ledger = recording_rig(message_overhead_tokens=MESSAGE_OVERHEAD)

    await rig.client.complete(short_messages(1), Host)
    await rig.client.complete(short_messages(2), Host)

    extra_tokens = (ledger.reserved[1] - ledger.reserved[0]) / USD_PER_TOKEN
    assert extra_tokens == pytest.approx(1 + MESSAGE_OVERHEAD)


async def test_the_system_prompt_counts_byte_for_byte_and_as_a_turn() -> None:
    rig, ledger = recording_rig(message_overhead_tokens=MESSAGE_OVERHEAD)

    await rig.client.complete(short_messages(1, system=""), Host)
    await rig.client.complete(short_messages(1, system="x" * 50), Host)

    extra_tokens = (ledger.reserved[1] - ledger.reserved[0]) / USD_PER_TOKEN
    assert extra_tokens == pytest.approx(50)
    system_turn = ledger.reserved[0] / USD_PER_TOKEN - (1 + strict_bytes() + MAX_OUTPUT)
    assert system_turn == pytest.approx(2 * MESSAGE_OVERHEAD)


async def test_the_schema_is_counted_as_sent_not_as_declared() -> None:
    """Strict mode adds ``required`` and ``additionalProperties``, so the wire form is larger."""
    rig, ledger = recording_rig()

    await rig.client.complete(short_messages(1, system=""), Host)

    assert strict_bytes() > len(json.dumps(Host.model_json_schema()).encode())
    assert ledger.reserved[0] / USD_PER_TOKEN == pytest.approx(1 + strict_bytes() + MAX_OUTPUT)


# Rate limits hold across every process that shares them


class VirtualTime:
    """A clock shared by many clients. Sleepers wake in time order, and only ``run_to`` moves it."""

    def __init__(self) -> None:
        self.now = 0.0
        self._order = itertools.count()
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        woken = asyncio.get_running_loop().create_future()
        wakes_at = self.now + max(seconds, SMALLEST_SLEEP_S)
        heapq.heappush(self._sleepers, (wakes_at, next(self._order), woken))
        await woken

    async def run_to(self, horizon: float) -> None:
        while True:
            for _ in range(YIELDS_PER_STEP):
                await asyncio.sleep(0)
            if not self._sleepers or self._sleepers[0][0] > horizon:
                self.now = horizon
                return
            self.now, _, woken = heapq.heappop(self._sleepers)
            if not woken.done():
                woken.set_result(None)


class StampingProvider(FakeProvider):
    """Records the virtual time of every call that reaches the provider."""

    def __init__(self, time: VirtualTime, stamps: list[float]) -> None:
        super().__init__(CHEAP)
        self._time = time
        self._stamps = stamps

    async def send(
        self,
        *,
        system: str,
        messages: tuple[Message, ...],
        schema: Mapping[str, Any],
        max_output_tokens: int,
    ) -> AdapterReply:
        self._stamps.append(self._time.now)
        return await super().send(
            system=system, messages=messages, schema=schema, max_output_tokens=max_output_tokens
        )


def worker_client(
    config: RoutingConfig,
    *,
    time: VirtualTime,
    stamps: list[float],
    ledger: MemoryBudgetLedger,
    process_share: int,
    client_number: int,
) -> RoutedModelClient:
    ids = itertools.count()
    return RoutedModelClient(
        config=config,
        adapters={CHEAP: StampingProvider(time, stamps), BACKUP: FakeProvider(BACKUP)},
        ledger=ledger,
        retry=RetryPolicy(max_retries=0, backoff_base_s=1.0, backoff_max_s=1.0, max_reprompts=0),
        clock=time.clock,
        sleep=time.sleep,
        rng=random.Random(1),  # noqa: S311  # a seeded RNG is the point: tests are deterministic
        new_id=lambda: f"client-{client_number}-{next(ids)}",
        process_share=process_share,
    )


async def _saturate(clients: list[RoutedModelClient], time: VirtualTime) -> None:
    """Every client calls as fast as its limiter allows until the horizon."""

    async def forever(client: RoutedModelClient) -> None:
        while True:
            await client.complete(short_messages(1), Host)

    tasks = [
        asyncio.create_task(forever(client))
        for client in clients
        for _ in range(WORKERS_PER_CLIENT)
    ]
    await time.run_to(HORIZON_S)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("processes", [1, 2, 3, 4, 7])
async def test_aggregate_traffic_across_processes_stays_within_the_configured_limit(
    processes: int,
) -> None:
    time = VirtualTime()
    stamps: list[float] = []
    ledger = MemoryBudgetLedger(clock=time.clock)
    ledger.add_run(RUN, budget_usd=BUDGET)
    config = routing_config(rate=RATE, burst=BURST)
    clients = [
        worker_client(
            config,
            time=time,
            stamps=stamps,
            ledger=ledger,
            process_share=processes,
            client_number=number,
        )
        for number in range(processes)
    ]

    await _saturate(clients, time)

    limit = BURST + RATE * HORIZON_S
    assert len(stamps) <= limit
    for start, end in combinations(range(len(stamps)), 2):
        calls = end - start + 1
        assert calls <= BURST + RATE * (stamps[end] - stamps[start]) + 1e-6
    assert len(stamps) >= 0.8 * limit, "the division must not throttle far below the limit"


@pytest.mark.parametrize("share", [0, -1])
def test_a_process_share_below_one_is_refused(share: int) -> None:
    time = VirtualTime()
    with pytest.raises(RoutingConfigError, match="process_share"):
        worker_client(
            routing_config(rate=RATE, burst=BURST),
            time=time,
            stamps=[],
            ledger=MemoryBudgetLedger(clock=time.clock),
            process_share=share,
            client_number=0,
        )


def test_a_burst_too_small_to_give_each_process_one_token_is_refused() -> None:
    """Rounding each share up to one would let the processes exceed the limit together."""
    time = VirtualTime()
    with pytest.raises(RoutingConfigError, match="burst"):
        worker_client(
            routing_config(rate=RATE, burst=BURST),
            time=time,
            stamps=[],
            ledger=MemoryBudgetLedger(clock=time.clock),
            process_share=BURST + 1,
            client_number=0,
        )


def test_build_routed_client_passes_the_share_on() -> None:
    config = load_routing_config(ROUTING_YAML)
    burst = max(limit.burst for limit in config.rate_limits.values())
    with pytest.raises(RoutingConfigError, match="burst"):
        build_routed_client(
            settings=Settings(ANTHROPIC_API_KEY=SecretStr("fake-a"), OPENAI_API_KEY=None),
            config=config,
            ledger=MemoryBudgetLedger(clock=lambda: 0.0),
            http_client=httpx.AsyncClient(),
            process_share=burst + 1,
        )
