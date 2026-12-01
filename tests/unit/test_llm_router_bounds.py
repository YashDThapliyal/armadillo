"""Router: the two limits that must hold in aggregate, the budget and the provider's rate."""

import asyncio
import heapq
import itertools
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
    routing_config,
)

from phalanx.config import Settings
from phalanx.core.errors import BudgetExhaustedError
from phalanx.llm.anthropic import AnthropicAdapter, AnthropicToolChoice
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import AdapterReply, ProviderAdapter
from phalanx.llm.interface import Message, ModelRequest, ModelRole, Provider
from phalanx.llm.openai import OpenAIAdapter
from phalanx.llm.router import (
    FailoverPair,
    RetryPolicy,
    Route,
    RoutedModelClient,
    RoutingConfig,
    RoutingConfigError,
    build_routed_client,
    load_routing_config,
)

USD_PER_TOKEN = 1 / 1_000_000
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
MARGIN = 64
KEY = SecretStr("fake-key")
TIMEOUT = httpx.Timeout(5.0)
DEADLINE_S = 30.0
UNUSABLE_TEXT = "y" * 300
REPROMPT_MARKER = b"Your previous output was rejected"
LONG_CONTENT = "z" * 4000
AUTO_INSTRUCTION = b"Give your final answer only by calling the structured_output tool."
TOOL_DESCRIPTION = b"Record the final output of this request."


def make_request(messages: tuple[Message, ...], system: str = SYSTEM) -> ModelRequest:
    return ModelRequest(
        run_id=RUN,
        role=ModelRole.RECON,
        system=system,
        messages=messages,
        max_output_tokens=MAX_OUTPUT,
    )


def short_messages(count: int = MANY_MESSAGES, *, system: str = SYSTEM) -> ModelRequest:
    return make_request(tuple(Message(role="user", content="a") for _ in range(count)), system)


SHAPES = {
    "many-short": short_messages(),
    "one-long": make_request((Message(role="user", content=LONG_CONTENT),)),
    "no-system": short_messages(3, system=""),
    "alternating": make_request(
        tuple(
            Message(role="user" if i % 2 == 0 else "assistant", content="q" * i) for i in range(9)
        )
    ),
}
MODES = {
    "anthropic-auto": (Provider.ANTHROPIC, AnthropicToolChoice.AUTO),
    "anthropic-forced": (Provider.ANTHROPIC, AnthropicToolChoice.FORCED),
    "openai": (Provider.OPENAI, AnthropicToolChoice.FORCED),
}


class WireBilling:
    """A provider that bills what reached it: one token per byte received, plus the output limit.

    It reads the request bytes off the transport and knows nothing of the router, or of how the
    adapters measure. With ``reprompt`` set, the first answer to each call is unusable output, so
    the larger re-prompt body is billed too.
    """

    def __init__(self, *, reprompt: bool) -> None:
        self.reprompt = reprompt
        self.bodies: list[bytes] = []

    def billed_tokens(self) -> int:
        return sum(len(body) + MAX_OUTPUT for body in self.bodies)

    def handle(self, request: httpx.Request) -> httpx.Response:
        body = request.content
        self.bodies.append(body)
        usage = (len(body), MAX_OUTPUT)
        valid = REPROMPT_MARKER in body or not self.reprompt
        if request.url.host == "api.anthropic.com":
            return httpx.Response(200, json=anthropic_reply(valid=valid, usage=usage))
        return httpx.Response(200, json=openai_reply(valid=valid, usage=usage))


def anthropic_reply(*, valid: bool, usage: tuple[int, int]) -> dict[str, Any]:
    block: dict[str, Any] = (
        {"type": "tool_use", "id": "t", "name": "structured_output", "input": {"name": "web01"}}
        if valid
        else {"type": "text", "text": UNUSABLE_TEXT}
    )
    return {
        "content": [block],
        "stop_reason": "tool_use" if valid else "end_turn",
        "usage": {"input_tokens": usage[0], "output_tokens": usage[1]},
    }


def openai_reply(*, valid: bool, usage: tuple[int, int]) -> dict[str, Any]:
    return {
        "choices": [
            {"message": {"content": VALID if valid else UNUSABLE_TEXT}, "finish_reason": "stop"}
        ],
        "usage": {"prompt_tokens": usage[0], "completion_tokens": usage[1]},
    }


class VirtualClock:
    def __init__(self) -> None:
        self._now = 0.0

    def now(self) -> float:
        return self._now

    async def sleep(self, seconds: float) -> None:
        self._now += max(seconds, SMALLEST_SLEEP_S)
        await asyncio.sleep(0)


def real_adapter(
    provider: Provider, tool_choice: AnthropicToolChoice, http: httpx.AsyncClient
) -> ProviderAdapter:
    if provider is Provider.ANTHROPIC:
        return AnthropicAdapter(
            client=http,
            api_key=KEY,
            model="m",
            tool_choice=tool_choice,
            timeout=TIMEOUT,
            deadline_s=DEADLINE_S,
        )
    return OpenAIAdapter(
        client=http, api_key=KEY, model="m", timeout=TIMEOUT, deadline_s=DEADLINE_S
    )


def wire_config(route: Route, tool_choice: AnthropicToolChoice) -> RoutingConfig:
    base = routing_config(framing_margin_tokens=MARGIN, tool_choice=tool_choice)
    return base.model_copy(
        update={
            "models": {**base.models, "m": base.models[CHEAP.model]},
            "roles": dict.fromkeys(ModelRole, route),
            "failover": (
                FailoverPair(primary=route, fallback=BACKUP),
                FailoverPair(primary=BACKUP, fallback=route),
            ),
        }
    )


def wire_client(
    wire: WireBilling, *, budget: float, mode: str, reprompts: int
) -> tuple[RoutedModelClient, MemoryBudgetLedger, RecordingLedger]:
    """Real adapters over a mock transport and a real ledger: only the HTTP layer is fake."""
    provider, tool_choice = MODES[mode]
    http = httpx.AsyncClient(transport=httpx.MockTransport(wire.handle))
    clock = VirtualClock()
    memory = MemoryBudgetLedger(clock=clock.now)
    memory.add_run(RUN, budget_usd=budget)
    recording = RecordingLedger(memory)
    route = Route(provider=provider, model="m")
    ids = itertools.count()
    client = RoutedModelClient(
        config=wire_config(route, tool_choice),
        adapters={route: real_adapter(provider, tool_choice, http)},
        ledger=recording,
        retry=RetryPolicy(
            max_retries=0, backoff_base_s=1.0, backoff_max_s=1.0, max_reprompts=reprompts
        ),
        clock=clock.now,
        sleep=clock.sleep,
        rng=random.Random(1),  # noqa: S311  # a seeded RNG is the point: tests are deterministic
        new_id=lambda: f"wire-{next(ids)}",
        process_share=1,
    )
    return client, memory, recording


async def one_call_tokens(shape: str, mode: str, *, reprompt: bool) -> int:
    """What one call really costs on the wire, learned by making it on an ample budget."""
    wire = WireBilling(reprompt=reprompt)
    client, _, _ = wire_client(wire, budget=1000.0, mode=mode, reprompts=int(reprompt))
    await client.complete(SHAPES[shape], Host)
    return wire.billed_tokens()


# The reservation is an upper bound on what the wire bills


@pytest.mark.parametrize("reprompt", [False, True], ids=["first-try", "reprompted"])
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("step", range(1, 31, 2))
async def test_what_the_wire_bills_never_exceeds_the_budget(
    shape: str, mode: str, reprompt: bool, step: int
) -> None:
    """Budgets from under one call to several: overshoot needs a budget that just fits."""
    budget = await one_call_tokens(shape, mode, reprompt=reprompt) * USD_PER_TOKEN * step / 8
    wire = WireBilling(reprompt=reprompt)
    client, memory, _ = wire_client(wire, budget=budget, mode=mode, reprompts=int(reprompt))

    results = await asyncio.gather(
        *(client.complete(SHAPES[shape], Host) for _ in range(CALLERS)), return_exceptions=True
    )

    unexpected = [
        r
        for r in results
        if isinstance(r, BaseException) and not isinstance(r, BudgetExhaustedError)
    ]
    assert not unexpected
    snapshot = await memory.snapshot(RUN)
    assert snapshot.reserved_usd == 0.0
    assert snapshot.spent_usd == pytest.approx(wire.billed_tokens() * USD_PER_TOKEN, abs=1e-9)
    assert snapshot.spent_usd <= budget + TOLERANCE_USD


async def test_the_reservation_is_the_wire_body_plus_the_margin_plus_the_output_limit() -> None:
    wire = WireBilling(reprompt=False)
    client, _, recording = wire_client(wire, budget=1000.0, mode="anthropic-auto", reprompts=0)

    await client.complete(short_messages(7), Host)

    expected_tokens = len(wire.bodies[0]) + MARGIN + MAX_OUTPUT
    assert recording.reserved[0] / USD_PER_TOKEN == pytest.approx(expected_tokens)


async def test_a_reprompt_is_reserved_at_its_own_larger_body() -> None:
    wire = WireBilling(reprompt=True)
    client, _, recording = wire_client(wire, budget=1000.0, mode="anthropic-auto", reprompts=1)

    await client.complete(short_messages(2), Host)

    assert len(wire.bodies) == 2
    assert len(wire.bodies[1]) > len(wire.bodies[0])
    for body, reserved in zip(wire.bodies, recording.reserved, strict=True):
        assert reserved / USD_PER_TOKEN == pytest.approx(len(body) + MARGIN + MAX_OUTPUT)


def sample_args() -> dict[str, Any]:
    return {
        "system": "",
        "messages": (Message(role="user", content="hi"),),
        "schema": Host.model_json_schema(),
        "max_output_tokens": MAX_OUTPUT,
    }


def test_the_auto_instruction_and_output_tool_are_in_the_body_the_router_measures() -> None:
    http = httpx.AsyncClient()
    auto = real_adapter(Provider.ANTHROPIC, AnthropicToolChoice.AUTO, http)
    forced = real_adapter(Provider.ANTHROPIC, AnthropicToolChoice.FORCED, http)

    body = auto.build_body(**sample_args())

    assert AUTO_INSTRUCTION in body
    assert TOOL_DESCRIPTION in body
    assert b'"name":"structured_output"' in body
    assert AUTO_INSTRUCTION not in forced.build_body(**sample_args())


async def test_the_adapter_posts_exactly_the_bytes_it_says_it_would() -> None:
    seen: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.content)
        return httpx.Response(200, json=openai_reply(valid=True, usage=(1, 1)))

    http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    adapter = OpenAIAdapter(client=http, api_key=KEY, model="m", timeout=TIMEOUT, deadline_s=5.0)
    args = {**sample_args(), "system": "sys", "messages": (Message(role="user", content="héllo"),)}

    await adapter.send(**args)

    assert seen == [adapter.build_body(**args)]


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

    # Buckets start empty, so the horizon admits what was earned, with no free burst on top.
    limit = RATE * HORIZON_S
    assert len(stamps) <= limit + 1e-6
    for start, end in combinations(range(len(stamps)), 2):
        calls = end - start + 1
        assert calls <= BURST + RATE * (stamps[end] - stamps[start]) + 1e-6
    assert len(stamps) >= 0.8 * limit, "the division must not throttle far below the limit"


async def test_a_replacement_process_gets_no_free_burst() -> None:
    """Forty calls at one instant with burst 20: none reach the provider until time passes."""
    time = VirtualTime()
    stamps: list[float] = []
    ledger = MemoryBudgetLedger(clock=time.clock)
    ledger.add_run(RUN, budget_usd=BUDGET)
    client = worker_client(
        routing_config(rate=RATE, burst=BURST),
        time=time,
        stamps=stamps,
        ledger=ledger,
        process_share=1,
        client_number=0,
    )
    tasks = [asyncio.create_task(client.complete(short_messages(1), Host)) for _ in range(40)]

    await time.run_to(0.0)
    assert stamps == [], "calls were admitted before any time passed"

    await time.run_to(1.0)
    assert len(stamps) <= RATE * 1.0 + 1e-6
    assert stamps
    assert min(stamps) > 0.0
    await time.run_to(HORIZON_S)
    await asyncio.gather(*tasks)
    assert len(stamps) == 40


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
            # Every role routes to OpenAI, so it needs a key to reach the share check.
            settings=Settings(
                ANTHROPIC_API_KEY=SecretStr("fake-a"), OPENAI_API_KEY=SecretStr("fake-o")
            ),
            config=config,
            ledger=MemoryBudgetLedger(clock=lambda: 0.0),
            http_client=httpx.AsyncClient(),
            process_share=burst + 1,
        )
