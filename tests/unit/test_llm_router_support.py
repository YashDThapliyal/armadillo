"""The router on fake providers, a fake clock, and a seeded RNG. Nothing waits on real time."""

import asyncio
import json
import random
from collections.abc import Awaitable, Callable, Mapping
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from phalanx.core.errors import (
    ModelRateLimitedError,
    ModelServerError,
)
from phalanx.core.types import BudgetSnapshot, Reservation, RunId
from phalanx.llm.anthropic import AnthropicToolChoice
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.client import AdapterReply, strict_schema
from phalanx.llm.interface import (
    BudgetLedger,
    Message,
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
    *,
    rate: float = 1000.0,
    burst: int = 1000,
    threshold: int = THRESHOLD,
    ledger_timeout_s: float = 1.0,
    message_overhead_tokens: int = 0,
) -> RoutingConfig:
    price = ModelSpec(input_usd_per_mtok=1.0, output_usd_per_mtok=1.0)
    anthropic_price = price.model_copy(update={"tool_choice": AnthropicToolChoice.FORCED})
    limit = RateLimit(requests_per_second=rate, burst=burst)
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
            message_overhead_tokens=message_overhead_tokens,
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
        message_overhead_tokens: int = 0,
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
                threshold=threshold,
                burst=burst,
                ledger_timeout_s=ledger_timeout_s,
                message_overhead_tokens=message_overhead_tokens,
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
            process_share=1,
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
    schema = json.dumps(strict_schema(Host.model_json_schema()))
    prompt = len(content.encode()) + len(schema.encode())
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
