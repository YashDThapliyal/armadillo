"""The model contract: one structured-output call, whichever provider serves it."""

from __future__ import annotations

from enum import StrEnum
from typing import Literal, Protocol

from pydantic import BaseModel, Field

from phalanx.core.types import BudgetSnapshot, Dollars, Frozen, Reservation, RunId


class ModelRole(StrEnum):
    RECON = "recon"
    SPECIALIST = "specialist"
    CHAINER = "chainer"
    VALIDATOR = "validator"
    JUDGE = "judge"
    BASELINE = "baseline"


class Provider(StrEnum):
    ANTHROPIC = "anthropic"
    OPENAI = "openai"
    OPENROUTER = "openrouter"
    ZAI = "zai"
    SCRIPTED = "scripted"


class Message(Frozen):
    role: Literal["user", "assistant"]
    content: str


class ModelRequest(Frozen):
    """One call, charged to ``run_id``. ``script_key`` selects a scripted reply in tests."""

    run_id: RunId
    role: ModelRole
    system: str
    messages: tuple[Message, ...] = Field(min_length=1)
    max_output_tokens: int = Field(ge=1)
    script_key: str = ""
    # A provider-independent, explicit task category. The router first checks a frozen run's
    # override for this key, then falls back to ``role``. It is never inferred from a refusal or
    # from simulator ground truth.
    routing_key: str = ""


class Usage(Frozen):
    input_tokens: int = Field(default=0, ge=0)
    output_tokens: int = Field(default=0, ge=0)
    cost_usd: Dollars = 0.0


class ModelResponse[T: BaseModel](Frozen):
    output: T
    usage: Usage
    provider: Provider
    model: str


class ModelClient(Protocol):
    """A provider-agnostic model call. Routing and failover live behind this."""

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        """Return output validated against ``schema``.

        Malformed output is re-prompted with the validation error a limited number of times, then
        raises ``MalformedModelOutputError``. Every network call has a deadline. Timeouts, rate
        limits, and 5xx responses raise ``TransientError`` subclasses once retries and failover
        are spent. Raises ``BudgetExhaustedError`` without calling a provider if the run's budget
        cannot cover the worst-case cost of the call.
        """
        ...


class BudgetLedger(Protocol):
    """Run budget accounting. Reservations make concurrent spending unable to overshoot."""

    async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
        """Atomically set aside dollars, raising ``BudgetExhaustedError`` if they do not fit.

        Concurrent reservations can never together exceed the budget. Idempotent on reservation ID.
        """
        ...

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        """Replace a reservation with what the call really cost, keeping its tokens. Idempotent.

        Records the truth even if it exceeds the reservation, because the money is gone either way.
        Reservations sized from ``max_output_tokens`` keep that from happening in practice.
        """
        ...

    async def expire(self, run_id: RunId) -> int:
        """Charge in full any reservation past its expiry, returning how many.

        A worker that died mid-call may already have spent the money, so an unsettled reservation
        stays charged. This overstates spending rather than risking an overrun.
        """
        ...

    async def snapshot(self, run_id: RunId) -> BudgetSnapshot:
        """Read the budget, amounts reserved, and amounts spent from one consistent snapshot."""
        ...
