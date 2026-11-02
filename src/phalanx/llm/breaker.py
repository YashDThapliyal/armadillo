"""A per-provider circuit breaker and the pause a provider can ask for.

Consecutive failures open the circuit, and a provider's Retry-After holds it shut for every caller
until the time passes. Both are this process's own view of one provider.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum, auto

from pydantic import Field

from phalanx.core.types import Frozen


class CircuitBreakerConfig(Frozen):
    failure_threshold: int = Field(ge=1)
    cooldown_s: float = Field(gt=0, allow_inf_nan=False)


class BreakerState(Enum):
    CLOSED = auto()
    OPEN = auto()
    PROBING = auto()


@dataclass(frozen=True, eq=False)
class Permit:
    """Compared by identity: each probe permit is its own claim on the half-open circuit."""

    is_probe: bool


class CircuitBreaker:
    """Consecutive failures shift traffic away. After a cooldown, one probe tests the way back.

    Results from calls that began before the circuit opened cannot close it: only a probe can.
    At most one probe permit is live at a time, and it stays live until its holder reports.
    """

    def __init__(self, config: CircuitBreakerConfig, clock: Callable[[], float]) -> None:
        self._config = config
        self._clock = clock
        self._state = BreakerState.CLOSED
        self._failures = 0
        self._open_until = 0.0
        self._held_until = 0.0
        self._probe: Permit | None = None
        self._next_block: asyncio.Future[None] | None = None

    def enter(self) -> Permit | None:
        """Ask to make one call. ``None`` means this provider should not be called now."""
        now = self._clock()
        if now < self._held_until:
            return None
        if self._state is BreakerState.CLOSED:
            return Permit(is_probe=False)
        if self._state is BreakerState.OPEN and now >= self._open_until:
            self._state = BreakerState.PROBING
            self._probe = Permit(is_probe=True)
            return self._probe
        return None

    def accepting_after(self, delay_s: float) -> bool:
        """Whether a normal call would be let through once ``delay_s`` has passed."""
        return self._state is BreakerState.CLOSED and self._clock() + delay_s >= self._held_until

    def accepting(self) -> bool:
        """Whether a normal call would be let through, without asking to make one."""
        return self._state is BreakerState.CLOSED and self._clock() >= self._held_until

    def may_send(self, permit: Permit) -> bool:
        """Whether a permit from earlier still allows sending now. A probe must be the live one."""
        if permit.is_probe:
            return permit is self._probe and self._clock() >= self._held_until
        return self.accepting()

    def next_block(self) -> asyncio.Future[None]:
        """Done the next time this provider becomes blocked. Waiters must not cancel it."""
        if self._next_block is None:
            self._next_block = asyncio.get_running_loop().create_future()
        return self._next_block

    def hold_for(self, seconds: float) -> None:
        """Honor a provider's request to stay away, for every caller.

        Announces only a deadline still ahead. A hold that has already passed blocks nobody, and
        announcing it would evict queued calls from a provider that still accepts them.
        """
        now = self._clock()
        self._held_until = max(self._held_until, now + seconds)
        if self._held_until > now:
            self._announce_block()

    def succeeded(self, permit: Permit) -> None:
        if permit is self._probe or self._state is BreakerState.CLOSED:
            self._state = BreakerState.CLOSED
            self._failures = 0
            self._probe = None

    def failed(self, permit: Permit) -> None:
        if permit is self._probe:
            self._open()
        elif self._state is BreakerState.CLOSED:
            self._failures += 1
            if self._failures >= self._config.failure_threshold:
                self._open()

    def abandoned(self, permit: Permit) -> None:
        """The call says nothing about the provider's health. Let the next caller probe instead.

        Does nothing if the call already reported, so a settle cancelled after a probe's reply
        cannot undo what the reply showed.
        """
        if permit is self._probe:
            self._state = BreakerState.OPEN
            self._probe = None

    def _open(self) -> None:
        self._state = BreakerState.OPEN
        self._failures = 0
        self._probe = None
        self._open_until = self._clock() + self._config.cooldown_s
        self._announce_block()

    def _announce_block(self) -> None:
        if self._next_block is not None:
            self._next_block.set_result(None)
            self._next_block = None
