"""A shared async token bucket: first come, first served, and safe to cancel while waiting."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Awaitable, Callable

# A refill of 0.1 s at 10 per second can land a hair under one token in floating point, and the
# remaining wait is then too small for the clock to register. Rounding error this size is no token.
_ROUNDING_TOLERANCE = 1e-9


class TokenBucket:
    """Hands out one token per ``acquire``, refilling continuously up to ``burst``.

    A new bucket is empty and earns tokens at the configured rate. A process that crashes and is
    replaced therefore cannot start with a full burst: its replacement admits nothing until time
    has passed, and reaches ``burst`` only after ``burst / rate_per_s`` seconds.

    Waiters queue in arrival order and only the head waits on the clock, so a burst of arrivals can
    neither jump the queue nor stampede. A token leaves the bucket in the same synchronous step that
    ``acquire`` returns, so a waiter cancelled at any await has taken nothing.

    A bucket knows only its own process. When several processes share a provider's limit, give each
    one its part, as ``RateLimit.for_process_share`` does, so they stay within it together.
    """

    def __init__(
        self,
        *,
        rate_per_s: float,
        burst: int,
        clock: Callable[[], float],
        sleep: Callable[[float], Awaitable[None]],
    ) -> None:
        if rate_per_s <= 0:
            raise ValueError("rate_per_s must be positive")
        if burst < 1:
            raise ValueError("burst must be at least 1")
        self._rate_per_s = rate_per_s
        self._burst = burst
        self._clock = clock
        self._sleep = sleep
        self._tokens = 0.0
        self._refilled_at = clock()
        self._waiters: deque[asyncio.Future[None]] = deque()

    def available(self) -> float:
        """Tokens in the bucket right now, including any fraction refilled so far."""
        self._refill()
        return self._tokens

    async def acquire(self) -> None:
        """Wait for this caller's turn and a token, then take the token."""
        if not self._waiters and self._take():
            return
        turn = asyncio.get_running_loop().create_future()
        self._waiters.append(turn)
        try:
            await self._wait_for_token(turn)
        finally:
            self._leave(turn)

    async def _wait_for_token(self, turn: asyncio.Future[None]) -> None:
        if self._waiters[0] is not turn:
            await turn
        while not self._take():
            await self._sleep((1.0 - self._tokens) / self._rate_per_s)

    def _take(self) -> bool:
        self._refill()
        if self._tokens < 1.0 - _ROUNDING_TOLERANCE:
            return False
        self._tokens -= 1.0
        return True

    def _refill(self) -> None:
        now = self._clock()
        earned = (now - self._refilled_at) * self._rate_per_s
        self._tokens = min(float(self._burst), self._tokens + earned)
        self._refilled_at = now

    def _leave(self, turn: asyncio.Future[None]) -> None:
        was_head = self._waiters[0] is turn
        self._waiters.remove(turn)
        if was_head and self._waiters and not self._waiters[0].done():
            self._waiters[0].set_result(None)
