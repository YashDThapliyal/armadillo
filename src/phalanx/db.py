"""Shared Postgres plumbing: a pool with deadlines, one error mapping, and bounded retries.

Everything that talks to Postgres goes through ``Database``, so no call can wait forever and no
asyncpg exception reaches a caller. Callers see ``core.errors`` types and decide by class.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass

import asyncpg
import asyncpg.pool

from phalanx.core.errors import (
    DatabaseUnavailableError,
    NotFoundError,
    PermanentError,
    PhalanxError,
    SerializationConflictError,
    TransientError,
)

type DbConnection = asyncpg.pool.PoolConnectionProxy[asyncpg.Record]
type Sleep = Callable[[float], Awaitable[None]]

logger = logging.getLogger(__name__)

# The connection is gone, or the server gave up on us at a deadline. Class 57 is operator
# intervention: shutdown, crash recovery, startup, statement timeout, idle session timeout.
_UNAVAILABLE: tuple[type[Exception], ...] = (
    OSError,
    TimeoutError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    # Raised when a connection is dropped mid-protocol. It derives directly from Exception.
    asyncpg.InternalClientError,
    asyncpg.OperatorInterventionError,
    asyncpg.LockNotAvailableError,
    asyncpg.TooManyConnectionsError,
    asyncpg.IdleInTransactionSessionTimeoutError,
)
_CONFLICT: tuple[type[Exception], ...] = (asyncpg.SerializationError, asyncpg.DeadlockDetectedError)
_DATABASE_ERRORS: tuple[type[Exception], ...] = (
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    OSError,
    TimeoutError,
)


def to_typed_error(error: Exception) -> PhalanxError:
    """The one mapping from asyncpg and socket errors to ``core.errors``.

    Anything not known to be temporary is permanent: retrying a rejected statement cannot help.
    """
    if isinstance(error, _CONFLICT):
        return SerializationConflictError(f"transaction rolled back: {type(error).__name__}")
    if isinstance(error, asyncpg.ForeignKeyViolationError):
        return NotFoundError(f"referenced record does not exist: {error}")
    if isinstance(error, _UNAVAILABLE):
        return DatabaseUnavailableError(f"database failure: {type(error).__name__}")
    return PermanentError(f"database rejected the operation: {type(error).__name__}: {error}")


@contextlib.contextmanager
def typed_db_errors() -> Iterator[None]:
    """Re-raise database errors from the block as ``core.errors`` types, keeping the cause."""
    try:
        yield
    except _DATABASE_ERRORS as error:
        raise to_typed_error(error) from error


@dataclass(frozen=True)
class Database:
    """A pool plus the deadlines asyncpg does not apply by itself: acquiring and closing."""

    pool: asyncpg.Pool[asyncpg.Record]
    acquire_timeout_s: float
    close_timeout_s: float

    @contextlib.asynccontextmanager
    async def connection(self) -> AsyncIterator[DbConnection]:
        """A pooled connection in autocommit. Errors from the block come out typed."""
        with typed_db_errors():
            async with self.pool.acquire(timeout=self.acquire_timeout_s) as conn:
                yield conn

    @contextlib.asynccontextmanager
    async def transaction(self) -> AsyncIterator[DbConnection]:
        """Committed on exit, rolled back if the block raises. Isolation is pinned: fencing relies
        on READ COMMITTED re-checking a row after waiting for its lock.
        """
        async with self.connection() as conn, conn.transaction(isolation="read_committed"):
            yield conn

    async def close(self) -> None:
        """Close gracefully until the deadline, then drop whatever connections remain."""
        try:
            await asyncio.wait_for(self.pool.close(), self.close_timeout_s)
        except TimeoutError:
            logger.warning("pool close passed its %ss deadline, terminating", self.close_timeout_s)
            self.pool.terminate()


async def open_database(
    dsn: str,
    *,
    min_size: int,
    max_size: int,
    connect_timeout_s: float,
    command_timeout_s: float,
    acquire_timeout_s: float,
    close_timeout_s: float,
) -> Database:
    """Create a pool. ``command_timeout_s`` bounds each statement, COMMIT included."""
    with typed_db_errors():
        pool = await asyncpg.create_pool(
            dsn,
            min_size=min_size,
            max_size=max_size,
            timeout=connect_timeout_s,
            command_timeout=command_timeout_s,
        )
    return Database(pool=pool, acquire_timeout_s=acquire_timeout_s, close_timeout_s=close_timeout_s)


@dataclass(frozen=True)
class Retrier:
    """Retries ``TransientError`` with full-jitter exponential backoff, a bounded number of times.

    Use only where the operation is idempotent or fenced. ``DatabaseUnavailableError`` does not mean
    the work failed: the connection can drop after a commit landed, so an operation retried here
    must give the right answer when its first attempt in fact succeeded.
    """

    max_attempts: int
    base_delay_s: float
    max_delay_s: float
    rng: random.Random
    sleep: Sleep

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("retry max_attempts must be at least 1")
        if not (math.isfinite(self.base_delay_s) and math.isfinite(self.max_delay_s)):
            raise ValueError("retry delays must be finite")
        if not 0 <= self.base_delay_s <= self.max_delay_s:
            raise ValueError("retry delays must satisfy 0 <= base_delay_s <= max_delay_s")

    def _delay(self, attempt: int) -> float:
        """Full jitter: anywhere up to a ceiling that doubles per attempt, spreading retriers."""
        ceiling = min(self.max_delay_s, self.base_delay_s * 2**attempt)
        return self.rng.uniform(0.0, ceiling)

    async def run[T](self, operation: Callable[[], Awaitable[T]]) -> T:
        """Run the operation, re-raising its last error once ``max_attempts`` are used."""
        for attempt in range(self.max_attempts - 1):
            try:
                return await operation()
            except TransientError as error:
                delay = self._delay(attempt)
                logger.warning(
                    "transient failure on attempt %d, retrying in %.3fs: %s",
                    attempt + 1,
                    delay,
                    error,
                )
                await self.sleep(delay)
        return await operation()
