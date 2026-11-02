"""The shared database plumbing: pool timeouts, one error mapping, and the bounded retry helper."""

from __future__ import annotations

import asyncio
import random

import asyncpg
import pytest

from phalanx.core.errors import (
    DatabaseUnavailableError,
    NotFoundError,
    PermanentError,
    PhalanxError,
    SerializationConflictError,
    TransientError,
)
from phalanx.db import Database, Retrier, open_database, to_typed_error

CONNECT_TIMEOUT_S = 5.0
COMMAND_TIMEOUT_S = 30.0
ACQUIRE_TIMEOUT_S = 5.0
CLOSE_TIMEOUT_S = 5.0
SHORT_TIMEOUT_S = 0.1
HANG_S = 30
RUN = "run-db"
INSERT_RUN = "INSERT INTO runs (id, scenario, seed, budget_usd) VALUES ($1, 'acme', 1, 1)"
INSERT_TASK = """
INSERT INTO tasks (id, run_id, type, payload, max_attempts)
VALUES ($1, $2, 'chain_search', '{"kind": "chain_search"}', $3)
"""


async def _open(dsn: str, **overrides: float) -> Database:
    settings: dict[str, float] = {
        "min_size": 1,
        "max_size": 2,
        "connect_timeout_s": CONNECT_TIMEOUT_S,
        "command_timeout_s": COMMAND_TIMEOUT_S,
        "acquire_timeout_s": ACQUIRE_TIMEOUT_S,
        "close_timeout_s": CLOSE_TIMEOUT_S,
        **overrides,
    }
    return await open_database(dsn, **settings)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (OSError("refused"), DatabaseUnavailableError),
        (ConnectionResetError("reset"), DatabaseUnavailableError),
        (TimeoutError(), DatabaseUnavailableError),
        (asyncpg.PostgresConnectionError("gone"), DatabaseUnavailableError),
        (asyncpg.ConnectionDoesNotExistError("gone"), DatabaseUnavailableError),
        (asyncpg.InterfaceError("connection is closed"), DatabaseUnavailableError),
        (asyncpg.AdminShutdownError("terminated"), DatabaseUnavailableError),
        (asyncpg.CannotConnectNowError("starting"), DatabaseUnavailableError),
        (asyncpg.QueryCanceledError("statement timeout"), DatabaseUnavailableError),
        (asyncpg.LockNotAvailableError("lock timeout"), DatabaseUnavailableError),
        (asyncpg.TooManyConnectionsError("full"), DatabaseUnavailableError),
        (asyncpg.SerializationError("conflict"), SerializationConflictError),
        (asyncpg.DeadlockDetectedError("deadlock"), SerializationConflictError),
        (asyncpg.ForeignKeyViolationError("no parent"), NotFoundError),
        (asyncpg.CheckViolationError("check"), PermanentError),
        (asyncpg.UniqueViolationError("dup"), PermanentError),
        (asyncpg.NotNullViolationError("null"), PermanentError),
        (asyncpg.PostgresSyntaxError("bad sql"), PermanentError),
        (asyncpg.InvalidPasswordError("bad password"), PermanentError),
    ],
)
def test_error_mapping(raw: Exception, expected: type[PhalanxError]) -> None:
    assert type(to_typed_error(raw)) is expected


class TestPool:
    async def test_commands_run_and_the_pool_closes(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn)
        async with database.connection() as conn:
            assert await conn.fetchval("SELECT 1") == 1
        await database.close()
        assert database.pool.is_closing()

    async def test_refused_connection_is_typed(self) -> None:
        # Port 1 on localhost is privileged and not listening.
        with pytest.raises(DatabaseUnavailableError):
            await _open("postgresql://phalanx:phalanx@127.0.0.1:1/phalanx")

    async def test_connect_timeout_applies_to_a_server_that_never_answers(self) -> None:
        async def never_answer(_: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await asyncio.Event().wait()
            writer.close()

        server = await asyncio.start_server(never_answer, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        try:
            with pytest.raises(DatabaseUnavailableError):
                await _open(
                    f"postgresql://phalanx:phalanx@127.0.0.1:{port}/phalanx",
                    connect_timeout_s=SHORT_TIMEOUT_S,
                )
        finally:
            server.close()

    async def test_command_timeout_is_typed_and_the_pool_survives(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn, command_timeout_s=SHORT_TIMEOUT_S)
        try:
            with pytest.raises(DatabaseUnavailableError):
                async with database.connection() as conn:
                    await conn.execute(f"SELECT pg_sleep({HANG_S})")
            async with database.connection() as conn:
                assert await conn.fetchval("SELECT 1") == 1
        finally:
            await database.close()

    async def test_acquire_timeout_is_typed(self, migrated_dsn: str) -> None:
        database = await _open(
            migrated_dsn, min_size=1, max_size=1, acquire_timeout_s=SHORT_TIMEOUT_S
        )
        try:
            async with database.connection():
                with pytest.raises(DatabaseUnavailableError):
                    async with database.connection():
                        pytest.fail("the only connection is already held")
        finally:
            await database.close()

    async def test_close_gives_up_on_a_held_connection_at_its_deadline(
        self, migrated_dsn: str
    ) -> None:
        database = await _open(migrated_dsn, close_timeout_s=SHORT_TIMEOUT_S)
        held = await database.pool.acquire(timeout=ACQUIRE_TIMEOUT_S)
        assert held is not None
        await database.close()
        assert database.pool.is_closing()

    async def test_transaction_rolls_back_on_error(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn)
        try:

            async def write_then_break() -> None:
                async with database.transaction() as conn:
                    await conn.execute(INSERT_RUN, RUN)
                    await conn.execute("SELECT 1 FROM no_such_table")

            with pytest.raises(PermanentError):
                await write_then_break()
            async with database.connection() as conn:
                assert await conn.fetchval("SELECT count(*) FROM runs") == 0
        finally:
            await database.close()


class TestRealErrorsAreMapped:
    async def test_foreign_key_violation_is_not_found(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn)
        try:
            with pytest.raises(NotFoundError):
                async with database.connection() as conn:
                    await conn.execute(INSERT_TASK, "t", "no-such-run", 1)
        finally:
            await database.close()

    async def test_check_violation_is_permanent(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn)
        try:
            async with database.connection() as conn:
                await conn.execute(INSERT_RUN, RUN)

            async def insert_refused_task() -> None:
                async with database.connection() as conn:
                    await conn.execute(INSERT_TASK, "t", RUN, 0)

            with pytest.raises(PermanentError):
                await insert_refused_task()
        finally:
            await database.close()

    async def test_real_serialization_failure_is_a_conflict(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn)
        try:
            async with database.connection() as seed:
                await seed.execute(INSERT_RUN, RUN)

            async def lose_the_conflict() -> None:
                async with (
                    database.connection() as first,
                    database.connection() as second,
                    first.transaction(isolation="serializable"),
                ):
                    await first.fetchval("SELECT seed FROM runs")
                    await second.execute("UPDATE runs SET seed = 2")
                    await first.execute("UPDATE runs SET seed = 3")

            with pytest.raises(SerializationConflictError):
                await lose_the_conflict()
        finally:
            await database.close()

    async def test_real_deadlock_is_a_conflict(self, migrated_dsn: str) -> None:
        database = await _open(migrated_dsn)
        try:
            async with database.connection() as seed:
                await seed.execute(INSERT_RUN, "a")
                await seed.execute(INSERT_RUN, "b")
            first_holds, second_holds = asyncio.Event(), asyncio.Event()

            async def lock_in_order(mine: str, theirs: str, held: asyncio.Event) -> None:
                other = second_holds if held is first_holds else first_holds
                async with database.transaction() as conn:
                    await conn.execute("UPDATE runs SET seed = 2 WHERE id = $1", mine)
                    held.set()
                    await other.wait()
                    await conn.execute("UPDATE runs SET seed = 3 WHERE id = $1", theirs)

            results = await asyncio.gather(
                lock_in_order("a", "b", first_holds),
                lock_in_order("b", "a", second_holds),
                return_exceptions=True,
            )
            failures = [r for r in results if isinstance(r, BaseException)]
            assert [type(f) for f in failures] == [SerializationConflictError]
        finally:
            await database.close()


class RecordingSleep:
    def __init__(self) -> None:
        self.delays: list[float] = []

    async def __call__(self, delay: float) -> None:
        self.delays.append(delay)


def _retrier(sleep: RecordingSleep, *, max_attempts: int = 4, seed: int = 7) -> Retrier:
    return Retrier(
        max_attempts=max_attempts,
        base_delay_s=0.1,
        max_delay_s=0.4,
        rng=random.Random(seed),  # noqa: S311 - jitter, not security
        sleep=sleep,
    )


class Flaky:
    """Fails with ``error`` for the first ``failures`` calls, then returns the call count."""

    def __init__(self, failures: int, error: Exception) -> None:
        self.calls = 0
        self.failures = failures
        self.error = error

    async def __call__(self) -> int:
        self.calls += 1
        if self.calls <= self.failures:
            raise self.error
        return self.calls


class TestRetrier:
    async def test_success_needs_no_sleep(self) -> None:
        sleep = RecordingSleep()
        assert await _retrier(sleep).run(Flaky(0, TransientError())) == 1
        assert sleep.delays == []

    async def test_retries_transient_until_success(self) -> None:
        sleep = RecordingSleep()
        assert await _retrier(sleep).run(Flaky(2, DatabaseUnavailableError())) == 3
        assert len(sleep.delays) == 2

    async def test_gives_up_after_max_attempts_with_the_last_error(self) -> None:
        sleep = RecordingSleep()
        operation = Flaky(10, SerializationConflictError())
        with pytest.raises(SerializationConflictError):
            await _retrier(sleep, max_attempts=3).run(operation)
        assert operation.calls == 3
        assert len(sleep.delays) == 2

    async def test_permanent_errors_are_not_retried(self) -> None:
        sleep = RecordingSleep()
        operation = Flaky(10, PermanentError())
        with pytest.raises(PermanentError):
            await _retrier(sleep).run(operation)
        assert operation.calls == 1
        assert sleep.delays == []

    async def test_foreign_exceptions_are_not_retried(self) -> None:
        operation = Flaky(10, ValueError("a bug, not an outage"))
        with pytest.raises(ValueError, match="a bug"):
            await _retrier(RecordingSleep()).run(operation)
        assert operation.calls == 1

    async def test_backoff_is_jittered_under_a_doubling_capped_ceiling(self) -> None:
        sleep = RecordingSleep()
        with pytest.raises(TransientError):
            await _retrier(sleep, max_attempts=6).run(Flaky(10, TransientError()))
        ceilings = (0.1, 0.2, 0.4, 0.4, 0.4)
        assert all(0.0 <= d <= c for d, c in zip(sleep.delays, ceilings, strict=True))
        assert len(set(sleep.delays)) == len(sleep.delays)

    async def test_same_rng_seed_gives_the_same_delays(self) -> None:
        first, second = RecordingSleep(), RecordingSleep()
        for sleep in (first, second):
            with pytest.raises(TransientError):
                await _retrier(sleep).run(Flaky(10, TransientError()))
        assert first.delays == second.delays

    @pytest.mark.parametrize(
        "bad",
        [
            {"max_attempts": 0},
            {"base_delay_s": -1.0},
            {"max_delay_s": float("inf")},
            {"base_delay_s": 1.0, "max_delay_s": 0.5},
        ],
    )
    def test_nonsense_policies_are_refused(self, bad: dict[str, float]) -> None:
        settings = {"max_attempts": 2, "base_delay_s": 0.1, "max_delay_s": 1.0, **bad}
        with pytest.raises(ValueError, match="retry"):
            Retrier(
                rng=random.Random(0),  # noqa: S311 - jitter, not security
                sleep=RecordingSleep(),
                **settings,  # type: ignore[arg-type]
            )


def test_asyncpg_internal_state_error_after_a_dropped_connection_is_transient() -> None:
    """Found by chaos: this class derives directly from Exception, so it is easy to miss."""
    typed = to_typed_error(asyncpg.InternalClientError("cannot switch to state 12"))
    assert isinstance(typed, DatabaseUnavailableError)
