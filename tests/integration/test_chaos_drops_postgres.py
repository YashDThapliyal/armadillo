"""Connection drops aim at backends doing something, and a write has to be among them."""

from __future__ import annotations

import asyncio
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import asyncpg
import pytest

from integration.conftest import connect
from integration.test_uow_postgres import make_retrier
from phalanx.agents.roles import recon_draft
from phalanx.chaos.harness import ChaosDeadlineError, DropRecord, QueryClass, _Injector
from phalanx.core.types import Run, RunId, WorkerId
from phalanx.db import Database, open_database
from phalanx.orchestrator.postgres import PostgresRunStore
from phalanx.queue.postgres import NEXT_ELIGIBLE_SQL, PostgresTaskQueue

pytestmark = pytest.mark.integration

RUN = RunId("run-drops")
SEED = 41
LEASE_S = 60.0
WAIT_S = 30.0
POLL_S = 0.01
CLOSE_S = 5.0
DROP_WAIT_S = 30.0


class RecordedEvents:
    def __init__(self) -> None:
        self.appended: list[Any] = []

    async def append(self, draft: Any) -> None:
        self.appended.append(draft)


@dataclass
class Bench:
    injector: _Injector
    dsn: str
    events: RecordedEvents
    monitor: asyncpg.Connection
    opened: list[asyncpg.Connection]

    async def backend(self) -> tuple[asyncpg.Connection, int]:
        conn = await connect(self.dsn)
        self.opened.append(conn)
        return conn, conn.get_server_pid()

    async def backend_in_a_write(self) -> tuple[asyncpg.Connection, int]:
        conn, pid = await self.backend()
        await conn.transaction().start()
        await conn.execute("UPDATE tasks SET updated_at = now()")
        return conn, pid

    async def backend_in_a_read(self) -> tuple[asyncpg.Connection, int]:
        conn, pid = await self.backend()
        await conn.transaction().start()
        await conn.fetchval("SELECT count(*) FROM tasks")
        return conn, pid

    async def alive(self, pid: int) -> bool:
        found = "SELECT count(*) FROM pg_stat_activity WHERE pid = $1"
        return await self.monitor.fetchval(found, pid) == 1


def _injector(
    monitor: asyncpg.Connection, events: RecordedEvents, name: str, *, drop_wait_s: float
) -> _Injector:
    return _Injector(
        swarm=None,  # type: ignore[arg-type] - a drop never touches the processes
        monitor=monitor,
        events=events,  # type: ignore[arg-type] - only append is called
        run_id=RUN,
        database=name,
        event_backend=monitor.get_server_pid(),
        worker_prefix=(),
        rng=random.Random(SEED),  # noqa: S311 - not security
        seed=SEED,
        drop_wait_s=drop_wait_s,
    )


@pytest.fixture
async def database(migrated_dsn: str) -> AsyncIterator[Database]:
    opened = await open_database(
        migrated_dsn,
        min_size=0,
        max_size=2,
        connect_timeout_s=CLOSE_S,
        command_timeout_s=WAIT_S,
        acquire_timeout_s=WAIT_S,
        close_timeout_s=CLOSE_S,
    )
    try:
        yield opened
    finally:
        await opened.close()


@pytest.fixture
async def bench(
    migrated_dsn: str, conn: asyncpg.Connection, database: Database
) -> AsyncIterator[Bench]:
    """One task in flight, as a drop waits for."""
    retrier = make_retrier()
    await PostgresRunStore(database, retrier=retrier).create(
        Run(id=RUN, scenario="minimal", seed=SEED, budget_usd=1.0)
    )
    queue = PostgresTaskQueue(database, retrier=retrier, max_burials_per_claim=5)
    await queue.enqueue(recon_draft(RUN, "dmz"), max_attempts=3)
    assert await queue.claim(RUN, WorkerId("host-1-abc"), lease_duration_s=LEASE_S) is not None
    name = await conn.fetchval("SELECT current_database()")
    events = RecordedEvents()
    made = Bench(
        _injector(conn, events, name, drop_wait_s=DROP_WAIT_S), migrated_dsn, events, conn, []
    )
    try:
        yield made
    finally:
        for opened in made.opened:
            opened.terminate()


async def _fire_until_it_lands(bench: Bench) -> DropRecord:
    async with asyncio.timeout(WAIT_S):
        while True:
            record = await bench.injector.fire_drop(0)
            if record is not None:
                return record
            await asyncio.sleep(POLL_S)


async def test_a_drop_ends_busy_backends_and_leaves_idle_ones_alone(bench: Bench) -> None:
    idle, idle_pid = await bench.backend()
    _writer, writer_pid = await bench.backend_in_a_write()
    _reader, reader_pid = await bench.backend_in_a_read()

    record = await _fire_until_it_lands(bench)

    assert idle_pid not in record.terminated_pids
    assert await idle.fetchval("SELECT 1") == 1
    seen = {(b.pid, b.state, b.query_class) for b in record.backends}
    assert (writer_pid, "idle in transaction", QueryClass.WRITE) in seen
    assert (reader_pid, "idle in transaction", QueryClass.READ) in seen


async def test_a_statement_running_right_now_counts_as_busy(bench: Bench) -> None:
    active, active_pid = await bench.backend()
    running = asyncio.create_task(active.execute("SELECT pg_sleep(60)"))
    await bench.backend_in_a_write()

    async def is_active() -> bool:
        state = "SELECT state FROM pg_stat_activity WHERE pid = $1"
        return await bench.monitor.fetchval(state, active_pid) == "active"

    async with asyncio.timeout(WAIT_S):
        while not await is_active():  # noqa: ASYNC110 - another connection's state
            await asyncio.sleep(POLL_S)

    record = await _fire_until_it_lands(bench)

    by_pid = {backend.pid: backend for backend in record.backends}
    assert by_pid[active_pid].state == "active"
    assert by_pid[active_pid].query_class is QueryClass.READ
    with pytest.raises((asyncpg.PostgresError, asyncpg.InterfaceError, OSError)):
        await running


async def test_a_lone_event_append_is_not_an_interrupted_write(bench: Bench) -> None:
    """The orchestrator appends on every poll. Hitting one of those would prove nothing."""
    logging, logging_pid = await bench.backend()
    gate = await connect(bench.dsn)
    hold = gate.transaction()
    await hold.start()
    await gate.execute("LOCK TABLE events IN SHARE MODE")
    bench.opened.append(gate)
    appending = asyncio.create_task(
        logging.execute(
            "INSERT INTO events (run_id, type, payload) VALUES ($1, 'budget_updated', '{}')", RUN
        )
    )

    async def is_blocked() -> bool:
        state = "SELECT wait_event_type FROM pg_stat_activity WHERE pid = $1"
        return await bench.monitor.fetchval(state, logging_pid) == "Lock"

    async with asyncio.timeout(WAIT_S):
        while not await is_blocked():  # noqa: ASYNC110 - another connection's state
            await asyncio.sleep(POLL_S)

    assert await bench.injector.fire_drop(0) is None, "a log append alone must not fire a drop"
    assert await bench.alive(logging_pid)
    await hold.rollback()
    await appending


async def test_an_event_append_holding_a_transaction_id_is_still_only_a_log_write(
    bench: Bench,
) -> None:
    """Once written it holds an ID, and a lone append cannot be told from the end of a commit."""
    logging, logging_pid = await bench.backend()
    await logging.transaction().start()
    await logging.execute(
        "INSERT INTO events (run_id, type, payload) VALUES ($1, 'budget_updated', '{}')", RUN
    )

    assert await bench.injector.fire_drop(0) is None
    assert await bench.alive(logging_pid)


@pytest.mark.parametrize(
    "statement",
    [
        pytest.param(NEXT_ELIGIBLE_SQL, id="a-claim-poll"),
        pytest.param("UPDATE tasks SET lease_expires_at = now()", id="a-heartbeat"),
        pytest.param("UPDATE tasks SET status = 'leased'", id="a-lease"),
    ],
)
async def test_lease_upkeep_is_not_an_interrupted_write(bench: Bench, statement: str) -> None:
    """Idle workers poll for claims all run long, so most moments would look like writes."""
    polling, polling_pid = await bench.backend()
    await polling.transaction().start()
    args = (RUN,) if "$1" in statement else ()
    await polling.execute(statement, *args)

    assert await bench.injector.fire_drop(0) is None
    assert await bench.alive(polling_pid)


async def test_a_result_being_committed_is_an_interrupted_write(bench: Bench) -> None:
    writer, writer_pid = await bench.backend()
    await writer.transaction().start()
    await writer.execute(
        "UPDATE tasks SET status = 'completed', lease_owner = NULL, lease_expires_at = NULL "
        "WHERE status = 'leased'"
    )

    record = await _fire_until_it_lands(bench)

    (hit,) = (backend for backend in record.backends if backend.pid == writer_pid)
    assert hit.query_class is QueryClass.WRITE


async def test_busy_readers_alone_do_not_fire_a_drop_and_nothing_is_terminated(
    bench: Bench,
) -> None:
    _reader, reader_pid = await bench.backend_in_a_read()

    assert await bench.injector.fire_drop(0) is None

    assert await bench.alive(reader_pid)
    assert bench.events.appended == []


async def test_a_drop_that_finds_nothing_by_its_deadline_fails_loudly_and_names_the_seed(
    conn: asyncpg.Connection, bench: Bench
) -> None:
    name = await conn.fetchval("SELECT current_database()")
    impatient = _injector(conn, RecordedEvents(), name, drop_wait_s=0.0)

    with pytest.raises(ChaosDeadlineError, match=f"seed {SEED}"):
        await impatient.fire_drop(0)
