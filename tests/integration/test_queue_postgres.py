"""PostgresTaskQueue against real Postgres: the contract suite, then what only a database can show.

Interleavings are forced, never hoped for. A test trigger makes every UPDATE of ``tasks`` wait on an
advisory lock the test holds, so an operation can be frozen mid-write with its row lock held. The
test then watches ``pg_stat_activity`` until the expected backends are really blocked.
"""

from __future__ import annotations

import asyncio
import json
import multiprocessing
import random
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

import asyncpg
import pytest

from contracts.helpers import (
    LEASE_S,
    LONG_LEASE_S,
    MAX_ATTEMPTS,
    RETRY_DELAY_S,
    WORKER_1,
    WORKER_2,
    ExpireLease,
    MakeDue,
    RunFixtures,
    chain_search,
    claim_draft,
    recon,
)
from contracts.queue_contract import TaskQueueContract
from integration.conftest import connect
from phalanx.core.errors import DatabaseUnavailableError, LeaseLostError, PermanentError
from phalanx.core.types import Lease, Run, RunId, TaskId, TaskStatus, WorkerId
from phalanx.db import Database, Retrier, open_database
from phalanx.queue.postgres import NEXT_ELIGIBLE_SQL, NEXT_LIVE_SQL, PostgresTaskQueue

POOL_MAX = 20
CONNECT_TIMEOUT_S = 5.0
COMMAND_TIMEOUT_S = 30.0
ACQUIRE_TIMEOUT_S = 30.0
CLOSE_TIMEOUT_S = 5.0
BLOCK_DEADLINE_S = 10.0
BURIALS = 5
ABANDONED_LEASE_S = 0.001
ERROR = "tool blew up"
GATE_KEY = 80_215
INSTALL_GATE = f"""
CREATE FUNCTION test_gate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared({GATE_KEY});
    RETURN NEW;
END;
$$;
CREATE TRIGGER tasks_test_gate BEFORE UPDATE ON tasks
    FOR EACH ROW EXECUTE FUNCTION test_gate();
"""
BLOCKED_BACKENDS = """
SELECT pid FROM pg_stat_activity
WHERE datname = current_database() AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()
"""
INSERT_RAW_CHAIN_SEARCH = """
INSERT INTO tasks (id, run_id, type, payload, max_attempts)
VALUES ($1, $2, 'chain_search', '{"kind": "chain_search"}', 3)
"""
INSERT_POISON = """
INSERT INTO tasks (id, run_id, type, payload, status, lease_owner, lease_expires_at,
                   lease_version, attempts, max_attempts, created_at)
SELECT 'poison-' || n, $1, 'recon', '{"kind": "recon", "zone": "z"}', 'leased', 'gone',
       now() - interval '1 hour', 1, 1, 1, now() - interval '1 day' + n * interval '1s'
FROM generate_series(1, $2::int) AS n
"""
INSERT_BULK = """
INSERT INTO tasks (id, run_id, type, payload, status, max_attempts, created_at)
SELECT 'bulk-' || n, CASE WHEN n % 2 = 0 THEN $1 ELSE $2 END,
       'recon', '{"kind": "recon", "zone": "z"}',
       CASE WHEN n % $4::int = 0 THEN 'pending' ELSE 'completed' END,
       3, now() - interval '1 day' + n * interval '1 ms'
FROM generate_series(1, $3::int) AS n
"""
FENCED_OPERATIONS = ("complete", "release", "fail", "fail_final", "heartbeat")


async def _no_wait(_: float) -> None:
    """Backoff is covered in test_db.py. Here it would only slow the suite."""


def _retrier(*, max_attempts: int = 4, sleep: Callable[[float], Awaitable[None]] = _no_wait) -> Any:
    return Retrier(
        max_attempts=max_attempts,
        base_delay_s=0.01,
        max_delay_s=0.1,
        rng=random.Random(0),  # noqa: S311 - jitter, not security
        sleep=sleep,
    )


def _queue(database: Any, *, retrier: Any = None) -> PostgresTaskQueue:
    return PostgresTaskQueue(database, retrier=retrier or _retrier(), max_burials_per_claim=BURIALS)


async def _open_database(dsn: str, *, max_size: int = POOL_MAX) -> Database:
    return await open_database(
        dsn,
        min_size=1,
        max_size=max_size,
        connect_timeout_s=CONNECT_TIMEOUT_S,
        command_timeout_s=COMMAND_TIMEOUT_S,
        acquire_timeout_s=ACQUIRE_TIMEOUT_S,
        close_timeout_s=CLOSE_TIMEOUT_S,
    )


class SqlRunStore:
    """Just enough of a run store to seed runs. The real one arrives with WP-C.4."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def create(self, run: Run) -> bool:
        tag = await self._conn.execute(
            "INSERT INTO runs (id, scenario, seed, budget_usd) VALUES ($1, $2, $3, $4)"
            " ON CONFLICT DO NOTHING",
            run.id,
            run.scenario,
            run.seed,
            run.budget_usd,
        )
        return tag == "INSERT 0 1"


class Backend:
    @pytest.fixture
    async def database(self, migrated_dsn: str) -> AsyncIterator[Database]:
        database = await _open_database(migrated_dsn)
        try:
            yield database
        finally:
            await database.close()

    @pytest.fixture
    def queue(self, database: Database) -> PostgresTaskQueue:
        return _queue(database)

    @pytest.fixture
    def run_store(self, conn: asyncpg.Connection) -> SqlRunStore:
        return SqlRunStore(conn)

    @pytest.fixture
    def expire_lease(self, conn: asyncpg.Connection) -> ExpireLease:
        async def expire(lease: Lease) -> None:
            await conn.execute(
                "UPDATE tasks SET lease_expires_at = now() - interval '1 second'"
                " WHERE id = $1 AND lease_version = $2",
                lease.task_id,
                lease.lease_version,
            )

        return expire

    @pytest.fixture
    def make_due(self, conn: asyncpg.Connection) -> MakeDue:
        async def due(task: TaskId) -> None:
            await conn.execute(
                "UPDATE tasks SET not_before = now() - interval '1 second' WHERE id = $1", task
            )

        return due


class TestPostgresQueue(Backend, TaskQueueContract):
    """Every sentence of the interface, against the real thing."""


@dataclass(frozen=True)
class Pg:
    """What most tests below need. ``conn`` is a direct connection for looking and locking."""

    queue: PostgresTaskQueue
    run_id: RunId
    conn: asyncpg.Connection
    expire: ExpireLease
    dsn: str

    async def row(self, task: TaskId) -> dict[str, Any]:
        row = await self.conn.fetchrow("SELECT * FROM tasks WHERE id = $1", task)
        assert row is not None
        return dict(row)

    async def claim(self, worker: WorkerId = WORKER_1) -> Any:
        return await self.queue.claim(self.run_id, worker, lease_duration_s=LEASE_S)


class PostgresTests(Backend, RunFixtures):
    """Backend fixtures and seeded runs for the tests below."""

    @pytest.fixture
    def pg(
        self,
        queue: PostgresTaskQueue,
        run_id: RunId,
        conn: asyncpg.Connection,
        expire_lease: ExpireLease,
        migrated_dsn: str,
    ) -> Pg:
        return Pg(queue, run_id, conn, expire_lease, migrated_dsn)


class Gate:
    """Freezes UPDATEs of ``tasks`` until opened, each one holding its row lock while it waits."""

    def __init__(self, conn: asyncpg.Connection) -> None:
        self._conn = conn

    async def close(self) -> None:
        await self._conn.execute("SELECT pg_advisory_lock($1::bigint)", GATE_KEY)

    async def open(self) -> None:
        await self._conn.execute("SELECT pg_advisory_unlock($1::bigint)", GATE_KEY)


@pytest.fixture
async def gate(conn: asyncpg.Connection) -> Gate:
    await conn.execute(INSTALL_GATE)
    return Gate(conn)


async def _until_blocked(conn: Any, count: int, *, not_pid: int | None = None) -> list[int]:
    """Poll by round trip until ``count`` backends wait on a lock. Each query yields to the loop."""
    async with asyncio.timeout(BLOCK_DEADLINE_S):
        while True:
            pids = [row["pid"] for row in await conn.fetch(BLOCKED_BACKENDS)]
            if len(pids) >= count and not_pid not in pids:
                return pids


async def _fenced(queue: PostgresTaskQueue, operation: str, lease: Lease) -> None:
    if operation == "complete":
        await queue.complete(lease)
    elif operation == "release":
        await queue.release(lease)
    elif operation == "fail":
        await queue.fail(lease, error=ERROR, retry_delay_s=0.0, retryable=True)
    elif operation == "fail_final":
        await queue.fail(lease, error=ERROR, retry_delay_s=0.0, retryable=False)
    else:
        await queue.heartbeat(lease, lease_duration_s=LEASE_S)


class TestZombie(PostgresTests):
    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_expired_holder_is_rejected_and_the_row_unchanged(
        self, pg: Pg, operation: str
    ) -> None:
        zombie = await claim_draft(pg.queue, recon(pg.run_id))
        await pg.expire(zombie.lease)
        assert await pg.claim(WORKER_2) is not None
        before = await pg.row(zombie.task.id)
        with pytest.raises(LeaseLostError):
            await _fenced(pg.queue, operation, zombie.lease)
        assert await pg.row(zombie.task.id) == before
        assert await pg.queue.dead_letters(pg.run_id) == ()


class TestFenceRace(PostgresTests):
    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_reclaim_first_rejects_the_waiting_write(
        self, pg: Pg, gate: Gate, operation: str
    ) -> None:
        """The claim holds the row, uncommitted. The zombie's write queues on it, then re-checks."""
        zombie = await claim_draft(pg.queue, recon(pg.run_id))
        await pg.expire(zombie.lease)
        await gate.close()
        claim = asyncio.create_task(pg.claim(WORKER_2))
        await _until_blocked(pg.conn, 1)
        write = asyncio.create_task(_fenced(pg.queue, operation, zombie.lease))
        await _until_blocked(pg.conn, 2)
        await gate.open()
        assert await claim is not None
        with pytest.raises(LeaseLostError):
            await write
        row = await pg.row(zombie.task.id)
        assert (row["status"], row["lease_version"], row["lease_owner"]) == ("leased", 2, WORKER_2)
        assert row["attempts"] == 2
        assert await pg.queue.dead_letters(pg.run_id) == ()

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_write_first_makes_the_claimer_skip_it(
        self, pg: Pg, gate: Gate, operation: str
    ) -> None:
        """The holder is mid-write with the row locked, so a claimer skips it without waiting."""
        holder = await claim_draft(pg.queue, recon(pg.run_id))
        await pg.expire(holder.lease)
        await gate.close()
        write = asyncio.create_task(_fenced(pg.queue, operation, holder.lease))
        await _until_blocked(pg.conn, 1)
        assert await pg.claim(WORKER_2) is None
        await gate.open()
        await write
        row = await pg.row(holder.task.id)
        assert row["lease_version"] == 1
        assert row["lease_owner"] == (WORKER_1 if operation == "heartbeat" else None)


def _abandons_every_fifth_on_its_first_attempt(claimed: Any) -> bool:
    index = int(claimed.task.payload.zone.removeprefix("zone-"))
    return index % 5 == 0 and claimed.lease.lease_version == 1


def _drainer(
    queue: PostgresTaskQueue,
    run_id: RunId,
    results: list[tuple[str, int, bool]],
    abandons: Callable[[Any], bool] | None = None,
) -> Any:
    """A worker that drains the run, recording every claim and whether its complete landed.

    An abandoned task is left to expire for real: its lease is cut short and never completed.
    """

    async def work(name: str) -> None:
        while True:
            claimed = await queue.claim(run_id, WorkerId(name), lease_duration_s=LONG_LEASE_S)
            if claimed is None:
                if (await queue.stats(run_id)).drained:
                    return
                continue
            if abandons is not None and abandons(claimed):
                results.append((claimed.task.id, claimed.lease.lease_version, False))
                await queue.heartbeat(claimed.lease, lease_duration_s=ABANDONED_LEASE_S)
                continue
            await queue.complete(claimed.lease)
            results.append((claimed.task.id, claimed.lease.lease_version, True))

    return work


def _assert_no_double_work(results: list[tuple[str, int, bool]], tasks: set[str]) -> None:
    claims = [(task, version) for task, version, _ in results]
    assert len(claims) == len(set(claims)), "a (task, lease_version) pair was claimed twice"
    completions = Counter(task for task, _, completed in results if completed)
    assert set(completions) == tasks
    assert set(completions.values()) == {1}


async def _enqueue_many(pg: Pg, count: int) -> set[str]:
    drafts = [recon(pg.run_id, f"zone-{n}") for n in range(count)]
    created = await asyncio.gather(
        *(pg.queue.enqueue(d, max_attempts=MAX_ATTEMPTS) for d in drafts)
    )
    assert all(created)
    return {draft.id for draft in drafts}


class TestConcurrency(PostgresTests):
    COROUTINES = 50
    TASKS = 500

    async def test_many_coroutines_over_a_real_pool_never_double_claim(self, pg: Pg) -> None:
        tasks = await _enqueue_many(pg, self.TASKS)
        results: list[tuple[str, int, bool]] = []
        work = _drainer(pg.queue, pg.run_id, results)
        await asyncio.gather(*(work(f"w{n}") for n in range(self.COROUTINES)))
        _assert_no_double_work(results, tasks)
        assert (await pg.queue.stats(pg.run_id)).completed == self.TASKS

    async def test_reclaim_churn_still_completes_each_task_exactly_once(self, pg: Pg) -> None:
        """Workers abandon tasks at their first attempt, and those leases really expire."""
        tasks = await _enqueue_many(pg, self.TASKS)
        results: list[tuple[str, int, bool]] = []
        work = _drainer(pg.queue, pg.run_id, results, _abandons_every_fifth_on_its_first_attempt)
        await asyncio.gather(*(work(f"w{n}") for n in range(self.COROUTINES)))
        _assert_no_double_work(results, tasks)
        assert sum(1 for _, version, _done in results if version == 2) == self.TASKS // 5

    async def test_separate_processes_never_double_claim(self, pg: Pg) -> None:
        tasks = await _enqueue_many(pg, PROCESS_TASKS)
        per_process = await asyncio.to_thread(_run_processes, pg.dsn, pg.run_id)
        assert len(per_process) == PROCESSES
        assert all(per_process), "every process must have won some work, or nothing contended"
        results = [(t, v, True) for batch in per_process for t, v in batch]
        _assert_no_double_work(results, tasks)
        assert (await pg.queue.stats(pg.run_id)).completed == PROCESS_TASKS


PROCESSES = 4
PROCESS_TASKS = 800
PROCESS_COROUTINES = 8
PROCESS_POOL_MAX = 5
PROCESS_DEADLINE_S = 120.0


async def _drain_in_process(dsn: str, run_id: RunId, name: str) -> list[tuple[str, int]]:
    database = await _open_database(dsn, max_size=PROCESS_POOL_MAX)
    try:
        results: list[tuple[str, int, bool]] = []
        work = _drainer(_queue(database), run_id, results)
        await asyncio.gather(*(work(f"{name}-{n}") for n in range(PROCESS_COROUTINES)))
        return [(task, version) for task, version, _ in results]
    finally:
        await database.close()


def _process_main(dsn: str, run_id: RunId, name: str, barrier: Any, out: Any) -> None:
    """Separate process, separate pool. The barrier lines them all up so they truly contend."""
    barrier.wait(PROCESS_DEADLINE_S)
    out.put(json.dumps(asyncio.run(_drain_in_process(dsn, run_id, name))))


def _run_processes(dsn: str, run_id: RunId) -> list[list[list[Any]]]:
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(PROCESSES)
    out = context.Queue()
    processes = [
        context.Process(target=_process_main, args=(dsn, run_id, f"p{n}", barrier, out))
        for n in range(PROCESSES)
    ]
    for process in processes:
        process.start()
    try:
        return [json.loads(out.get(timeout=PROCESS_DEADLINE_S)) for _ in processes]
    finally:
        for process in processes:
            process.join(timeout=CLOSE_TIMEOUT_S)
            process.terminate()


class TestCoalescing(PostgresTests):
    ENQUEUERS = 200
    RELEASERS = 20

    async def test_many_concurrent_enqueues_leave_exactly_one_pending(self, pg: Pg) -> None:
        results = await asyncio.gather(
            *(
                pg.queue.enqueue(chain_search(pg.run_id, str(n)), max_attempts=MAX_ATTEMPTS)
                for n in range(self.ENQUEUERS)
            )
        )
        assert sum(results) == 1
        assert await pg.conn.fetchval("SELECT count(*) FROM tasks") == 1

    @asynccontextmanager
    async def _uncommitted_rival(self, pg: Pg) -> AsyncIterator[Any]:
        """A pending chain search no query can see yet, though it holds the index slot."""
        rival = await connect(pg.dsn)
        try:
            transaction = rival.transaction()
            await transaction.start()
            await rival.execute(INSERT_RAW_CHAIN_SEARCH, "rival", pg.run_id)
            yield transaction
        finally:
            await rival.close(timeout=CLOSE_TIMEOUT_S)

    @pytest.mark.parametrize("operation", ["release", "fail"])
    @pytest.mark.parametrize(
        ("outcome", "status"),
        [("commit", TaskStatus.SUPERSEDED), ("rollback", TaskStatus.PENDING)],
    )
    async def test_returning_behind_an_uncommitted_rival_waits_for_its_outcome(
        self, pg: Pg, operation: str, outcome: str, status: TaskStatus
    ) -> None:
        """The check-then-write race, forced: this write must wait, then obey the rival's fate."""
        claimed = await claim_draft(pg.queue, chain_search(pg.run_id, "a"))
        async with self._uncommitted_rival(pg) as transaction:
            write = asyncio.create_task(_fenced(pg.queue, operation, claimed.lease))
            await _until_blocked(pg.conn, 1)
            await getattr(transaction, outcome)()
            await write
        task = await pg.queue.get(claimed.task.id)
        assert task.status is status
        assert task.attempts == (0 if operation == "release" else 1)
        assert task.last_error == (ERROR if operation == "fail" else None)
        assert await pg.queue.dead_letters(pg.run_id) == ()

    @pytest.mark.parametrize("enqueuers", [0, RELEASERS])
    async def test_concurrent_releases_and_enqueues_leave_one_pending(
        self, pg: Pg, enqueuers: int
    ) -> None:
        leases = [
            (await claim_draft(pg.queue, chain_search(pg.run_id, f"held-{n}"))).lease
            for n in range(self.RELEASERS)
        ]
        await asyncio.gather(
            *(pg.queue.release(lease) for lease in leases),
            *(
                pg.queue.enqueue(chain_search(pg.run_id, f"new-{n}"), max_attempts=MAX_ATTEMPTS)
                for n in range(enqueuers)
            ),
        )
        stats = await pg.queue.stats(pg.run_id)
        assert stats.pending == 1
        assert stats.superseded >= self.RELEASERS - 1

    async def test_expired_chain_search_is_claimed_past_a_pending_one(self, pg: Pg) -> None:
        """It never passes through pending, so the one-pending index cannot get in the way."""
        first = await claim_draft(pg.queue, chain_search(pg.run_id, "a"))
        await pg.queue.enqueue(chain_search(pg.run_id, "b"), max_attempts=MAX_ATTEMPTS)
        await pg.expire(first.lease)
        reclaimed = await pg.claim(WORKER_2)
        assert reclaimed is not None
        assert (reclaimed.task.id, reclaimed.lease.lease_version) == (first.task.id, 2)
        assert (await pg.queue.stats(pg.run_id)).pending == 1


class TestPoison(PostgresTests):
    async def test_more_poison_than_the_budget_cannot_hide_claimable_work(self, pg: Pg) -> None:
        await pg.conn.execute(INSERT_POISON, pg.run_id, BURIALS * 3)
        live = recon(pg.run_id, "live")
        await pg.queue.enqueue(live, max_attempts=MAX_ATTEMPTS)
        claimed = await pg.claim()
        assert claimed is not None
        assert (claimed.task.id, claimed.task.attempts) == (live.id, 1)
        assert (await pg.queue.stats(pg.run_id)).dead == BURIALS

    async def test_repeated_claims_bury_every_poison_task_in_bounded_batches(self, pg: Pg) -> None:
        total = BURIALS * 3 + 1
        await pg.conn.execute(INSERT_POISON, pg.run_id, total)
        dead_after_each = []
        for _ in range(4):
            assert await pg.claim() is None
            dead_after_each.append((await pg.queue.stats(pg.run_id)).dead)
        assert dead_after_each == [BURIALS, BURIALS * 2, BURIALS * 3, total]
        assert (await pg.queue.stats(pg.run_id)).drained
        assert len(await pg.queue.dead_letters(pg.run_id)) == total

    async def test_pending_task_with_no_attempts_left_is_buried(self, pg: Pg) -> None:
        """Claiming it would break the attempts check and wedge every claimer behind it."""
        stuck, live = recon(pg.run_id, "stuck"), recon(pg.run_id, "live")
        await pg.queue.enqueue(stuck, max_attempts=2)
        await pg.queue.enqueue(live, max_attempts=MAX_ATTEMPTS)
        await pg.conn.execute("UPDATE tasks SET attempts = 2 WHERE id = $1", stuck.id)
        claimed = await pg.claim()
        assert claimed is not None
        assert claimed.task.id == live.id
        assert (await pg.queue.get(stuck.id)).status is TaskStatus.DEAD
        dead = await pg.queue.dead_letters(pg.run_id)
        assert [(d.task_id, d.attempts) for d in dead] == [(stuck.id, 2)]
        assert dead[0].reason

    async def test_concurrent_claimers_bury_each_poison_task_once(self, pg: Pg) -> None:
        total = BURIALS * 10
        await pg.conn.execute(INSERT_POISON, pg.run_id, total)
        await asyncio.gather(*(pg.claim() for _ in range(30)))
        while (await pg.queue.stats(pg.run_id)).leased:
            await pg.claim()
        dead = await pg.queue.dead_letters(pg.run_id)
        assert len({d.task_id for d in dead}) == len(dead) == total


class TestTimeAndInput(PostgresTests):
    async def test_expiry_and_delay_are_measured_from_database_time(self, pg: Pg) -> None:
        claimed = await claim_draft(pg.queue, recon(pg.run_id))
        task = claimed.task.id
        sql = "SELECT extract(epoch FROM {} - now()) FROM tasks WHERE id = $1"
        assert 0 < await pg.conn.fetchval(sql.format("lease_expires_at"), task) <= LEASE_S
        await pg.queue.fail(claimed.lease, error=ERROR, retry_delay_s=RETRY_DELAY_S, retryable=True)
        assert 0 < await pg.conn.fetchval(sql.format("not_before"), task) <= RETRY_DELAY_S

    @pytest.mark.parametrize("bad", [-1.0, float("nan"), float("inf")])
    async def test_nonsense_durations_are_refused(self, pg: Pg, bad: float) -> None:
        with pytest.raises(PermanentError):
            await pg.queue.claim(pg.run_id, WORKER_1, lease_duration_s=bad)
        claimed = await claim_draft(pg.queue, recon(pg.run_id))
        with pytest.raises(PermanentError):
            await pg.queue.heartbeat(claimed.lease, lease_duration_s=bad)
        with pytest.raises(PermanentError):
            await pg.queue.fail(claimed.lease, error=ERROR, retry_delay_s=bad, retryable=True)
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.LEASED

    @pytest.mark.parametrize("error", ["nul \x00 byte", "lone \ud800 surrogate"])
    @pytest.mark.parametrize("retryable", [True, False])
    async def test_unstorable_error_text_does_not_strand_the_task(
        self, pg: Pg, error: str, retryable: bool
    ) -> None:
        claimed = await claim_draft(pg.queue, recon(pg.run_id))
        await pg.queue.fail(claimed.lease, error=error, retry_delay_s=0.0, retryable=retryable)
        task = await pg.queue.get(claimed.task.id)
        assert task.status is (TaskStatus.PENDING if retryable else TaskStatus.DEAD)
        assert task.last_error


class FaultyDatabase:
    """Loses the connection around a statement or commit, as a real outage can.

    ``lose_ack`` lets the work land and then reports a dropped connection, which is the case a
    retry can hide. ``drop_before`` fails first with nothing written.
    """

    def __init__(self, real: Database) -> None:
        self._real = real
        self.lose_ack = 0
        self.drop_before = 0
        self.queue = _queue(self)

    @asynccontextmanager
    async def _around(self, opened: Any) -> AsyncIterator[Any]:
        if self.drop_before > 0:
            self.drop_before -= 1
            raise DatabaseUnavailableError("connection dropped before the statement")
        async with opened as conn:
            yield conn
        if self.lose_ack > 0:
            self.lose_ack -= 1
            raise DatabaseUnavailableError("connection dropped before the acknowledgement")

    def connection(self) -> Any:
        return self._around(self._real.connection())

    def transaction(self) -> Any:
        return self._around(self._real.transaction())


class TestLostAcknowledgement(PostgresTests):
    @pytest.fixture
    def faulty(self, database: Database) -> FaultyDatabase:
        return FaultyDatabase(database)

    @pytest.mark.parametrize(
        ("operation", "status", "attempts", "dead"),
        [
            ("complete", TaskStatus.COMPLETED, 1, 0),
            ("release", TaskStatus.PENDING, 0, 0),
            ("fail", TaskStatus.PENDING, 1, 0),
            ("fail_final", TaskStatus.DEAD, 1, 1),
            ("heartbeat", TaskStatus.LEASED, 1, 0),
        ],
    )
    async def test_write_that_landed_is_success_not_lease_lost_and_applies_once(
        self,
        pg: Pg,
        faulty: FaultyDatabase,
        operation: str,
        status: TaskStatus,
        attempts: int,
        dead: int,
    ) -> None:
        claimed = await claim_draft(faulty.queue, recon(pg.run_id))
        faulty.lose_ack = 1
        await _fenced(faulty.queue, operation, claimed.lease)
        task = await faulty.queue.get(claimed.task.id)
        assert (task.status, task.attempts) == (status, attempts)
        assert len(await faulty.queue.dead_letters(pg.run_id)) == dead

    async def test_superseding_release_that_landed(self, pg: Pg, faulty: FaultyDatabase) -> None:
        claimed = await claim_draft(faulty.queue, chain_search(pg.run_id, "a"))
        await faulty.queue.enqueue(chain_search(pg.run_id, "b"), max_attempts=MAX_ATTEMPTS)
        faulty.lose_ack = 1
        await faulty.queue.release(claimed.lease)
        assert (await faulty.queue.get(claimed.task.id)).status is TaskStatus.SUPERSEDED

    async def test_enqueue_that_landed_leaves_one_row(self, pg: Pg, faulty: FaultyDatabase) -> None:
        """The price of the retry: the caller sees False for a row its first attempt created."""
        faulty.lose_ack = 1
        assert await faulty.queue.enqueue(recon(pg.run_id), max_attempts=MAX_ATTEMPTS) is False
        assert (await faulty.queue.stats(pg.run_id)).pending == 1

    async def test_claim_that_landed_orphans_a_lease(self, pg: Pg, faulty: FaultyDatabase) -> None:
        draft, other = recon(pg.run_id, "first"), recon(pg.run_id, "second")
        await faulty.queue.enqueue(draft, max_attempts=MAX_ATTEMPTS)
        await faulty.queue.enqueue(other, max_attempts=MAX_ATTEMPTS)
        faulty.lose_ack = 1
        claimed = await faulty.queue.claim(pg.run_id, WORKER_1, lease_duration_s=LEASE_S)
        assert claimed is not None
        assert claimed.task.id == other.id
        orphan = await faulty.queue.get(draft.id)
        assert (orphan.status, orphan.attempts) == (TaskStatus.LEASED, 1)
        await pg.conn.execute(
            "UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
            draft.id,
        )
        reclaimed = await faulty.queue.claim(pg.run_id, WORKER_2, lease_duration_s=LEASE_S)
        assert reclaimed is not None
        assert (reclaimed.task.id, reclaimed.task.lease_version) == (draft.id, 2)

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_write_that_never_landed_is_retried(
        self, pg: Pg, faulty: FaultyDatabase, operation: str
    ) -> None:
        claimed = await claim_draft(faulty.queue, recon(pg.run_id))
        faulty.drop_before = 1
        await _fenced(faulty.queue, operation, claimed.lease)
        task = await faulty.queue.get(claimed.task.id)
        assert (task.status is TaskStatus.LEASED) == (operation == "heartbeat")

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_lost_write_then_reclaim_is_lease_lost(
        self, pg: Pg, faulty: FaultyDatabase, operation: str
    ) -> None:
        """Ambiguity must not turn a genuinely lost lease into success."""
        claimed = await claim_draft(pg.queue, recon(pg.run_id))

        async def reclaim_during_backoff(_: float) -> None:
            await pg.expire(claimed.lease)
            assert await pg.claim(WORKER_2) is not None

        retrying = _queue(faulty, retrier=_retrier(sleep=reclaim_during_backoff, max_attempts=2))
        faulty.drop_before = 1
        with pytest.raises(LeaseLostError):
            await _fenced(retrying, operation, claimed.lease)
        task = await pg.queue.get(claimed.task.id)
        assert (task.lease_version, task.lease_owner) == (2, WORKER_2)

    async def test_landed_release_then_reclaim_is_lease_lost(
        self, pg: Pg, faulty: FaultyDatabase
    ) -> None:
        """Someone else owns it now, so dropping the task is the right outcome either way."""
        claimed = await claim_draft(pg.queue, recon(pg.run_id))

        async def reclaim_during_backoff(_: float) -> None:
            assert await pg.claim(WORKER_2) is not None

        retrying = _queue(faulty, retrier=_retrier(sleep=reclaim_during_backoff, max_attempts=2))
        faulty.lose_ack = 1
        with pytest.raises(LeaseLostError):
            await retrying.release(claimed.lease)

        with pytest.raises(LeaseLostError):
            await faulty.queue.complete(claimed.lease)


class TestDroppedConnection(PostgresTests):
    """A real backend killed mid-statement by pg_terminate_backend, retries off to see the type."""

    @pytest.fixture
    def single_try(self, database: Database) -> PostgresTaskQueue:
        return _queue(database, retrier=_retrier(max_attempts=1))

    async def _kill_blocked_backend(self, conn: asyncpg.Connection) -> int:
        pids = await _until_blocked(conn, 1)
        assert await conn.fetchval("SELECT pg_terminate_backend($1)", pids[0])
        return pids[0]

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_fenced_write_surfaces_typed_and_the_pool_recovers(
        self, pg: Pg, single_try: PostgresTaskQueue, gate: Gate, operation: str
    ) -> None:
        claimed = await claim_draft(single_try, recon(pg.run_id))
        before = await pg.row(claimed.task.id)
        await gate.close()
        write = asyncio.create_task(_fenced(single_try, operation, claimed.lease))
        await self._kill_blocked_backend(pg.conn)
        with pytest.raises(DatabaseUnavailableError):
            await write
        await gate.open()
        assert await pg.row(claimed.task.id) == before
        await single_try.complete(claimed.lease)
        assert (await single_try.get(claimed.task.id)).status is TaskStatus.COMPLETED

    async def test_claim_transaction_surfaces_typed_and_rolls_back(
        self, pg: Pg, single_try: PostgresTaskQueue, gate: Gate
    ) -> None:
        draft = recon(pg.run_id)
        await single_try.enqueue(draft, max_attempts=MAX_ATTEMPTS)
        await gate.close()
        claim = asyncio.create_task(single_try.claim(pg.run_id, WORKER_1, lease_duration_s=LEASE_S))
        await self._kill_blocked_backend(pg.conn)
        with pytest.raises(DatabaseUnavailableError):
            await claim
        await gate.open()
        task = await single_try.get(draft.id)
        assert (task.status, task.lease_version, task.attempts) == (TaskStatus.PENDING, 0, 0)
        recovered = await single_try.claim(pg.run_id, WORKER_1, lease_duration_s=LEASE_S)
        assert recovered is not None
        assert recovered.lease.lease_version == 1

    async def test_killed_complete_retries_on_a_new_connection(self, pg: Pg, gate: Gate) -> None:
        claimed = await claim_draft(pg.queue, recon(pg.run_id))
        await gate.close()
        write = asyncio.create_task(pg.queue.complete(claimed.lease))
        killed = await self._kill_blocked_backend(pg.conn)
        await _until_blocked(pg.conn, 1, not_pid=killed)  # the retry, on a new backend, waits too
        await gate.open()
        await write
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED


class TestClaimPlan(PostgresTests):
    ROWS = 20_000
    PENDING_EVERY = 50

    @pytest.mark.parametrize("sql", [NEXT_ELIGIBLE_SQL, NEXT_LIVE_SQL])
    @pytest.mark.parametrize("mode", ["force_custom_plan", "force_generic_plan"])
    async def test_claim_walks_the_partial_index_unsorted(
        self, pg: Pg, other_run_id: RunId, sql: str, mode: str
    ) -> None:
        await pg.conn.execute(INSERT_BULK, pg.run_id, other_run_id, self.ROWS, self.PENDING_EVERY)
        await pg.conn.execute("ANALYZE tasks")
        await pg.conn.execute(f"SET plan_cache_mode = {mode}")
        plan = await pg.conn.fetchval(f"EXPLAIN (FORMAT JSON) {sql}", pg.run_id)
        assert '"Index Name": "tasks_claimable"' in plan
        assert "tasks_run_status" not in plan
        assert '"Node Type": "Sort"' not in plan
        assert '"Node Type": "LockRows"' in plan
