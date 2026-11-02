"""The durable task queue: leases keep work alive, ``lease_version`` keeps zombies out.

Time: every timestamp is computed by SQL from the database's ``now()``. This module never reads a
clock, so skew between workers cannot expire a lease or release a delayed task early.

Fence: every write on behalf of a lease says ``id AND lease_version AND status = 'leased'``. Under
READ COMMITTED, a write that queued behind a concurrent claim's row lock re-evaluates that condition
against the committed row, so it sees the bumped version and matches nothing. Zero rows is
``LeaseLostError``, which also covers a forged lease on a task that does not exist.

A lost connection does not mean lost work: COMMIT can land and the acknowledgement vanish. Each
method's decision about that case, given ``DatabaseUnavailableError`` from the first attempt:

- ``get``, ``stats``, ``dead_letters``: reads. Retry.
- ``enqueue``: retry. The ID makes it idempotent, so the row exists exactly once. If the first
  attempt landed the caller sees False for a row it created, which the docstring's "no-op" allows
  and no state depends on.
- ``claim``: retry. If the first attempt landed, its lease was never seen by anyone, so that task
  sits orphaned until the lease expires and is reclaimed, exactly like a worker that died right
  after claiming. One attempt is used up. No task is ever held by two workers.
- ``heartbeat``: retry. Running twice just extends from a slightly later now(), and the fence still
  matches because a heartbeat does not change the version.
- ``complete``, ``release``, ``fail``: retry, then reconcile. A retried fenced write that landed the
  first time matches zero rows, which alone would report ``LeaseLostError`` for work that succeeded.
  Only after a lost connection, zero rows is checked against the row: this version with the status
  this method writes means the first attempt landed, since only this lease's holder can write it.
  A lease with no lost connection stays strictly fenced. A ``release`` or retryable ``fail`` that
  landed and was then reclaimed before the retry reports ``LeaseLostError``, which is still the
  right instruction: someone else owns the task, so drop it.

``SerializationConflictError`` means rolled back, so it is plainly retried.
"""

from __future__ import annotations

import json
import math
from collections.abc import Awaitable, Callable
from typing import Any

import asyncpg

from phalanx.core.errors import (
    DatabaseUnavailableError,
    LeaseLostError,
    NotFoundError,
    PermanentError,
)
from phalanx.core.types import (
    ClaimedTask,
    DeadLetter,
    Lease,
    RunId,
    Task,
    TaskDraft,
    TaskId,
    TaskStatus,
    WorkerId,
)
from phalanx.db import Database, DbConnection, Retrier
from phalanx.queue.interface import QueueStats, TaskQueue

EXPIRED_REASON = "lease expired with no attempts left"
EXHAUSTED_PENDING_REASON = "became due with no attempts left"
UNSPECIFIED_REASON = "failed with no error message"
_ONE_PENDING_INDEX = "tasks_one_pending_chain_search"
_COMPLETE_LANDED = frozenset({TaskStatus.COMPLETED})
_RELEASE_LANDED = frozenset({TaskStatus.PENDING, TaskStatus.SUPERSEDED})
_FAIL_LANDED = frozenset({TaskStatus.PENDING, TaskStatus.SUPERSEDED, TaskStatus.DEAD})

_ENQUEUE = """
INSERT INTO tasks (id, run_id, type, payload, max_attempts)
VALUES ($1, $2, $3, $4::jsonb, $5)
ON CONFLICT DO NOTHING
RETURNING id
"""

# Oldest eligible task, locked, skipping rows another transaction holds. run_id and the status list
# select the tasks_claimable index, whose order is the ORDER BY, so LIMIT stops at the first hit.
# CASE rather than OR on purpose: given an OR of statuses the planner builds a BitmapOr over
# tasks_run_status and a Sort, which reads every candidate row. EXPLAIN in the tests pins this.
NEXT_ELIGIBLE_SQL = """
SELECT id, status, attempts, max_attempts
FROM tasks
WHERE run_id = $1
  AND status IN ('pending', 'leased')
  AND CASE status
        WHEN 'pending' THEN not_before IS NULL OR not_before <= now()
        ELSE lease_expires_at <= now()
      END
ORDER BY created_at, id
LIMIT 1
FOR UPDATE SKIP LOCKED
"""

# The same search, ignoring tasks with no attempts left, for when the burial budget has run out.
NEXT_LIVE_SQL = """
SELECT id, status, attempts, max_attempts
FROM tasks
WHERE run_id = $1
  AND status IN ('pending', 'leased')
  AND CASE status
        WHEN 'pending' THEN not_before IS NULL OR not_before <= now()
        ELSE lease_expires_at <= now()
      END
  AND attempts < max_attempts
ORDER BY created_at, id
LIMIT 1
FOR UPDATE SKIP LOCKED
"""

# Works from pending and from an expired lease alike, so a reclaim never passes through pending and
# so can never collide with the one-pending-chain-search index.
_LEASE_LOCKED = """
UPDATE tasks
SET status = 'leased',
    lease_owner = $2,
    lease_expires_at = now() + make_interval(secs => $3),
    lease_version = lease_version + 1,
    attempts = attempts + 1,
    updated_at = now()
WHERE id = $1
RETURNING id, run_id, type, payload, status, lease_owner, lease_expires_at, lease_version,
          attempts, max_attempts, not_before, last_error, created_at
"""

_BURY_LOCKED = """
WITH buried AS (
    UPDATE tasks
    SET status = 'dead', lease_owner = NULL, lease_expires_at = NULL, last_error = $2,
        updated_at = now()
    WHERE id = $1
    RETURNING id, run_id, attempts
)
INSERT INTO dead_letters (task_id, run_id, attempts, reason)
SELECT id, run_id, attempts, $2 FROM buried
"""

_BURY_FENCED = """
WITH buried AS (
    UPDATE tasks
    SET status = 'dead', lease_owner = NULL, lease_expires_at = NULL, last_error = $3,
        updated_at = now()
    WHERE id = $1 AND lease_version = $2 AND status = 'leased'
    RETURNING id, run_id, attempts
)
INSERT INTO dead_letters (task_id, run_id, attempts, reason)
SELECT id, run_id, attempts, $3 FROM buried
RETURNING task_id
"""

_HEARTBEAT = """
UPDATE tasks
SET lease_expires_at = now() + make_interval(secs => $3), updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased'
RETURNING lease_expires_at
"""

_COMPLETE = """
UPDATE tasks
SET status = 'completed', lease_owner = NULL, lease_expires_at = NULL, updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased'
RETURNING id
"""

_RELEASE = """
UPDATE tasks
SET status = 'pending', attempts = attempts - 1, lease_owner = NULL, lease_expires_at = NULL,
    not_before = NULL, updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased'
RETURNING id
"""

_SUPERSEDE_RELEASED = """
UPDATE tasks
SET status = 'superseded', attempts = attempts - 1, lease_owner = NULL, lease_expires_at = NULL,
    not_before = NULL, updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased'
RETURNING id
"""

# Matches nothing once attempts have run out, which sends fail() on to the dead letters.
_RETRY_LATER = """
UPDATE tasks
SET status = 'pending', lease_owner = NULL, lease_expires_at = NULL,
    not_before = now() + make_interval(secs => $3), last_error = $4, updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased' AND attempts < max_attempts
RETURNING id
"""

_SUPERSEDE_FAILED = """
UPDATE tasks
SET status = 'superseded', lease_owner = NULL, lease_expires_at = NULL, not_before = NULL,
    last_error = $3, updated_at = now()
WHERE id = $1 AND lease_version = $2 AND status = 'leased'
RETURNING id
"""

_STATE_OF = "SELECT status, lease_version FROM tasks WHERE id = $1"

_GET = """
SELECT id, run_id, type, payload, status, lease_owner, lease_expires_at, lease_version,
       attempts, max_attempts, not_before, last_error, created_at
FROM tasks
WHERE id = $1
"""

_STATS = "SELECT status, count(*) AS tasks FROM tasks WHERE run_id = $1 GROUP BY status"

_DEAD_LETTERS = """
SELECT task_id, run_id, attempts, reason
FROM dead_letters
WHERE run_id = $1
ORDER BY created_at, task_id
"""


def _task_from_row(row: asyncpg.Record) -> Task:
    return Task.model_validate({**dict(row), "payload": json.loads(row["payload"])})


def _require_seconds(name: str, value: float, *, minimum_exclusive: bool) -> None:
    """Refuse NaN, infinity, or a negative: Postgres would store nonsense or raise obscurely."""
    in_range = value > 0 if minimum_exclusive else value >= 0
    if not (math.isfinite(value) and in_range):
        raise PermanentError(f"{name} out of range: {value}")


def _storable_text(text: str) -> str:
    """Make any error text fit a text column. A fail() that raised here would strand the task."""
    return text.replace("\x00", "�").encode("utf-8", "replace").decode("utf-8")


async def _lease_locked(
    conn: DbConnection, task_id: str, worker_id: WorkerId, lease_duration_s: float
) -> ClaimedTask:
    row = await conn.fetchrow(_LEASE_LOCKED, task_id, worker_id, lease_duration_s)
    if row is None:
        raise PermanentError(f"task {task_id} vanished while its row was locked")
    task = _task_from_row(row)
    lease = Lease(
        task_id=task.id,
        run_id=task.run_id,
        worker_id=worker_id,
        lease_version=task.lease_version,
        expires_at=row["lease_expires_at"],
    )
    return ClaimedTask(task=task, lease=lease)


class PostgresTaskQueue(TaskQueue):
    """Safe across processes: all coordination is in row locks, indexes, and the fencing token."""

    def __init__(self, database: Database, *, retrier: Retrier, max_burials_per_claim: int) -> None:
        if max_burials_per_claim < 1:
            raise ValueError("max_burials_per_claim must be at least 1")
        self._db = database
        self._retrier = retrier
        self._max_burials = max_burials_per_claim

    async def enqueue(self, draft: TaskDraft, *, max_attempts: int) -> bool:
        """No conflict target: both the primary key and the one-pending index mean "no-op"."""

        async def insert() -> bool:
            async with self._db.connection() as conn:
                created = await conn.fetchval(
                    _ENQUEUE,
                    draft.id,
                    draft.run_id,
                    draft.type.value,
                    draft.payload.model_dump_json(),
                    max_attempts,
                )
            return created is not None

        return await self._retrier.run(insert)

    async def claim(
        self, run_id: RunId, worker_id: WorkerId, *, lease_duration_s: float
    ) -> ClaimedTask | None:
        _require_seconds("lease_duration_s", lease_duration_s, minimum_exclusive=True)

        async def attempt() -> ClaimedTask | None:
            async with self._db.transaction() as conn:
                return await self._claim_in(conn, run_id, worker_id, lease_duration_s)

        return await self._retrier.run(attempt)

    async def _claim_in(
        self, conn: DbConnection, run_id: RunId, worker_id: WorkerId, lease_duration_s: float
    ) -> ClaimedTask | None:
        """Bury exhausted tasks as they come up, then lease the first task with attempts left.

        A pending task can be exhausted too, and leasing it would break the attempts check and wedge
        every claimer behind it, so both statuses are buried here. The budget keeps the transaction
        short whatever the backlog. Past it the search ignores exhausted tasks, so claimable work is
        still found, and later claims bury the rest.
        """
        for _ in range(self._max_burials):
            row = await conn.fetchrow(NEXT_ELIGIBLE_SQL, run_id)
            if row is None:
                return None
            if row["attempts"] < row["max_attempts"]:
                return await _lease_locked(conn, row["id"], worker_id, lease_duration_s)
            leased = row["status"] == TaskStatus.LEASED
            reason = EXPIRED_REASON if leased else EXHAUSTED_PENDING_REASON
            await conn.execute(_BURY_LOCKED, row["id"], reason)
        row = await conn.fetchrow(NEXT_LIVE_SQL, run_id)
        return (
            None
            if row is None
            else await _lease_locked(conn, row["id"], worker_id, lease_duration_s)
        )

    async def heartbeat(self, lease: Lease, *, lease_duration_s: float) -> Lease:
        _require_seconds("lease_duration_s", lease_duration_s, minimum_exclusive=True)

        async def extend() -> Lease:
            async with self._db.connection() as conn:
                expires_at = await conn.fetchval(
                    _HEARTBEAT, lease.task_id, lease.lease_version, lease_duration_s
                )
            if expires_at is None:
                raise LeaseLostError(lease.task_id, lease.lease_version)
            return lease.model_copy(update={"expires_at": expires_at})

        return await self._retrier.run(extend)

    async def complete(self, lease: Lease) -> None:
        async def write() -> bool:
            async with self._db.connection() as conn:
                return (
                    await conn.fetchval(_COMPLETE, lease.task_id, lease.lease_version) is not None
                )

        await self._write_fenced(lease, write, _COMPLETE_LANDED)

    async def release(self, lease: Lease) -> None:
        fence = (lease.task_id, lease.lease_version)

        async def write() -> bool:
            return await self._return_to_queue((_RELEASE, *fence), (_SUPERSEDE_RELEASED, *fence))

        await self._write_fenced(lease, write, _RELEASE_LANDED)

    async def fail(
        self, lease: Lease, *, error: str, retry_delay_s: float, retryable: bool
    ) -> None:
        _require_seconds("retry_delay_s", retry_delay_s, minimum_exclusive=False)
        text = _storable_text(error)
        fence = (lease.task_id, lease.lease_version)

        async def write() -> bool:
            if retryable and await self._return_to_queue(
                (_RETRY_LATER, *fence, retry_delay_s, text), (_SUPERSEDE_FAILED, *fence, text)
            ):
                return True
            async with self._db.connection() as conn:
                buried = await conn.fetchval(_BURY_FENCED, *fence, text or UNSPECIFIED_REASON)
            return buried is not None

        await self._write_fenced(lease, write, _FAIL_LANDED)

    async def _return_to_queue(self, requeue: tuple[Any, ...], supersede: tuple[Any, ...]) -> bool:
        """Try to go back to pending, and let the unique index decide whether a chain search may.

        A check first would race: a rival's uncommitted pending row is invisible to any query. The
        index sees it, and makes this UPDATE wait for that rival to commit or roll back. Each
        statement is its own transaction, so a violation leaves nothing to undo and no savepoint
        is needed. Both are fenced, so a reclaim in between still makes the second match zero rows.
        Returns whether a row was written.
        """
        async with self._db.connection() as conn:
            try:
                return await conn.fetchval(*requeue) is not None
            except asyncpg.UniqueViolationError as error:
                if error.constraint_name != _ONE_PENDING_INDEX:
                    raise
            return await conn.fetchval(*supersede) is not None

    async def _write_fenced(
        self, lease: Lease, write: Callable[[], Awaitable[bool]], landed: frozenset[TaskStatus]
    ) -> None:
        """Run a fenced write with retries. Zero rows is a lost lease, unless a lost connection
        means an earlier attempt of this same call may be what moved the row. See the module note.
        """
        connection_lost = False

        async def attempt() -> None:
            nonlocal connection_lost
            try:
                written = await write()
            except DatabaseUnavailableError:
                connection_lost = True
                raise
            if written or (connection_lost and await self._has_landed(lease, landed)):
                return
            raise LeaseLostError(lease.task_id, lease.lease_version)

        await self._retrier.run(attempt)

    async def _has_landed(self, lease: Lease, landed: frozenset[TaskStatus]) -> bool:
        """Whether the row shows this lease version in a landed status.

        Usually that is the holder's own write. Burial keeps the lease version and writes ``dead``,
        so for ``fail`` a claimer's burial of the expired task can look the same.
        """
        async with self._db.connection() as conn:
            row = await conn.fetchrow(_STATE_OF, lease.task_id)
        return (
            row is not None
            and row["lease_version"] == lease.lease_version
            and row["status"] in landed
        )

    async def get(self, task_id: TaskId) -> Task:
        async def read() -> asyncpg.Record | None:
            async with self._db.connection() as conn:
                return await conn.fetchrow(_GET, task_id)

        row = await self._retrier.run(read)
        if row is None:
            raise NotFoundError(f"task {task_id} does not exist")
        return _task_from_row(row)

    async def stats(self, run_id: RunId) -> QueueStats:
        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(_STATS, run_id)

        rows = await self._retrier.run(read)
        return QueueStats(**{row["status"]: row["tasks"] for row in rows})

    async def dead_letters(self, run_id: RunId) -> tuple[DeadLetter, ...]:
        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(_DEAD_LETTERS, run_id)

        rows = await self._retrier.run(read)
        return tuple(DeadLetter.model_validate(dict(row)) for row in rows)
