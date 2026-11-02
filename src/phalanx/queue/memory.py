"""An in-memory ``TaskQueue`` with the same leases and fencing as the database, for tests."""

from __future__ import annotations

import math
from collections import Counter
from datetime import datetime, timedelta

from phalanx.core.errors import NotFoundError, PermanentError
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
from phalanx.queue.interface import QueueStats, TaskQueue
from phalanx.uow.memory import (
    MemoryState,
    bury_task,
    check_task_draft,
    fenced_task,
    finish_task,
    insert_task,
    replace_task,
    return_task,
)

EXPIRED_REASON = "lease expired with no attempts left"
UNSPECIFIED_REASON = "failed with no error message"


def _require_seconds(name: str, value: float, *, minimum_exclusive: bool) -> None:
    """Refuse NaN, infinity, or a negative, as the database-backed queue does."""
    in_range = value > 0 if minimum_exclusive else value >= 0
    if not (math.isfinite(value) and in_range):
        raise PermanentError(f"{name} out of range: {value}")


def _lease_expired(task: Task, now: datetime) -> bool:
    return (
        task.status is TaskStatus.LEASED
        and task.lease_expires_at is not None
        and task.lease_expires_at <= now
    )


def _is_due(task: Task, now: datetime) -> bool:
    return task.status is TaskStatus.PENDING and (task.not_before is None or task.not_before <= now)


class MemoryTaskQueue(TaskQueue):
    """All time comes from the state's clock, as in production it comes from the database's."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def enqueue(self, draft: TaskDraft, *, max_attempts: int) -> bool:
        async with self._state.transaction():
            check_task_draft(self._state, draft, max_attempts)
            return insert_task(self._state, draft, max_attempts)

    async def claim(
        self, run_id: RunId, worker_id: WorkerId, *, lease_duration_s: float
    ) -> ClaimedTask | None:
        _require_seconds("lease_duration_s", lease_duration_s, minimum_exclusive=True)
        async with self._state.transaction():
            now = self._state.clock()
            for task in tuple(self._state.tasks.values()):
                if task.run_id != run_id:
                    continue
                expired = _lease_expired(task, now)
                if expired and task.attempts >= task.max_attempts:
                    bury_task(self._state, task, EXPIRED_REASON)
                elif expired or _is_due(task, now):
                    return self._lease(task, worker_id, now + timedelta(seconds=lease_duration_s))
            return None

    def _lease(self, task: Task, worker_id: WorkerId, expires_at: datetime) -> ClaimedTask:
        leased = replace_task(
            self._state,
            task,
            status=TaskStatus.LEASED,
            lease_owner=worker_id,
            lease_expires_at=expires_at,
            lease_version=task.lease_version + 1,
            attempts=task.attempts + 1,
        )
        lease = Lease(
            task_id=task.id,
            run_id=task.run_id,
            worker_id=worker_id,
            lease_version=leased.lease_version,
            expires_at=expires_at,
        )
        return ClaimedTask(task=leased, lease=lease)

    async def heartbeat(self, lease: Lease, *, lease_duration_s: float) -> Lease:
        _require_seconds("lease_duration_s", lease_duration_s, minimum_exclusive=True)
        async with self._state.transaction():
            task = fenced_task(self._state, lease)
            expires_at = self._state.clock() + timedelta(seconds=lease_duration_s)
            replace_task(self._state, task, lease_expires_at=expires_at)
            return lease.model_copy(update={"expires_at": expires_at})

    async def complete(self, lease: Lease) -> None:
        async with self._state.transaction():
            task = fenced_task(self._state, lease)
            finish_task(self._state, task, TaskStatus.COMPLETED)

    async def release(self, lease: Lease) -> None:
        async with self._state.transaction():
            task = fenced_task(self._state, lease)
            return_task(self._state, task, attempts=task.attempts - 1, not_before=None)

    async def fail(
        self, lease: Lease, *, error: str, retry_delay_s: float, retryable: bool
    ) -> None:
        _require_seconds("retry_delay_s", retry_delay_s, minimum_exclusive=False)
        async with self._state.transaction():
            task = fenced_task(self._state, lease)
            if retryable and task.attempts < task.max_attempts:
                not_before = self._state.clock() + timedelta(seconds=retry_delay_s)
                return_task(self._state, task, not_before=not_before, last_error=error)
            else:
                bury_task(self._state, task, error or UNSPECIFIED_REASON)

    async def get(self, task_id: TaskId) -> Task:
        async with self._state.transaction():
            task = self._state.tasks.get(task_id)
            if task is None:
                raise NotFoundError(f"task {task_id} does not exist")
            return task

    async def stats(self, run_id: RunId) -> QueueStats:
        async with self._state.transaction():
            counts = Counter(
                task.status for task in self._state.tasks.values() if task.run_id == run_id
            )
            return QueueStats(
                pending=counts[TaskStatus.PENDING],
                leased=counts[TaskStatus.LEASED],
                completed=counts[TaskStatus.COMPLETED],
                dead=counts[TaskStatus.DEAD],
                superseded=counts[TaskStatus.SUPERSEDED],
            )

    async def dead_letters(self, run_id: RunId) -> tuple[DeadLetter, ...]:
        async with self._state.transaction():
            return tuple(d for d in self._state.dead_letters.values() if d.run_id == run_id)
