"""The task queue contract: leases keep work alive, fencing tokens keep zombies out."""

from __future__ import annotations

from typing import Protocol

from phalanx.core.types import (
    ClaimedTask,
    DeadLetter,
    Frozen,
    Lease,
    RunId,
    Task,
    TaskDraft,
    TaskId,
    WorkerId,
)


class QueueStats(Frozen):
    """Task counts by status for one run, read from a single snapshot."""

    pending: int = 0
    leased: int = 0
    completed: int = 0
    dead: int = 0
    superseded: int = 0

    @property
    def drained(self) -> bool:
        """True when nothing is queued or in flight. An expired lease still counts as in flight."""
        return self.pending == 0 and self.leased == 0


class TaskQueue(Protocol):
    """A durable queue. All time comes from one clock, the store's, never from a worker's."""

    async def enqueue(self, draft: TaskDraft, *, max_attempts: int) -> bool:
        """Add a task, returning True if a new row was created.

        Idempotent: an existing ID is a no-op that returns False, whatever that task's status.
        Coalescing: if the draft is a chain search and the run already has one pending, this is
        a no-op that returns False. That index-enforced rule holds under concurrent callers.
        """
        ...

    async def claim(
        self, run_id: RunId, worker_id: WorkerId, *, lease_duration_s: float
    ) -> ClaimedTask | None:
        """Atomically lease the oldest eligible task, or return None if none is eligible.

        Eligible means pending with ``not_before`` passed, or leased with an expired lease.
        Concurrent claimers never receive the same task and do not block one another.

        Each claim increments ``lease_version`` and ``attempts`` in one statement, so the previous
        holder is fenced from that moment. An expired task with no attempts left is moved to the
        dead letters in the same transaction instead of being returned.
        """
        ...

    async def heartbeat(self, lease: Lease, *, lease_duration_s: float) -> Lease:
        """Extend a lease from now, returning the new lease.

        A lease that has expired but has not been reclaimed can still be extended, because nobody
        else owns the task yet. Raises ``LeaseLostError`` if the fencing token is stale or the task
        is finished. Nothing changes in that case.
        """
        ...

    async def complete(self, lease: Lease) -> None:
        """Mark a task with no results completed. Tasks with results use ``UnitOfWork.commit``.

        Applied only if ``lease_version`` still matches and the task is leased. Otherwise raises
        ``LeaseLostError`` and changes nothing.
        """
        ...

    async def release(self, lease: Lease) -> None:
        """Hand a task back without penalty, for graceful shutdown.

        The task returns to pending and the attempt is refunded. Fenced like ``complete``. A chain
        search that cannot return because another is pending becomes superseded, which is safe
        because the pending search will read a newer graph.
        """
        ...

    async def fail(
        self, lease: Lease, *, error: str, retry_delay_s: float, retryable: bool
    ) -> None:
        """Record a failed attempt. Fenced like ``complete``.

        If ``retryable`` and attempts remain, the task returns to pending, not claimable until the
        delay passes. A chain search that cannot return becomes superseded, as in ``release``.
        Otherwise the task goes to dead letters in one transaction with its status change.
        """
        ...

    async def get(self, task_id: TaskId) -> Task:
        """Read a task. Raises ``NotFoundError`` if it does not exist."""
        ...

    async def stats(self, run_id: RunId) -> QueueStats:
        """Count tasks by status from one consistent snapshot."""
        ...

    async def dead_letters(self, run_id: RunId) -> tuple[DeadLetter, ...]:
        """Every task the run gave up on, oldest first."""
        ...
