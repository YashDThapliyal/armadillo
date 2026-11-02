"""What every ``TaskQueue`` must do. Each test is one sentence of the interface's docstrings."""

from __future__ import annotations

import asyncio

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
from phalanx.core.errors import LeaseLostError, NotFoundError, PermanentError
from phalanx.core.types import ClaimedTask, Lease, RunId, TaskId, TaskStatus, WorkerId
from phalanx.queue.interface import QueueStats, TaskQueue

CLAIMERS = 20
TASKS = 50
ERROR = "tool blew up"
FENCED_OPERATIONS = ("complete", "release", "fail", "heartbeat")


async def _lapse(queue: TaskQueue, expire_lease: ExpireLease, lease: Lease) -> ClaimedTask:
    """Let a lease run out and have another worker take the task, fencing the original holder."""
    await expire_lease(lease)
    reclaimed = await queue.claim(lease.run_id, WORKER_2, lease_duration_s=LEASE_S)
    assert reclaimed is not None
    assert reclaimed.task.id == lease.task_id
    return reclaimed


async def _fenced_operation(queue: TaskQueue, operation: str, lease: Lease) -> None:
    """Every operation the docstrings describe as fenced, selected by name for parametrization."""
    if operation == "complete":
        await queue.complete(lease)
    elif operation == "release":
        await queue.release(lease)
    elif operation == "fail":
        await queue.fail(lease, error=ERROR, retry_delay_s=0.0, retryable=True)
    else:
        await queue.heartbeat(lease, lease_duration_s=LEASE_S)


class TaskQueueContract(RunFixtures):
    """Subclass and supply ``queue``, ``run_store``, ``expire_lease``, and ``make_due``."""

    @pytest.fixture
    def queue(self) -> TaskQueue:
        raise NotImplementedError

    @pytest.fixture
    def expire_lease(self) -> ExpireLease:
        """Put the task's current lease in the past, without touching any other task."""
        raise NotImplementedError

    @pytest.fixture
    def make_due(self) -> MakeDue:
        """Make a pending task's ``not_before`` pass, without touching any other task."""
        raise NotImplementedError

    # enqueue
    async def test_enqueue_creates_a_pending_task(self, queue: TaskQueue, run_id: RunId) -> None:
        draft = recon(run_id)
        assert await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS) is True
        task = await queue.get(draft.id)
        assert task.status is TaskStatus.PENDING
        assert (task.run_id, task.type, task.payload) == (run_id, draft.type, draft.payload)
        assert (task.lease_version, task.attempts, task.max_attempts) == (0, 0, MAX_ATTEMPTS)
        assert task.created_at is not None

    async def test_enqueue_same_id_is_a_no_op(self, queue: TaskQueue, run_id: RunId) -> None:
        draft = recon(run_id)
        await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS)
        assert await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS + 1) is False
        assert (await queue.get(draft.id)).max_attempts == MAX_ATTEMPTS
        assert (await queue.stats(run_id)).pending == 1

    async def test_enqueue_same_id_is_a_no_op_whatever_the_status(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        draft = recon(run_id)
        claimed = await claim_draft(queue, draft)
        assert await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS) is False
        await queue.complete(claimed.lease)
        assert await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS) is False
        assert (await queue.get(draft.id)).status is TaskStatus.COMPLETED

    async def test_enqueue_refuses_an_unknown_run(self, queue: TaskQueue) -> None:
        with pytest.raises(NotFoundError):
            await queue.enqueue(recon(RunId("no-such-run")), max_attempts=MAX_ATTEMPTS)

    async def test_enqueue_refuses_zero_max_attempts(self, queue: TaskQueue, run_id: RunId) -> None:
        with pytest.raises(PermanentError):
            await queue.enqueue(recon(run_id), max_attempts=0)

    async def test_second_pending_chain_search_coalesces(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        first, second = chain_search(run_id, "a"), chain_search(run_id, "b")
        assert await queue.enqueue(first, max_attempts=MAX_ATTEMPTS) is True
        assert await queue.enqueue(second, max_attempts=MAX_ATTEMPTS) is False
        assert (await queue.stats(run_id)).pending == 1
        with pytest.raises(NotFoundError):
            await queue.get(second.id)

    async def test_chain_search_does_not_coalesce_with_a_leased_one(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        await claim_draft(queue, chain_search(run_id, "a"))
        assert await queue.enqueue(chain_search(run_id, "b"), max_attempts=MAX_ATTEMPTS) is True

    async def test_chain_search_does_not_coalesce_with_a_finished_one(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, chain_search(run_id, "a"))
        await queue.complete(claimed.lease)
        assert await queue.enqueue(chain_search(run_id, "b"), max_attempts=MAX_ATTEMPTS) is True

    async def test_chain_search_does_not_coalesce_across_runs(
        self, queue: TaskQueue, run_id: RunId, other_run_id: RunId
    ) -> None:
        await queue.enqueue(chain_search(run_id), max_attempts=MAX_ATTEMPTS)
        assert await queue.enqueue(chain_search(other_run_id), max_attempts=MAX_ATTEMPTS) is True

    async def test_other_task_types_do_not_coalesce(self, queue: TaskQueue, run_id: RunId) -> None:
        await queue.enqueue(recon(run_id, "a"), max_attempts=MAX_ATTEMPTS)
        assert await queue.enqueue(recon(run_id, "b"), max_attempts=MAX_ATTEMPTS) is True

    async def test_concurrent_chain_search_enqueues_leave_one_pending(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        results = await asyncio.gather(
            *(
                queue.enqueue(chain_search(run_id, str(n)), max_attempts=MAX_ATTEMPTS)
                for n in range(CLAIMERS)
            )
        )
        assert sum(results) == 1
        assert (await queue.stats(run_id)).pending == 1

    # claim
    async def test_claim_of_empty_queue_is_none(self, queue: TaskQueue, run_id: RunId) -> None:
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) is None

    async def test_claim_is_scoped_to_the_run(
        self, queue: TaskQueue, run_id: RunId, other_run_id: RunId
    ) -> None:
        await queue.enqueue(recon(other_run_id), max_attempts=MAX_ATTEMPTS)
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) is None

    async def test_claim_takes_the_oldest_first(self, queue: TaskQueue, run_id: RunId) -> None:
        # Keys chosen with no relation to creation order, so ID order cannot pass this by accident.
        drafts = [recon(run_id, key) for key in ("m", "z", "a", "q")]
        for draft in drafts:
            await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS)
        claimed = [await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) for _ in drafts]
        assert [c.task.id for c in claimed if c] == [draft.id for draft in drafts]

    async def test_claim_increments_version_and_attempts(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        assert claimed.task.status is TaskStatus.LEASED
        assert (claimed.task.lease_version, claimed.task.attempts) == (1, 1)
        assert claimed.task.lease_owner == WORKER_1
        assert claimed.lease.lease_version == 1
        assert claimed.lease.worker_id == WORKER_1
        assert claimed.lease.task_id == claimed.task.id
        assert claimed.lease.run_id == run_id
        assert claimed.lease.expires_at == claimed.task.lease_expires_at
        assert await queue.get(claimed.task.id) == claimed.task

    async def test_a_live_lease_is_not_claimable(self, queue: TaskQueue, run_id: RunId) -> None:
        await claim_draft(queue, recon(run_id))
        assert await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S) is None

    async def test_claim_of_expired_lease_bumps_version_and_attempts(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        first = await claim_draft(queue, recon(run_id))
        second = await _lapse(queue, expire_lease, first.lease)
        assert (second.task.lease_version, second.task.attempts) == (2, 2)
        assert second.task.lease_owner == WORKER_2

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_claim_of_expired_lease_fences_the_old_holder(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease, operation: str
    ) -> None:
        first = await claim_draft(queue, recon(run_id))
        second = await _lapse(queue, expire_lease, first.lease)
        with pytest.raises(LeaseLostError) as lost:
            await _fenced_operation(queue, operation, first.lease)
        assert lost.value.task_id == first.task.id
        assert lost.value.lease_version == first.lease.lease_version
        assert await queue.get(first.task.id) == second.task

    async def test_not_before_is_honored(
        self, queue: TaskQueue, run_id: RunId, make_due: MakeDue
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=RETRY_DELAY_S, retryable=True)
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) is None
        await make_due(claimed.task.id)
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) is not None

    async def test_a_delayed_task_does_not_block_a_newer_one(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "old"))
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=RETRY_DELAY_S, retryable=True)
        newer = recon(run_id, "new")
        await queue.enqueue(newer, max_attempts=MAX_ATTEMPTS)
        next_claim = await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S)
        assert next_claim is not None
        assert next_claim.task.id == newer.id

    async def test_exhausted_expired_task_moves_to_dead_letters_during_claim(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id), max_attempts=1)
        await expire_lease(claimed.lease)
        assert await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S) is None
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.DEAD
        assert task.lease_owner is None
        assert task.lease_expires_at is None
        dead = await queue.dead_letters(run_id)
        assert [(d.task_id, d.run_id, d.attempts) for d in dead] == [(task.id, run_id, 1)]
        assert dead[0].reason

    async def test_claim_moves_past_an_exhausted_task_to_the_next_eligible(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        exhausted = await claim_draft(queue, recon(run_id, "old"), max_attempts=1)
        newer = recon(run_id, "new")
        await queue.enqueue(newer, max_attempts=MAX_ATTEMPTS)
        await expire_lease(exhausted.lease)
        claimed = await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S)
        assert claimed is not None
        assert claimed.task.id == newer.id
        assert (await queue.get(exhausted.task.id)).status is TaskStatus.DEAD

    async def test_attempts_run_out_after_repeated_expiry(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        first = await claim_draft(queue, recon(run_id), max_attempts=2)
        second = await _lapse(queue, expire_lease, first.lease)
        await expire_lease(second.lease)
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) is None
        assert [d.attempts for d in await queue.dead_letters(run_id)] == [2]

    async def test_concurrent_claimers_receive_each_task_exactly_once(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        drafts = [recon(run_id, str(n)) for n in range(TASKS)]
        for draft in drafts:
            await queue.enqueue(draft, max_attempts=MAX_ATTEMPTS)

        async def drain(worker: int) -> list[TaskId]:
            taken: list[TaskId] = []
            while claimed := await queue.claim(
                run_id, WorkerId(f"w{worker}"), lease_duration_s=LEASE_S
            ):
                taken.append(claimed.task.id)
            return taken

        # A claimer may see None while others hold row locks, so a last pass sweeps any stragglers.
        batches = await asyncio.gather(*(drain(n) for n in range(CLAIMERS)))
        taken = [task for batch in batches for task in batch] + await drain(CLAIMERS)
        assert sorted(taken) == sorted(draft.id for draft in drafts)
        assert (await queue.stats(run_id)).leased == TASKS

    # heartbeat
    async def test_heartbeat_extends_the_lease(self, queue: TaskQueue, run_id: RunId) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        extended = await queue.heartbeat(claimed.lease, lease_duration_s=LONG_LEASE_S)
        assert extended.expires_at > claimed.lease.expires_at
        assert extended.lease_version == claimed.lease.lease_version
        assert extended.worker_id == claimed.lease.worker_id
        task = await queue.get(claimed.task.id)
        assert task.lease_expires_at == extended.expires_at
        assert task.attempts == 1

    async def test_heartbeat_revives_an_expired_unreclaimed_lease(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await expire_lease(claimed.lease)
        extended = await queue.heartbeat(claimed.lease, lease_duration_s=LEASE_S)
        assert extended.lease_version == claimed.lease.lease_version
        assert await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S) is None

    # complete, release, fail, heartbeat: fencing
    async def test_complete_marks_the_task_completed(self, queue: TaskQueue, run_id: RunId) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.complete(claimed.lease)
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.COMPLETED
        assert task.lease_owner is None
        assert task.lease_expires_at is None
        assert task.lease_version == claimed.lease.lease_version

    async def test_expired_unreclaimed_lease_can_still_complete(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await expire_lease(claimed.lease)
        await queue.complete(claimed.lease)
        assert (await queue.get(claimed.task.id)).status is TaskStatus.COMPLETED

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_a_finished_task_is_fenced(
        self, queue: TaskQueue, run_id: RunId, operation: str
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.complete(claimed.lease)
        before = await queue.get(claimed.task.id)
        with pytest.raises(LeaseLostError):
            await _fenced_operation(queue, operation, claimed.lease)
        assert await queue.get(claimed.task.id) == before

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_a_released_lease_is_fenced(
        self, queue: TaskQueue, run_id: RunId, operation: str
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.release(claimed.lease)
        before = await queue.get(claimed.task.id)
        with pytest.raises(LeaseLostError):
            await _fenced_operation(queue, operation, claimed.lease)
        assert await queue.get(claimed.task.id) == before

    @pytest.mark.parametrize("operation", FENCED_OPERATIONS)
    async def test_a_lease_on_an_unknown_task_is_fenced(
        self, queue: TaskQueue, run_id: RunId, operation: str
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        forged = claimed.lease.model_copy(update={"task_id": TaskId("no-such-task")})
        with pytest.raises(LeaseLostError):
            await _fenced_operation(queue, operation, forged)

    # release
    async def test_release_returns_the_task_and_refunds_the_attempt(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.release(claimed.lease)
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.PENDING
        assert task.attempts == 0
        assert task.lease_owner is None
        assert task.lease_expires_at is None
        assert task.lease_version == claimed.lease.lease_version

    async def test_release_never_uses_up_attempts(self, queue: TaskQueue, run_id: RunId) -> None:
        draft = recon(run_id)
        for _ in range(MAX_ATTEMPTS + 1):
            claimed = await claim_draft(queue, draft, max_attempts=1)
            await queue.release(claimed.lease)
        assert (await queue.get(draft.id)).status is TaskStatus.PENDING

    async def test_lease_version_keeps_rising_after_release(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        first = await claim_draft(queue, recon(run_id))
        await queue.release(first.lease)
        second = await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S)
        assert second is not None
        assert second.lease.lease_version == first.lease.lease_version + 1

    async def test_a_released_task_keeps_its_place_in_line(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id, "old"))
        await queue.enqueue(recon(run_id, "new"), max_attempts=MAX_ATTEMPTS)
        await queue.release(claimed.lease)
        next_claim = await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S)
        assert next_claim is not None
        assert next_claim.task.id == claimed.task.id

    async def test_released_chain_search_is_superseded_if_another_is_pending(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, chain_search(run_id, "a"))
        await queue.enqueue(chain_search(run_id, "b"), max_attempts=MAX_ATTEMPTS)
        await queue.release(claimed.lease)
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.SUPERSEDED
        assert task.lease_owner is None
        assert await queue.stats(run_id) == QueueStats(pending=1, superseded=1)

    async def test_released_chain_search_returns_if_none_is_pending(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, chain_search(run_id))
        await queue.release(claimed.lease)
        assert (await queue.get(claimed.task.id)).status is TaskStatus.PENDING

    # fail
    async def test_retryable_fail_returns_the_task_after_the_delay(
        self, queue: TaskQueue, run_id: RunId, make_due: MakeDue
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=RETRY_DELAY_S, retryable=True)
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.PENDING
        assert task.attempts == 1
        assert task.last_error == ERROR
        assert task.lease_owner is None
        assert task.not_before is not None
        assert task.not_before > claimed.lease.expires_at
        assert await queue.dead_letters(run_id) == ()
        await make_due(task.id)
        retried = await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S)
        assert retried is not None
        assert (retried.task.attempts, retried.task.lease_version) == (2, 2)

    async def test_zero_retry_delay_is_claimable_at_once(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=0.0, retryable=True)
        assert await queue.claim(run_id, WORKER_1, lease_duration_s=LEASE_S) is not None

    async def test_non_retryable_fail_dead_letters(self, queue: TaskQueue, run_id: RunId) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=0.0, retryable=False)
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.DEAD
        assert task.lease_owner is None
        dead = await queue.dead_letters(run_id)
        assert [(d.task_id, d.attempts, d.reason) for d in dead] == [(task.id, 1, ERROR)]

    async def test_fail_with_no_attempts_left_dead_letters(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id), max_attempts=1)
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=0.0, retryable=True)
        assert (await queue.get(claimed.task.id)).status is TaskStatus.DEAD
        assert len(await queue.dead_letters(run_id)) == 1

    async def test_dead_letter_with_an_empty_error_still_has_a_reason(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        # The schema forbids an empty reason, and a fail() that raised would strand the task.
        claimed = await claim_draft(queue, recon(run_id))
        await queue.fail(claimed.lease, error="", retry_delay_s=0.0, retryable=False)
        dead = await queue.dead_letters(run_id)
        assert [d.task_id for d in dead] == [claimed.task.id]
        assert dead[0].reason

    async def test_retried_chain_search_is_superseded_if_another_is_pending(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, chain_search(run_id, "a"))
        await queue.enqueue(chain_search(run_id, "b"), max_attempts=MAX_ATTEMPTS)
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=0.0, retryable=True)
        task = await queue.get(claimed.task.id)
        assert task.status is TaskStatus.SUPERSEDED
        assert await queue.dead_letters(run_id) == ()

    async def test_exhausted_chain_search_dead_letters_even_if_another_is_pending(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, chain_search(run_id, "a"), max_attempts=1)
        await queue.enqueue(chain_search(run_id, "b"), max_attempts=MAX_ATTEMPTS)
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=0.0, retryable=True)
        assert (await queue.get(claimed.task.id)).status is TaskStatus.DEAD

    # get, stats, dead_letters
    async def test_get_of_unknown_task_raises(self, queue: TaskQueue) -> None:
        with pytest.raises(NotFoundError):
            await queue.get(TaskId("no-such-task"))

    async def test_stats_count_each_status(
        self, queue: TaskQueue, run_id: RunId, other_run_id: RunId
    ) -> None:
        done = await claim_draft(queue, recon(run_id, "done"))
        await queue.complete(done.lease)
        dead = await claim_draft(queue, recon(run_id, "dead"))
        await queue.fail(dead.lease, error=ERROR, retry_delay_s=0.0, retryable=False)
        old_search = await claim_draft(queue, chain_search(run_id, "old"))
        await queue.enqueue(chain_search(run_id, "new"), max_attempts=MAX_ATTEMPTS)
        await queue.release(old_search.lease)
        await claim_draft(queue, chain_search(run_id, "new"))
        await queue.enqueue(recon(run_id, "waiting"), max_attempts=MAX_ATTEMPTS)
        await queue.enqueue(recon(other_run_id), max_attempts=MAX_ATTEMPTS)
        assert await queue.stats(run_id) == QueueStats(
            pending=1, leased=1, completed=1, dead=1, superseded=1
        )

    async def test_stats_of_an_empty_run_are_zero_and_drained(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        stats = await queue.stats(run_id)
        assert stats == QueueStats()
        assert stats.drained

    async def test_drained_is_false_while_pending_even_if_delayed(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.fail(claimed.lease, error=ERROR, retry_delay_s=RETRY_DELAY_S, retryable=True)
        stats = await queue.stats(run_id)
        assert stats.pending == 1
        assert not stats.drained

    async def test_drained_counts_an_expired_lease_as_in_flight(
        self, queue: TaskQueue, run_id: RunId, expire_lease: ExpireLease
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id), max_attempts=1)
        await expire_lease(claimed.lease)
        stats = await queue.stats(run_id)
        assert stats.leased == 1
        assert not stats.drained
        await queue.claim(run_id, WORKER_2, lease_duration_s=LEASE_S)
        assert (await queue.stats(run_id)).drained

    async def test_drained_once_everything_is_finished(
        self, queue: TaskQueue, run_id: RunId
    ) -> None:
        claimed = await claim_draft(queue, recon(run_id))
        await queue.complete(claimed.lease)
        assert (await queue.stats(run_id)).drained

    async def test_dead_letters_are_oldest_first_and_scoped_to_the_run(
        self, queue: TaskQueue, run_id: RunId, other_run_id: RunId
    ) -> None:
        drafts = [recon(run_id, key) for key in ("m", "z", "a")]
        for draft in [*drafts, recon(other_run_id, "x")]:
            claimed = await claim_draft(queue, draft)
            await queue.fail(claimed.lease, error=ERROR, retry_delay_s=0.0, retryable=False)
        assert [d.task_id for d in await queue.dead_letters(run_id)] == [d.id for d in drafts]

    @pytest.mark.parametrize("bad", [-1.0, float("nan"), float("inf")])
    async def test_nonsense_durations_are_refused_and_change_nothing(
        self, queue: TaskQueue, run_id: RunId, bad: float
    ) -> None:
        """NaN, infinite, and negative durations are errors on every backend, not silent state."""
        with pytest.raises(PermanentError):
            await queue.claim(run_id, WORKER_1, lease_duration_s=bad)
        claimed = await claim_draft(queue, recon(run_id))
        with pytest.raises(PermanentError):
            await queue.heartbeat(claimed.lease, lease_duration_s=bad)
        with pytest.raises(PermanentError):
            await queue.fail(claimed.lease, error=ERROR, retry_delay_s=bad, retryable=True)
        assert (await queue.get(claimed.task.id)).status is TaskStatus.LEASED
