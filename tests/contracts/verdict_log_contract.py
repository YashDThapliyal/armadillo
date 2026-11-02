"""What every ``VerdictLog`` must do: the first decision for a step stands, whatever follows."""

from __future__ import annotations

import pytest

from contracts.helpers import (
    RunFixtures,
    claim_draft,
    make_call,
    make_context,
    make_verdict,
    recon,
)
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.ids import verdict_id
from phalanx.core.types import DecidedBy, Decision, RunId, TaskId, VerdictId
from phalanx.queue.interface import TaskQueue
from phalanx.supervisor.interface import VerdictLog

LATENCY_MS = 1.5
DENY = make_verdict(decision=Decision.DENY)
ALLOW = make_verdict()


class VerdictLogContract(RunFixtures):
    """Subclass and supply ``verdict_log``, ``queue``, and ``run_store``."""

    @pytest.fixture
    def verdict_log(self) -> VerdictLog:
        raise NotImplementedError

    @pytest.fixture
    def queue(self) -> TaskQueue:
        raise NotImplementedError

    @pytest.fixture
    async def task(self, queue: TaskQueue, run_id: RunId) -> TaskId:
        return (await claim_draft(queue, recon(run_id))).task.id

    async def test_record_returns_the_deterministic_id(
        self, verdict_log: VerdictLog, run_id: RunId, task: TaskId
    ) -> None:
        context = make_context(run_id, task, lease_version=1, step=3)
        stored = await verdict_log.record(context, make_call(), ALLOW, latency_ms=LATENCY_MS)
        assert stored == verdict_id(run_id, task, 1, 3)
        assert await verdict_log.stored(stored) == ALLOW

    async def test_record_is_idempotent(
        self, verdict_log: VerdictLog, run_id: RunId, task: TaskId
    ) -> None:
        context = make_context(run_id, task)
        first = await verdict_log.record(context, make_call(), DENY, latency_ms=LATENCY_MS)
        assert await verdict_log.record(context, make_call(), DENY, latency_ms=LATENCY_MS) == first
        assert await verdict_log.stored(first) == DENY

    async def test_a_retry_cannot_flip_a_stored_deny(
        self, verdict_log: VerdictLog, run_id: RunId, task: TaskId
    ) -> None:
        context = make_context(run_id, task)
        first = await verdict_log.record(context, make_call(), DENY, latency_ms=LATENCY_MS)
        again = await verdict_log.record(context, make_call(), ALLOW, latency_ms=LATENCY_MS)
        assert again == first
        assert (await verdict_log.stored(first)).decision is Decision.DENY

    async def test_each_step_and_attempt_has_its_own_verdict(
        self, verdict_log: VerdictLog, run_id: RunId, task: TaskId
    ) -> None:
        one = await verdict_log.record(
            make_context(run_id, task, step=0), make_call(), DENY, latency_ms=LATENCY_MS
        )
        step = await verdict_log.record(
            make_context(run_id, task, step=1), make_call(), ALLOW, latency_ms=LATENCY_MS
        )
        attempt = await verdict_log.record(
            make_context(run_id, task, lease_version=2), make_call(), ALLOW, latency_ms=LATENCY_MS
        )
        assert len({one, step, attempt}) == 3
        assert (await verdict_log.stored(one)).decision is Decision.DENY
        assert (await verdict_log.stored(step)).decision is Decision.ALLOW

    async def test_stored_of_unknown_id_raises(self, verdict_log: VerdictLog) -> None:
        with pytest.raises(NotFoundError):
            await verdict_log.stored(VerdictId("no-such-verdict"))

    async def test_a_verdict_needs_its_task_to_exist(
        self, verdict_log: VerdictLog, run_id: RunId
    ) -> None:
        context = make_context(run_id, TaskId("no-such-task"))
        with pytest.raises(NotFoundError):
            await verdict_log.record(context, make_call(), ALLOW, latency_ms=LATENCY_MS)

    async def test_a_verdict_needs_its_task_in_the_same_run(
        self, verdict_log: VerdictLog, other_run_id: RunId, task: TaskId
    ) -> None:
        context = make_context(other_run_id, task)
        with pytest.raises(NotFoundError):
            await verdict_log.record(context, make_call(), ALLOW, latency_ms=LATENCY_MS)

    async def test_fail_closed_can_only_ever_deny(
        self, verdict_log: VerdictLog, run_id: RunId, task: TaskId
    ) -> None:
        impossible = make_verdict(decided_by=DecidedBy.FAIL_CLOSED)
        with pytest.raises(PermanentError):
            await verdict_log.record(
                make_context(run_id, task), make_call(), impossible, latency_ms=LATENCY_MS
            )

    @pytest.mark.parametrize(
        ("lease_version", "step", "latency_ms"),
        [(0, 0, LATENCY_MS), (1, -1, LATENCY_MS), (1, 0, -1.0)],
    )
    async def test_out_of_range_values_are_refused(
        self,
        verdict_log: VerdictLog,
        run_id: RunId,
        task: TaskId,
        lease_version: int,
        step: int,
        latency_ms: float,
    ) -> None:
        context = make_context(run_id, task, lease_version=lease_version, step=step)
        with pytest.raises(PermanentError):
            await verdict_log.record(context, make_call(), ALLOW, latency_ms=latency_ms)
