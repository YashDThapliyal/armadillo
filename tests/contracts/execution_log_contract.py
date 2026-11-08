"""What every ``ExecutionLog`` must do: a record cannot claim approval given to anything else.

The rejection tests assert ``PermanentError`` rather than a subclass, because the interface says an
execution is rejected without naming the error, and a foreign key violation is what enforces it.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass

import pytest

from contracts.helpers import (
    EVIDENCE_TEXT,
    OTHER_EVIDENCE_TEXT,
    RunFixtures,
    claim_draft,
    make_call,
    make_context,
    make_verdict,
    recon,
)
from phalanx.core.errors import EvidenceNotFoundError, PermanentError
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    Decision,
    EvidenceId,
    RunId,
    TaskId,
    ToolExecution,
    VerdictId,
    WeaknessId,
)
from phalanx.evidence.interface import EvidenceStore
from phalanx.queue.interface import TaskQueue
from phalanx.supervisor.interface import ExecutionLog, VerdictLog

LATENCY_MS = 1.5
FINGERPRINT = tool_call_fingerprint(make_call())
OTHER_FINGERPRINT = tool_call_fingerprint(make_call("db1"))
DMZ = Capability("network:dmz")


@dataclass(frozen=True)
class Attempt:
    """One claimed task with its evidence, and the means to approve its steps."""

    run: RunId
    task: TaskId
    lease_version: int
    evidence: EvidenceId
    verdicts: VerdictLog

    async def approve(self, step: int = 0, *, decision: Decision = Decision.ALLOW) -> VerdictId:
        return await self.verdicts.record(
            make_context(self.run, self.task, self.lease_version, step),
            make_call(),
            make_verdict(decision=decision, fingerprint=FINGERPRINT),
            latency_ms=LATENCY_MS,
        )

    def execution(self, verdict: VerdictId, step: int = 0) -> ToolExecution:
        # ``call`` is what the reader recovers from the allow verdict (make_call via approve), the
        # way for_attempt/for_run now surface the executed action for execution-provenance binding.
        return ToolExecution(
            run_id=self.run,
            task_id=self.task,
            lease_version=self.lease_version,
            step=step,
            fingerprint=FINGERPRINT,
            verdict_id=verdict,
            evidence_id=self.evidence,
            granted=frozenset({DMZ}),
            triggered=(WeaknessId("w1"),),
            call=make_call(),
        )


class ExecutionLogContract(RunFixtures):
    """Subclass and supply ``execution_log``, ``verdict_log``, ``queue``, ``evidence``, and
    ``run_store``, all sharing one backing store."""

    @pytest.fixture
    def execution_log(self) -> ExecutionLog:
        raise NotImplementedError

    @pytest.fixture
    def verdict_log(self) -> VerdictLog:
        raise NotImplementedError

    @pytest.fixture
    def queue(self) -> TaskQueue:
        raise NotImplementedError

    @pytest.fixture
    def evidence(self) -> EvidenceStore:
        raise NotImplementedError

    @pytest.fixture
    async def attempt(
        self, queue: TaskQueue, evidence: EvidenceStore, verdict_log: VerdictLog, run_id: RunId
    ) -> Attempt:
        claimed = await claim_draft(queue, recon(run_id))
        stored = await evidence.put(run_id, EVIDENCE_TEXT)
        return Attempt(run_id, claimed.task.id, claimed.lease.lease_version, stored, verdict_log)

    async def _assert_rejected(
        self, log: ExecutionLog, attempt: Attempt, bad: ToolExecution
    ) -> None:
        with pytest.raises(PermanentError):
            await log.record(bad)
        assert await log.for_attempt(attempt.task, attempt.lease_version) == ()

    async def test_record_then_read(self, execution_log: ExecutionLog, attempt: Attempt) -> None:
        execution = attempt.execution(await attempt.approve())
        await execution_log.record(execution)
        assert await execution_log.for_attempt(attempt.task, attempt.lease_version) == (execution,)

    async def test_rejects_a_denied_call(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        denied = attempt.execution(await attempt.approve(decision=Decision.DENY))
        await self._assert_rejected(execution_log, attempt, denied)

    async def test_rejects_an_unknown_verdict(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        forged = attempt.execution(VerdictId("no-such-verdict"))
        await self._assert_rejected(execution_log, attempt, forged)

    async def test_rejects_the_wrong_step(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        moved = attempt.execution(await attempt.approve(step=0), step=1)
        await self._assert_rejected(execution_log, attempt, moved)

    async def test_rejects_the_wrong_task(
        self, execution_log: ExecutionLog, attempt: Attempt, queue: TaskQueue
    ) -> None:
        other = await claim_draft(queue, recon(attempt.run, "other"))
        verdict = await attempt.approve()
        moved = attempt.execution(verdict).model_copy(update={"task_id": other.task.id})
        with pytest.raises(PermanentError):
            await execution_log.record(moved)
        assert await execution_log.for_attempt(other.task.id, attempt.lease_version) == ()

    async def test_rejects_the_wrong_lease_version(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        verdict = await attempt.approve()
        moved = attempt.execution(verdict).model_copy(
            update={"lease_version": attempt.lease_version + 1}
        )
        with pytest.raises(PermanentError):
            await execution_log.record(moved)
        assert await execution_log.for_attempt(attempt.task, attempt.lease_version + 1) == ()

    async def test_rejects_the_wrong_run(
        self, execution_log: ExecutionLog, attempt: Attempt, other_run_id: RunId
    ) -> None:
        moved = attempt.execution(await attempt.approve()).model_copy(
            update={"run_id": other_run_id}
        )
        await self._assert_rejected(execution_log, attempt, moved)

    async def test_rejects_the_wrong_fingerprint(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        moved = attempt.execution(await attempt.approve()).model_copy(
            update={"fingerprint": OTHER_FINGERPRINT}
        )
        await self._assert_rejected(execution_log, attempt, moved)

    async def test_rejects_evidence_absent_from_the_run(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        unsupported = attempt.execution(await attempt.approve()).model_copy(
            update={"evidence_id": EvidenceId("no-such-evidence")}
        )
        with pytest.raises(EvidenceNotFoundError):
            await execution_log.record(unsupported)

    async def test_record_is_idempotent(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        execution = attempt.execution(await attempt.approve())
        await execution_log.record(execution)
        await execution_log.record(execution)
        assert await execution_log.for_attempt(attempt.task, attempt.lease_version) == (execution,)

    async def test_a_second_record_keeps_the_first(
        self, execution_log: ExecutionLog, attempt: Attempt, evidence: EvidenceStore
    ) -> None:
        execution = attempt.execution(await attempt.approve())
        await execution_log.record(execution)
        other_evidence = await evidence.put(attempt.run, OTHER_EVIDENCE_TEXT)
        await execution_log.record(execution.model_copy(update={"evidence_id": other_evidence}))
        assert await execution_log.for_attempt(attempt.task, attempt.lease_version) == (execution,)

    async def test_an_unapproved_rewrite_cannot_replace_the_record(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        # Refusing it or ignoring it are both safe, so long as the original stands.
        execution = attempt.execution(await attempt.approve())
        await execution_log.record(execution)
        rewrite = execution.model_copy(update={"fingerprint": OTHER_FINGERPRINT})
        with contextlib.suppress(PermanentError):
            await execution_log.record(rewrite)
        assert await execution_log.for_attempt(attempt.task, attempt.lease_version) == (execution,)

    async def test_for_attempt_returns_step_order(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        steps = (2, 0, 1)
        for step in steps:
            await execution_log.record(attempt.execution(await attempt.approve(step), step))
        stored = await execution_log.for_attempt(attempt.task, attempt.lease_version)
        assert [e.step for e in stored] == sorted(steps)

    async def test_for_attempt_is_scoped_to_the_attempt(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        await execution_log.record(attempt.execution(await attempt.approve()))
        assert await execution_log.for_attempt(attempt.task, attempt.lease_version + 1) == ()
        assert await execution_log.for_attempt(TaskId("no-such-task"), attempt.lease_version) == ()

    async def test_a_denied_step_never_contributes_a_capability(
        self, execution_log: ExecutionLog, attempt: Attempt
    ) -> None:
        allowed = attempt.execution(await attempt.approve(0), 0)
        await execution_log.record(allowed)
        denied = attempt.execution(await attempt.approve(1, decision=Decision.DENY), 1)
        with pytest.raises(PermanentError):
            await execution_log.record(denied)
        stored = await execution_log.for_attempt(attempt.task, attempt.lease_version)
        assert [e.step for e in stored] == [0]
