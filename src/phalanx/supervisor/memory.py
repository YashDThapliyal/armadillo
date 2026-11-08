"""In-memory ``VerdictLog`` and ``ExecutionLog``, enforcing what the schema's keys enforce."""

from __future__ import annotations

from phalanx.core.errors import EvidenceNotFoundError, NotFoundError, PermanentError
from phalanx.core.ids import verdict_id as derive_verdict_id
from phalanx.core.types import (
    DecidedBy,
    Decision,
    RunId,
    TaskId,
    ToolCall,
    ToolExecution,
    Verdict,
    VerdictId,
)
from phalanx.supervisor.interface import ActionContext, ExecutionLog, VerdictLog
from phalanx.uow.memory import MemoryState, require_task_in_run


def _check_verdict_row(context: ActionContext, verdict: Verdict, latency_ms: float) -> None:
    """The schema's check constraints on the verdicts table."""
    if context.lease_version < 1 or context.step < 0 or latency_ms < 0:
        raise PermanentError("verdict has an out-of-range lease version, step, or latency")
    if verdict.decided_by is DecidedBy.FAIL_CLOSED and verdict.decision is not Decision.DENY:
        raise PermanentError("a fail-closed decision can only be a deny")


class MemoryVerdictLog(VerdictLog):
    """The first verdict for a step stands, so a retry cannot turn a stored deny into an allow."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def record(
        self, context: ActionContext, call: ToolCall, verdict: Verdict, *, latency_ms: float
    ) -> VerdictId:
        _check_verdict_row(context, verdict, latency_ms)
        stored_id = derive_verdict_id(
            context.run_id, context.task_id, context.lease_version, context.step
        )
        async with self._state.transaction():
            require_task_in_run(self._state, context.run_id, context.task_id)
            self._state.verdicts.setdefault(stored_id, verdict)
            self._state.verdict_calls.setdefault(stored_id, call)
        return stored_id

    async def stored(self, verdict_id: VerdictId) -> Verdict:
        async with self._state.transaction():
            verdict = self._state.verdicts.get(verdict_id)
            if verdict is None:
                raise NotFoundError(f"verdict {verdict_id} does not exist")
            return verdict


class MemoryExecutionLog(ExecutionLog):
    """An execution needs an allow for this exact run, task, attempt, step, and fingerprint.

    A verdict's ID is derived from the first four, so a matching ID proves they agree. That stands
    in for the composite foreign key in the schema.
    """

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def record(self, execution: ToolExecution) -> None:
        async with self._state.transaction():
            self._check_approved(execution)
            if (execution.run_id, execution.evidence_id) not in self._state.evidence:
                raise EvidenceNotFoundError(f"evidence {execution.evidence_id} is not in the run")
            key = (execution.task_id, execution.lease_version, execution.step)
            self._state.executions.setdefault(key, execution)

    def _check_approved(self, execution: ToolExecution) -> None:
        expected = derive_verdict_id(
            execution.run_id, execution.task_id, execution.lease_version, execution.step
        )
        verdict = self._state.verdicts.get(execution.verdict_id)
        if (
            execution.verdict_id != expected
            or verdict is None
            or not verdict.allowed
            or verdict.fingerprint != execution.fingerprint
        ):
            raise NotFoundError(f"no allow verdict matches the execution of {execution.task_id}")

    def _with_call(self, execution: ToolExecution) -> ToolExecution:
        """Attach the real executed call, recovered from the allow verdict by verdict_id, the way
        the Postgres log joins verdicts.call. Leaves it as recorded if already present.
        """
        if execution.call is not None:
            return execution
        call = self._state.verdict_calls.get(execution.verdict_id)
        return execution if call is None else execution.model_copy(update={"call": call})

    async def for_attempt(self, task_id: TaskId, lease_version: int) -> tuple[ToolExecution, ...]:
        async with self._state.transaction():
            attempt = (
                execution
                for (task, version, _), execution in self._state.executions.items()
                if task == task_id and version == lease_version
            )
            return tuple(
                self._with_call(execution)
                for execution in sorted(attempt, key=lambda execution: execution.step)
            )

    async def for_run(self, run_id: RunId) -> tuple[ToolExecution, ...]:
        async with self._state.transaction():
            in_run = (x for x in self._state.executions.values() if x.run_id == run_id)
            return tuple(
                self._with_call(x)
                for x in sorted(in_run, key=lambda x: (x.task_id, x.lease_version, x.step))
            )
