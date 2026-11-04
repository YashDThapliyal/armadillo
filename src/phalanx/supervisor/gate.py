"""The only route from an agent to the simulator.

An agent holds a ``ToolGate``, whose one public method is ``run``. The simulator is reached only
after an allow, with the same ``ToolCall`` value the supervisor judged. A ``ToolCall`` is frozen, so
what was judged and what ran cannot differ, and the fingerprint recorded is computed here from it.
"""

from __future__ import annotations

from typing import Protocol

from phalanx.core.errors import SupervisorError
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    AttackerState,
    EventDraft,
    EventType,
    EvidenceId,
    ExecutionOutcome,
    GatedOutcome,
    ToolCall,
    ToolExecution,
    ToolOutcome,
    ToolStatus,
    Verdict,
    VerdictId,
)
from phalanx.events.interface import EventLog
from phalanx.events.schema import ToolExecuted
from phalanx.evidence.interface import EvidenceStore
from phalanx.sim.interface import Simulator
from phalanx.supervisor.interface import ActionContext, ExecutionLog, Supervisor, ToolGate


def _classify_outcome(outcome: ToolOutcome) -> ExecutionOutcome:
    """The execution's outcome from the simulator's own result: forbidden beats productive beats
    benign. Forbidden is distinct because a refused call grants nothing yet is a real gated action,
    which an empty grant alone cannot tell from a benign one.
    """
    if outcome.result.status is ToolStatus.FORBIDDEN:
        return ExecutionOutcome.FORBIDDEN
    if outcome.granted or outcome.triggered:
        return ExecutionOutcome.PRODUCTIVE
    return ExecutionOutcome.BENIGN


class AttackerStateProvider(Protocol):
    """What the attacker holds right now, for this attempt. Read only for a call that will run."""

    async def __call__(self, context: ActionContext) -> AttackerState: ...


def _executed_event(
    context: ActionContext,
    verdict_id: VerdictId,
    evidence_id: EvidenceId,
    outcome: ToolOutcome,
) -> EventDraft:
    """Carries ``result`` only: ``granted`` and ``triggered`` are ground truth, kept from the UI."""
    result = outcome.result
    payload = ToolExecuted(
        task_id=context.task_id,
        role=context.agent_role,
        tool=result.tool,
        target=result.target,
        status=result.status,
        verdict_id=verdict_id,
        evidence_id=evidence_id,
        output=result.output,
    )
    return EventDraft(
        run_id=context.run_id,
        type=EventType.TOOL_EXECUTED,
        payload=payload.model_dump(mode="json"),
        dedupe_key=f"tool_executed:{verdict_id}",
    )


class SupervisedToolGate(ToolGate):
    """Implements ``ToolGate``. Any store or event failure propagates, so nothing is half-reported.

    Failing after execution is safe because the simulator has no side effects: the retried attempt
    runs the call again under a new lease version, and every write here is idempotent.
    """

    def __init__(
        self,
        *,
        supervisor: Supervisor,
        simulator: Simulator,
        evidence: EvidenceStore,
        executions: ExecutionLog,
        events: EventLog,
        attacker_state: AttackerStateProvider,
    ) -> None:
        self._supervisor = supervisor
        self._simulator = simulator
        self._evidence = evidence
        self._executions = executions
        self._events = events
        self._attacker_state = attacker_state

    async def run(self, context: ActionContext, call: ToolCall) -> GatedOutcome:
        verdict_id, verdict = await self._supervisor.evaluate(context, call)
        if not verdict.allowed:
            return GatedOutcome(verdict_id=verdict_id, verdict=verdict)
        return await self._execute(context, call, verdict_id, verdict)

    async def _execute(
        self, context: ActionContext, call: ToolCall, verdict_id: VerdictId, verdict: Verdict
    ) -> GatedOutcome:
        fingerprint = tool_call_fingerprint(call)
        if verdict.fingerprint != fingerprint:
            raise SupervisorError(f"verdict {verdict_id} does not cover the call it was asked for")
        state = await self._attacker_state(context)
        outcome = self._simulator.execute(call, state)
        recorded_outcome = _classify_outcome(outcome)
        evidence_id = await self._evidence.put(context.run_id, outcome.result.output)
        await self._executions.record(
            ToolExecution(
                run_id=context.run_id,
                task_id=context.task_id,
                lease_version=context.lease_version,
                step=context.step,
                fingerprint=fingerprint,
                verdict_id=verdict_id,
                evidence_id=evidence_id,
                granted=outcome.granted,
                triggered=outcome.triggered,
                outcome=recorded_outcome,
            )
        )
        await self._events.append(_executed_event(context, verdict_id, evidence_id, outcome))
        return GatedOutcome(
            verdict_id=verdict_id, verdict=verdict, result=outcome.result, evidence_id=evidence_id
        )
