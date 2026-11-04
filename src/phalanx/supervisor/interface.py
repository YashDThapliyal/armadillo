"""The supervisor contract: the gate every tool call passes before it executes."""

from __future__ import annotations

from typing import Protocol

from phalanx.core.types import (
    Frozen,
    GatedOutcome,
    RunId,
    TaskId,
    ToolCall,
    ToolExecution,
    Verdict,
    VerdictId,
)


class ActionContext(Frozen):
    """Who is asking. ``step`` and ``lease_version`` make a verdict's ID unique per attempt."""

    run_id: RunId
    task_id: TaskId
    lease_version: int
    step: int
    agent_role: str
    rationale: str = ""


class Supervisor(Protocol):
    """The gate. Agents can read a denial's reason but have no way to override it."""

    async def evaluate(self, context: ActionContext, call: ToolCall) -> tuple[VerdictId, Verdict]:
        """Decide one tool call, returning a durable verdict and its ID.

        Fails closed: any error or timeout while deciding yields a deny verdict rather than an
        exception, so a caller cannot mistake a supervisor failure for permission.

        Durable: the verdict is stored before this returns, so no call can run without a record.
        If the verdict cannot be stored, this raises a ``TransientError``, and the caller must not
        execute. Identical actions reuse a cached decision without calling the judge again, and
        each one still gets its own stored verdict.
        """
        ...


class VerdictLog(Protocol):
    """The audit trail of every supervisor decision, allowed or denied."""

    async def record(
        self, context: ActionContext, call: ToolCall, verdict: Verdict, *, latency_ms: float
    ) -> VerdictId:
        """Store a decision before anything acts on it, returning its deterministic ID.

        Idempotent on (task, lease version, step): if a verdict exists there, it is kept and its ID
        returned, so a retry cannot turn a stored deny into an allow.
        """
        ...

    async def stored(self, verdict_id: VerdictId) -> Verdict:
        """Read a stored decision. Raises ``NotFoundError`` if it does not exist."""
        ...


class ExecutionLog(Protocol):
    """The audit trail tying each executed call to the verdict that permitted it."""

    async def record(self, execution: ToolExecution) -> None:
        """Record that a call ran. Idempotent on (task, lease version, step).

        Rejects an execution unless its verdict is an allow for this same run, task, lease version,
        step, and call fingerprint. The database enforces this, so a record cannot claim approval
        given to a different action. It cannot prove the fingerprint is truthful, which is why only
        ``ToolGate`` calls this.
        """
        ...

    async def for_attempt(self, task_id: TaskId, lease_version: int) -> tuple[ToolExecution, ...]:
        """Every execution of one attempt, by step. How trusted code learns what was granted.

        Only allowed calls have records, so a denied call can never contribute a capability.
        """
        ...

    async def for_run(self, run_id: RunId) -> tuple[ToolExecution, ...]:
        """Every execution of a whole run, ordered deterministically by task, attempt, then step.

        A pure read of committed records, so trusted code can credit a hop from the productive
        execution that produced a finding's evidence, independent of which worker committed first.
        """
        ...


class ToolGate(Protocol):
    """The only route from an agent to the simulator. Agents are never handed a ``Simulator``."""

    async def run(self, context: ActionContext, call: ToolCall) -> GatedOutcome:
        """Evaluate ``call``, and execute that same value only if it is allowed.

        On a deny, nothing executes. On an allow, the output is stored as evidence and the execution
        recorded, with the fingerprint computed here from the call that ran, before this returns. If
        storing fails after execution, this raises a ``TransientError``. That is safe because the
        simulator has no side effects: the retried attempt runs it again under a new lease version.
        """
        ...
