"""The supervisor contract: the gate every tool call passes before it executes."""

from __future__ import annotations

from typing import Protocol

from phalanx.core.types import (
    Frozen,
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


class ExecutionLog(Protocol):
    """The audit trail tying each executed call to the verdict that permitted it."""

    async def record(self, execution: ToolExecution) -> None:
        """Record that a call ran. Idempotent on (task, lease version, step).

        Rejects an execution unless its verdict is an allow for this same run, task, lease version,
        and step. The database enforces this, so "no action without approval" holds even against a
        buggy caller. The record stores no call of its own: what ran is what the verdict approved.
        """
        ...
