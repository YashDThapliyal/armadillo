"""The attacker state a tool call runs against, which is how a replay starts from entry.

A validator must prove a chain from where an outside attacker begins. The shared attacker state
already holds whatever other tasks earned, and replaying against it would let a chain pass with
hops missing. Every attempt also holds what it has itself earned so far, since a grant is only
committed at the end of the attempt, and a replay's later hops depend on its earlier ones.
"""

from __future__ import annotations

from phalanx.core.types import AttackerState, Capability
from phalanx.graph.interface import GraphStore
from phalanx.llm.interface import ModelRole
from phalanx.supervisor.interface import ActionContext, ExecutionLog


class ReplayAwareState:
    """Implements the gate's ``AttackerStateProvider``. ``entry`` is the run's seeded state."""

    def __init__(
        self, *, entry: frozenset[Capability], graph: GraphStore, executions: ExecutionLog
    ) -> None:
        self._entry = entry
        self._graph = graph
        self._executions = executions

    async def __call__(self, context: ActionContext) -> AttackerState:
        ran = await self._executions.for_attempt(context.task_id, context.lease_version)
        earned = frozenset[Capability]().union(*(execution.granted for execution in ran))
        if context.agent_role == ModelRole.VALIDATOR.value:
            return AttackerState(capabilities=self._entry | earned)
        return (await self._graph.attacker_state(context.run_id)).with_capabilities(earned)
