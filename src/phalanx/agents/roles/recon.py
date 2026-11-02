"""Recon: map a zone into host and service findings, and queue a probe per service."""

from __future__ import annotations

from dataclasses import dataclass

from phalanx.agents.prompts import RECON_PROMPT
from phalanx.agents.roles.common import discovery_follow_ups, findings_subjects, subject_graph
from phalanx.agents.types import CommitContext, CommitPlan, TaskContext
from phalanx.core.errors import PermanentError
from phalanx.core.types import NodeStatus, ReconPayload, Task
from phalanx.llm.interface import ModelRole


def _zone(task: Task) -> str:
    if not isinstance(task.payload, ReconPayload):
        raise PermanentError(f"recon cannot run a {task.type.value} task")
    return task.payload.zone


@dataclass(frozen=True)
class ReconRole:
    max_output_tokens: int

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.RECON

    @property
    def system_prompt(self) -> str:
        return RECON_PROMPT

    @property
    def needs_every_decision(self) -> bool:
        return False

    def script_key(self, task: Task) -> str:
        return _zone(task)

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        """Nothing: what a zone holds is what the scan says, not what is already recorded."""
        return ()

    def render_first_message(self, context: TaskContext) -> str:
        return f"Map zone: {_zone(context.task)}"

    def build_commit(self, context: CommitContext) -> CommitPlan:
        task = context.context.task
        nodes, edges = subject_graph(
            task.run_id,
            findings_subjects(context.findings),
            status=NodeStatus.DISCOVERED,
            zone=_zone(task),
        )
        follow_ups = discovery_follow_ups(task.run_id, task.id, context.findings, context.granted)
        return CommitPlan(nodes=nodes, edges=edges, follow_ups=follow_ups)
