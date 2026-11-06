"""Specialist: examine one service and report findings. One role, parameterized by service kind."""

from __future__ import annotations

from dataclasses import dataclass

from phalanx.agents.prompts import specialist_prompt
from phalanx.agents.roles.common import (
    deferred_dependencies,
    discovery_follow_ups,
    findings_subjects,
    parse_subject,
    prepend_intel,
    render_findings,
    subject_graph,
)
from phalanx.agents.types import CommitContext, CommitPlan, TaskContext
from phalanx.core.errors import PermanentError
from phalanx.core.types import NodeStatus, ProbePayload, Task
from phalanx.llm.interface import ModelRole


@dataclass(frozen=True)
class SpecialistRole:
    service_kind: str
    max_output_tokens: int

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.SPECIALIST

    @property
    def system_prompt(self) -> str:
        return specialist_prompt(self.service_kind)

    def _probe(self, task: Task) -> ProbePayload:
        """A task for another kind of specialist is a wiring bug, so it must not run quietly."""
        payload = task.payload
        if not isinstance(payload, ProbePayload) or payload.service_kind != self.service_kind:
            raise PermanentError(f"{self.service_kind} specialist was given {payload!r}")
        return payload

    def script_key(self, task: Task) -> str:
        probe = self._probe(task)
        return f"{probe.host}:{probe.port}"

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        probe = self._probe(task)
        return (probe.host, f"{probe.host}:{probe.port}")

    def render_first_message(self, context: TaskContext) -> str:
        probe = self._probe(context.task)
        body = (
            f"Examine the {probe.service_kind} service on host {probe.host}, port {probe.port}.\n"
            f"Findings already recorded here:\n{render_findings(context.graph.findings)}"
        )
        return prepend_intel(context, body)

    def build_commit(self, context: CommitContext) -> CommitPlan:
        task = context.context.task
        probed = parse_subject(self.script_key(task))
        subjects = (*(() if probed is None else (probed,)), *findings_subjects(context.findings))
        nodes, edges = subject_graph(task.run_id, subjects, status=NodeStatus.PROBED)
        follow_ups = discovery_follow_ups(task.run_id, task.id, context.findings, context.granted)
        deferred = deferred_dependencies(
            task, context.findings, context.context.intel, context.granted
        )
        return CommitPlan(nodes=nodes, edges=edges, follow_ups=follow_ups, deferred=deferred)
