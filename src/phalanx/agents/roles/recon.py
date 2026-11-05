"""Recon maps a target incrementally.

A zone-discovery task (no host) enumerates the zone's hosts and fans out a bounded per-host recon
task for each, so a host's services -- and the specialist probes they justify -- publish as soon as
that host's own recon commits, without waiting for the rest of the zone. A per-host task (a host)
maps that one host's services and queues a probe per service, exactly as the single-task recon did
for every host before. Each task still commits atomically under its own lease; the only change is
how finely the work is divided.
"""

from __future__ import annotations

from dataclasses import dataclass

from phalanx.agents.prompts import RECON_PROMPT
from phalanx.agents.roles.common import (
    discovery_follow_ups,
    findings_subjects,
    host_recon_follow_ups,
    prepend_intel,
    subject_graph,
)
from phalanx.agents.types import CommitContext, CommitPlan, TaskContext
from phalanx.core.errors import PermanentError
from phalanx.core.types import NodeStatus, ReconPayload, Task
from phalanx.llm.interface import ModelRole


def _payload(task: Task) -> ReconPayload:
    if not isinstance(task.payload, ReconPayload):
        raise PermanentError(f"recon cannot run a {task.type.value} task")
    return task.payload


@dataclass(frozen=True)
class ReconRole:
    max_output_tokens: int

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.RECON

    @property
    def system_prompt(self) -> str:
        return RECON_PROMPT

    def script_key(self, task: Task) -> str:
        payload = _payload(task)
        return payload.zone if not payload.host else f"{payload.zone}/{payload.host}"

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        """Nothing: what a target holds is what the scan says, not what is already recorded."""
        return ()

    def render_first_message(self, context: TaskContext) -> str:
        payload = _payload(context.task)
        if payload.host:
            body = f"Map host: {payload.host} (zone {payload.zone}). List its services."
        else:
            body = f"Map zone: {payload.zone}. List its hosts; each host is mapped by its own task."
        return prepend_intel(context, body)

    def build_commit(self, context: CommitContext) -> CommitPlan:
        task = context.context.task
        payload = _payload(task)
        nodes, edges = subject_graph(
            task.run_id,
            findings_subjects(context.findings),
            status=NodeStatus.DISCOVERED,
            zone=payload.zone,
        )
        if payload.host:
            # Per-host recon: this host's services justify specialist probes, and a real grant may
            # open a new zone, exactly as the old single-task recon's follow-ups did.
            follow_ups = discovery_follow_ups(
                task.run_id, task.id, context.findings, context.granted
            )
        else:
            # Zone discovery: fan out one per-host recon per reported host (and expand any zone a
            # real grant opened). Probes come later, from each host's own recon.
            follow_ups = host_recon_follow_ups(
                task.run_id, task.id, context.findings, context.granted, payload.zone
            )
        return CommitPlan(nodes=nodes, edges=edges, follow_ups=follow_ups)
