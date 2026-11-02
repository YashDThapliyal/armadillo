"""What the roles share: reading a subject, fencing hostile text, and building follow-ups.

Everything here is pure. A finding's text and subject derive from hostile tool output, so a subject
that cannot be read produces no node and no task, rather than an error that would lose the commit.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Iterable, Sequence
from typing import NamedTuple

from phalanx.core.ids import edge_id, node_id, normalize_target, task_id
from phalanx.core.types import (
    Capability,
    ChainHop,
    EdgeId,
    EdgeKind,
    EvidenceId,
    Finding,
    FindingKind,
    GraphEdge,
    GraphNode,
    NodeId,
    NodeKind,
    NodeStatus,
    ProbePayload,
    ReconPayload,
    RunId,
    TaskDraft,
    TaskId,
    TaskType,
    ToolCall,
    VerdictId,
)
from phalanx.events.schema import ChainHopView

logger = logging.getLogger(__name__)

# The prefix the loop's trust rules name, so a role's fence is covered by the same rule.
_FENCE = "untrusted-tool-output"
_MIN_PORT = 1
_MAX_PORT = 65535
_NETWORK_CAPABILITY = "network"


class Subject(NamedTuple):
    """A finding's subject, read as a host and optionally a port."""

    host: str
    port: int | None

    @property
    def label(self) -> str:
        return self.host if self.port is None else f"{self.host}:{self.port}"


def parse_subject(subject: str) -> Subject | None:
    """``host`` or ``host:port``, normalized like a tool target. None if it names nothing."""
    normalized = normalize_target(subject)
    if not normalized:
        return None
    host, separator, tail = normalized.rpartition(":")
    if separator and host and tail.isascii() and tail.isdigit():
        port = int(tail)
        if _MIN_PORT <= port <= _MAX_PORT:
            return Subject(host, port)
    return Subject(normalized, None)


def fence_untrusted(text: str) -> str:
    """Wrap text in a fence named after its own SHA-256, which the text cannot contain."""
    digest = hashlib.sha256(text.encode("utf-8")).hexdigest()
    tag = f"{_FENCE}-{digest}"
    return f"<{tag}>\n{text}\n</{tag}>"


def render_findings(findings: Iterable[Finding]) -> str:
    """Findings as fenced JSON, in a stable form, since all of their text may be hostile."""
    views = [
        {
            "id": finding.id,
            "kind": finding.kind.value,
            "subject": finding.subject,
            "key": finding.key,
            "title": finding.title,
            "detail": finding.detail,
            "requires": sorted(capability.root for capability in finding.requires),
            "grants": sorted(capability.root for capability in finding.grants),
        }
        for finding in findings
    ]
    return fence_untrusted(json.dumps(views, sort_keys=True, indent=1))


def render_call(call: ToolCall) -> dict[str, object]:
    return call.model_dump(mode="json", exclude_none=True)


def _node(
    run_id: RunId, kind: NodeKind, label: str, status: NodeStatus, zone: str | None
) -> GraphNode:
    return GraphNode(
        id=node_id(run_id, kind, label),
        run_id=run_id,
        kind=kind,
        label=label,
        status=status,
        zone=zone,
    )


def _runs_on(run_id: RunId, service: NodeId, host: NodeId) -> GraphEdge:
    return GraphEdge(
        id=edge_id(run_id, EdgeKind.RUNS_ON, service, host),
        run_id=run_id,
        kind=EdgeKind.RUNS_ON,
        src=service,
        dst=host,
    )


def subject_graph(
    run_id: RunId,
    subjects: Iterable[Subject],
    *,
    status: NodeStatus,
    zone: str | None = None,
) -> tuple[tuple[GraphNode, ...], tuple[GraphEdge, ...]]:
    """Each subject's host, its service if it has a port, and the edge between them, once each."""
    nodes: dict[NodeId, GraphNode] = {}
    edges: dict[EdgeId, GraphEdge] = {}
    for subject in subjects:
        host = _node(run_id, NodeKind.HOST, subject.host, status, zone)
        nodes[host.id] = host
        if subject.port is not None:
            service = _node(run_id, NodeKind.SERVICE, subject.label, status, zone)
            nodes[service.id] = service
            edge = _runs_on(run_id, service.id, host.id)
            edges[edge.id] = edge
    return tuple(nodes.values()), tuple(edges.values())


def findings_subjects(findings: Iterable[Finding]) -> tuple[Subject, ...]:
    parsed = (parse_subject(finding.subject) for finding in findings)
    return tuple(subject for subject in parsed if subject is not None)


def recon_draft(run_id: RunId, zone: str) -> TaskDraft:
    """The recon task for a zone. Its key is the zone, so seeding and follow-ups agree on the ID."""
    return TaskDraft(
        id=task_id(run_id, TaskType.RECON, zone),
        run_id=run_id,
        type=TaskType.RECON,
        payload=ReconPayload(zone=zone),
    )


def probe_draft(run_id: RunId, subject: Subject, service_kind: str) -> TaskDraft | None:
    """The probe of one service, or None without a port. Keyed by host and port, not by kind, so
    a service is probed once even if two reports disagree about what it is.
    """
    if subject.port is None:
        return None
    return TaskDraft(
        id=task_id(run_id, TaskType.PROBE, subject.label),
        run_id=run_id,
        type=TaskType.PROBE,
        payload=ProbePayload(host=subject.host, service_kind=service_kind, port=subject.port),
    )


def _probe_for(finding: Finding) -> TaskDraft | None:
    subject = parse_subject(finding.subject)
    service_kind = normalize_target(finding.key)
    draft = None
    if subject is not None and service_kind:
        draft = probe_draft(finding.run_id, subject, service_kind)
    if draft is None:
        logger.warning("service finding %s has no usable host:port or kind", finding.id)
    return draft


def discovery_follow_ups(
    run_id: RunId,
    own_task: TaskId,
    findings: Sequence[Finding],
    granted: frozenset[Capability],
) -> tuple[TaskDraft, ...]:
    """A probe per service found, and a recon per zone this attempt really opened.

    Sorted, so a report's order cannot decide which draft wins when two share an ID. ``granted``
    comes from the execution log, so a model's claim cannot open a zone. A task never queues itself.
    """
    services = sorted(
        (finding for finding in findings if finding.kind is FindingKind.SERVICE),
        key=lambda finding: (finding.subject, finding.key),
    )
    probes = (draft for draft in map(_probe_for, services) if draft is not None)
    zones = sorted(c.value for c in granted if c.kind == _NETWORK_CAPABILITY)
    unique: dict[TaskId, TaskDraft] = {}
    for draft in (*probes, *(recon_draft(run_id, zone) for zone in zones)):
        if draft.id != own_task:
            unique.setdefault(draft.id, draft)
    return tuple(unique.values())


def hop_view(
    run_id: RunId,
    hop: ChainHop,
    finding: Finding,
    evidence_ids: tuple[EvidenceId, ...],
    verdict_id: VerdictId | None,
) -> ChainHopView:
    """A hop as the UI shows it. Its node is the finding's subject, as ``subject_graph`` writes it.

    A subject that cannot be read cannot reach a hop, because chain search skips such findings.
    """
    subject = parse_subject(finding.subject) or Subject(finding.subject, None)
    kind = NodeKind.HOST if subject.port is None else NodeKind.SERVICE
    return ChainHopView(
        finding_id=finding.id,
        title=finding.title,
        node_id=node_id(run_id, kind, subject.label),
        tool=hop.call.tool,
        target=hop.call.target,
        evidence_ids=evidence_ids,
        verdict_id=verdict_id,
    )
