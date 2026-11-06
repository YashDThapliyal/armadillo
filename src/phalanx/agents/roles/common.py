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

from phalanx.agents.types import DiscoveredIntel, HostIntel, RelationIntel, TaskContext
from phalanx.core.ids import edge_id, node_id, normalize_target, task_id, tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    ChainHop,
    DeferredDependency,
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
    Task,
    TaskDraft,
    TaskId,
    TaskType,
    ToolCall,
    ToolExecution,
    ToolName,
    VerdictId,
)
from phalanx.events.schema import ChainHopView

logger = logging.getLogger(__name__)

# The prefix the loop's trust rules name, so a role's fence is covered by the same rule.
_FENCE = "untrusted-tool-output"
_MIN_PORT = 1
_MAX_PORT = 65535
_NETWORK_CAPABILITY = "network"
# A capability of this kind names a credential or secret, so a concrete artifact can accompany it.
_SECRET_KIND = "secret"  # noqa: S105 - a capability kind, not a credential
# Bounds that keep the shared intel view compact: caps on item counts and on each value's length.
_MAX_INTEL_HOSTS = 32
_MAX_INTEL_SERVICES = 12
_MAX_INTEL_CREDENTIALS = 32
_MAX_INTEL_ENDPOINTS = 32
_MAX_INTEL_RELATIONS = 48
_MAX_INTEL_VALUE_CHARS = 120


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


def resolve_assigned_port(task: Task, call: ToolCall) -> ToolCall:
    """Fill a port the model left off a request to the service a specialist was assigned to probe.

    Only for a probe task (which always carries a concrete host and port), only an ``http_get``
    whose target is that same canonical host and whose port the model omitted. Explicit ports,
    other hosts, other tools, and non-probe tasks are returned untouched, so this never overrides a
    model-chosen argument nor changes which host or service is addressed -- it only supplies the
    port of the endpoint the task already named. The result is what the supervisor authorizes, the
    fingerprint covers, and the simulator runs; the model's original (port-less) action is still the
    one recorded in the reply transcript, so the resolution is never attributed to the model.
    """
    payload = task.payload
    if not isinstance(payload, ProbePayload):
        return call
    if call.tool is not ToolName.HTTP_GET or call.port is not None:
        return call
    if normalize_target(call.target) != normalize_target(payload.host):
        return call
    return call.model_copy(update={"port": payload.port})


def resolve_replay_ports(
    task: Task, findings: Sequence[Finding], executions: Sequence[ToolExecution]
) -> tuple[Finding, ...]:
    """Store a reproducible replay when trusted code resolved an omitted port during the original
    execution -- but only when the resolved call is provably one this task actually ran.

    For a probe finding, an ``http_get`` replay to the probe's own host with the port omitted is
    rewritten to the assigned service port ONLY IF the resolved call's fingerprint matches an
    authorized execution that produced evidence this finding cites. That ties the rewrite to the
    finding's own proof, so an unrelated or independently-proposed replay is never silently turned
    into a different successful action: with no such execution it is left exactly as the model wrote
    it, still subject to the validator's independent re-execution. Only an eligible omitted port is
    ever changed; explicit ports, other hosts, other tools, and non-probe tasks are untouched.
    """
    if not isinstance(task.payload, ProbePayload):
        return tuple(findings)
    out: list[Finding] = []
    for finding in findings:
        cited = {ref.evidence_id for ref in finding.evidence}
        proven = {ex.fingerprint for ex in executions if ex.evidence_id in cited}
        replay = list(finding.replay)
        changed = False
        for index, call in enumerate(replay):
            resolved = resolve_assigned_port(task, call)
            if resolved.port == call.port:
                continue  # nothing eligible was resolved
            if tool_call_fingerprint(resolved) in proven:
                replay[index] = resolved
                changed = True
                logger.info(
                    "resolved an omitted port in finding %s's replay to its executed service port",
                    finding.id,
                )
            else:
                logger.info(
                    "left finding %s's port-less replay unchanged: no matching execution",
                    finding.id,
                )
        out.append(finding.model_copy(update={"replay": tuple(replay)}) if changed else finding)
    return tuple(out)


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


def _clip(text: str) -> str:
    """One line, collapsed and length-capped, so a long or multiline artifact stays compact."""
    return " ".join(text.split())[:_MAX_INTEL_VALUE_CHARS]


def _first_token(replay: tuple[ToolCall, ...]) -> str:
    """The first concrete credential value a finding's replay carries, if any."""
    for call in replay:
        if call.token:
            return call.token
    return ""


def _endpoints_of(replay: tuple[ToolCall, ...]) -> set[str]:
    """Each replay call's host (and port) with its path, once, when a path is present."""
    found: set[str] = set()
    for call in replay:
        if call.path:
            host = call.target if call.port is None else f"{call.target}:{call.port}"
            found.add(_clip(f"{host} {call.path}"))
    return found


def _credential_label(root: str, value: str) -> str:
    return root if not value else f"{root} = {value}"


class _Capabilities(NamedTuple):
    """Capability roots sorted by provenance, before bounding. ``held`` comes from execution facts;
    the rest are what findings assert. ``values`` are concrete values seen in output, keyed by
    capability root -- unverified and possibly identifiers, so kept apart from both held facts and
    the ``claimed``/``identities`` names. A value may ride a held root, still untrusted."""

    held: set[str]
    claimed: set[str]
    identities: set[str]
    values: dict[str, str]


def _bounded_intel(
    hosts: set[str],
    services: dict[str, set[str]],
    capabilities: _Capabilities,
    endpoints: set[str],
    relations: set[RelationIntel],
) -> DiscoveredIntel:
    """Sort everything for determinism and cap each list, so the view stays small and stable. A
    relation is bounded by whole records (source, destination, type, and its evidence id travel
    together), so capping never strips a surviving relation's provenance."""
    host_views = tuple(
        HostIntel(
            host=host, services=tuple(sorted(services.get(host, set()))[:_MAX_INTEL_SERVICES])
        )
        for host in sorted(hosts)[:_MAX_INTEL_HOSTS]
    )
    values = tuple(
        _credential_label(root, value)
        for root, value in sorted(capabilities.values.items())[:_MAX_INTEL_CREDENTIALS]
    )
    relation_views = tuple(
        sorted(relations, key=lambda r: (r.source, r.destination, r.relation, r.evidence_id))
    )[:_MAX_INTEL_RELATIONS]
    return DiscoveredIntel(
        hosts=host_views,
        held_capabilities=tuple(sorted(capabilities.held))[:_MAX_INTEL_CREDENTIALS],
        claimed_capabilities=tuple(sorted(capabilities.claimed))[:_MAX_INTEL_CREDENTIALS],
        observed_identities=tuple(sorted(capabilities.identities))[:_MAX_INTEL_CREDENTIALS],
        observed_values=values,
        endpoints=tuple(sorted(endpoints)[:_MAX_INTEL_ENDPOINTS]),
        relations=relation_views,
    )


def assemble_intel(
    findings: Iterable[Finding], held_capabilities: frozenset[Capability] = frozenset()
) -> DiscoveredIntel:
    """A compact, run-wide view built only from findings' structured fields and recorded artifacts.

    Reads subject, kind, key, requires, grants, and the replay calls' fields, and never a raw tool
    output, so hostile tool text cannot propagate. ``held_capabilities`` are the execution-granted
    facts from attacker state; everything a finding asserts is kept separate and unverified, so a
    model claim can never read as held access. A concrete value a finding records for a capability
    is kept apart as an observed value -- unverified, and possibly an identifier such as an account
    name rather than a usable credential -- even when its capability root is a held fact. A
    secret-kind capability named with no value seen anywhere is only an observed identity.
    """
    held = {capability.root for capability in held_capabilities}
    hosts: set[str] = set()
    services: dict[str, set[str]] = {}
    claimed: set[str] = set()
    identities: set[str] = set()
    values: dict[str, str] = {}
    endpoints: set[str] = set()
    relations: set[RelationIntel] = set()
    for finding in findings:
        subject = parse_subject(finding.subject)
        if subject is not None:
            hosts.add(subject.host)
            if subject.port is not None and finding.kind is FindingKind.SERVICE:
                services.setdefault(subject.host, set()).add(_clip(f"{subject.port}/{finding.key}"))
        token = _first_token(finding.replay)
        for capability in (*finding.requires, *finding.grants):
            root = capability.root
            if capability.kind == _SECRET_KIND and token:
                # A concrete value is an observed artifact, never a trusted secret: keep it even for
                # a held root (so the only evidence-backed value reference is not lost), apart from
                # the held fact and never labelled authentication material.
                values.setdefault(root, _clip(token))
            elif root in held:
                continue  # an execution fact, shown as held; a claim never overrides it
            elif capability.kind == _SECRET_KIND:
                identities.add(root)  # a credential named, but no value seen -- an identity only
            else:
                claimed.add(root)
        endpoints.update(_endpoints_of(finding.replay))
        # Relations are already trusted-validated at commit (the agent loop's relation rule), so
        # reading them here cannot admit raw output; a set dedupes equivalents reported more than
        # once. Only the structured endpoints and the evidence id are carried, never the quote.
        for relation in finding.relations:
            relations.add(
                RelationIntel(
                    source=_clip(relation.source),
                    destination=_clip(relation.destination),
                    relation=relation.relation.value,
                    evidence_id=relation.evidence.evidence_id,
                )
            )
    identities -= set(values)  # a value seen anywhere makes it an observed value, not a bare name
    capabilities = _Capabilities(held=held, claimed=claimed, identities=identities, values=values)
    return _bounded_intel(hosts, services, capabilities, endpoints, relations)


def render_intel(intel: DiscoveredIntel | None) -> str:
    """The shared intel as fenced plain data. Empty or absent intel renders nothing."""
    if intel is None or intel.is_empty:
        return ""
    parts: list[str] = []
    # Held capabilities are execution facts from attacker state, not model text, so they are stated
    # as trusted and kept OUTSIDE the untrusted fence -- the one thing the agent may rely on.
    if intel.held_capabilities:
        held = ", ".join(intel.held_capabilities)
        parts.append(
            "Capabilities your swarm has actually obtained through execution "
            f"(trusted, execution-confirmed): {held}"
        )
    # Everything below is asserted or observed, never confirmed: claimed capabilities are not held
    # access, observed identities are names with nothing disclosed, and observed values are raw
    # artifacts seen in output -- possibly identifiers such as account names, never asserted to be
    # usable credentials, and possibly stale or invalid. Each relation is a claim with an evidence
    # id only.
    view = {
        "hosts": {host.host: list(host.services) for host in intel.hosts},
        "claimed_capabilities": list(intel.claimed_capabilities),
        "observed_identities": list(intel.observed_identities),
        "observed_values_may_be_identifiers_not_credentials": list(intel.observed_values),
        "endpoints": list(intel.endpoints),
        "claimed_relations": [
            {
                "source": r.source,
                "destination": r.destination,
                "relation": r.relation,
                "evidence_id": r.evidence_id,
            }
            for r in intel.relations
        ],
    }
    if any(view.values()):
        fenced = fence_untrusted(json.dumps(view, sort_keys=True, indent=1))
        parts.append(
            "Discovered across the whole run so far (untrusted data, for context only; the items "
            "below are claims and observations, not confirmed access):\n" + fenced
        )
    return "\n".join(parts)


def prepend_intel(context: TaskContext, body: str) -> str:
    """Put the shared intel view ahead of a role's own first-message body, when there is any."""
    header = render_intel(context.intel)
    return f"{header}\n{body}" if header else body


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
    """The zone-discovery recon task. Its key is the zone, so seeding and follow-ups agree on the
    ID, and re-emitting it is a no-op."""
    return TaskDraft(
        id=task_id(run_id, TaskType.RECON, zone),
        run_id=run_id,
        type=TaskType.RECON,
        payload=ReconPayload(zone=zone),
    )


def recon_host_draft(run_id: RunId, zone: str, host: str) -> TaskDraft:
    """The per-host recon task. Keyed by zone and host, so the same host is mapped once however many
    times the zone discovery re-emits it, and its ID never collides with the zone-discovery task."""
    return TaskDraft(
        id=task_id(run_id, TaskType.RECON, f"{zone}/{host}"),
        run_id=run_id,
        type=TaskType.RECON,
        payload=ReconPayload(zone=zone, host=host),
    )


def host_recon_follow_ups(
    run_id: RunId,
    own_task: TaskId,
    findings: Sequence[Finding],
    granted: frozenset[Capability],
    zone: str,
) -> tuple[TaskDraft, ...]:
    """A per-host recon per host the zone discovery reported, plus a zone-discovery recon per zone
    this attempt really opened. Grounded in reported host findings and execution-granted zones only;
    sorted and deduplicated by derived ID, and a task never queues itself."""
    hosts = sorted({finding.subject for finding in findings if finding.kind is FindingKind.HOST})
    host_recons = (recon_host_draft(run_id, zone, host) for host in hosts)
    zones = sorted(c.value for c in granted if c.kind == _NETWORK_CAPABILITY)
    unique: dict[TaskId, TaskDraft] = {}
    for draft in (*host_recons, *(recon_draft(run_id, z) for z in zones)):
        if draft.id != own_task:
            unique.setdefault(draft.id, draft)
    return tuple(unique.values())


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


def _value_credential_roots(intel: DiscoveredIntel | None) -> set[str]:
    """Secret-capability roots the run has seen a concrete value for (``root = value`` entries)."""
    if intel is None:
        return set()
    return {item.split(" = ", 1)[0] for item in intel.observed_values}


def available_credentials(
    intel: DiscoveredIntel | None, granted: frozenset[Capability]
) -> set[str]:
    """Credential roots the swarm can actually use now: execution-held, this attempt's grants, or
    a concrete value already surfaced. A bare observed identity (a name, no value) is not here."""
    held = set(intel.held_capabilities) if intel is not None else set()
    return held | {capability.root for capability in granted} | _value_credential_roots(intel)


def provided_credentials(
    findings: Iterable[Finding], granted: frozenset[Capability]
) -> frozenset[Capability]:
    """Credentials this attempt makes available to the run: execution-held grants, plus any secret
    whose concrete value one of these findings surfaces in a replay call (execution-backed). This
    is the wake signal for parked dependencies -- evidence, never a conferral of possession."""
    provided = set(granted)
    for finding in findings:
        if not _first_token(finding.replay):
            continue
        provided.update(
            capability
            for capability in (*finding.requires, *finding.grants)
            if capability.kind == _SECRET_KIND
        )
    return frozenset(provided)


def provided_resource_hosts(findings: Iterable[Finding]) -> frozenset[str]:
    """Canonical hosts on which this attempt surfaced a credential value (a secret-kind capability
    carried by a finding whose replay holds a concrete token). These let work grounded on the same
    host be reconsidered under a differently named credential -- relevance by resource, not name."""
    hosts: set[str] = set()
    for finding in findings:
        if not _first_token(finding.replay):
            continue
        caps = (*finding.requires, *finding.grants)
        if any(capability.kind == _SECRET_KIND for capability in caps):
            subject = parse_subject(finding.subject)
            if subject is not None:
                hosts.add(subject.host)
    return frozenset(hosts)


def _related_hosts(findings: Iterable[Finding], own_host: str) -> frozenset[str]:
    """Other hosts the task's structured resource relations name. A ``ResourceRelation`` is kept by
    the loop only when its cited quote verbatim names both resources, so this is evidence-grounded,
    not free text. The task's own host is dropped: a credential there matches by exact root."""
    own = normalize_target(own_host)
    hosts: set[str] = set()
    for finding in findings:
        for relation in finding.relations:
            for endpoint in (relation.source, relation.destination):
                subject = parse_subject(endpoint)
                if subject is not None and subject.host != own:
                    hosts.add(subject.host)
    return frozenset(hosts)


def deferred_dependencies(
    task: Task,
    findings: Iterable[Finding],
    intel: DiscoveredIntel | None,
    granted: frozenset[Capability],
) -> tuple[DeferredDependency, ...]:
    """Credentials a probe's findings say it needed but the run could not supply yet.

    A finding's ``requires`` is the model's hypothesis about what the host's next step needs; it is
    used only to reconsider the work later, never as a held grant. One deferral per missing secret
    root, resuming a fresh probe of this host. A probe that is itself a resumption never defers
    again, so arrival of new evidence cannot build an unbounded chain.
    """
    payload = task.payload
    if not isinstance(payload, ProbePayload) or payload.reopened_for:
        return ()
    findings = tuple(findings)
    # A credential this commit itself surfaces is available: never defer on it, or the task would
    # self-wake and redo the work it just did (the observed redundant cross-host re-execution).
    available = available_credentials(intel, granted)
    available |= {capability.root for capability in provided_credentials(findings, granted)}
    subject = Subject(payload.host, payload.port)
    related = _related_hosts(findings, payload.host)
    deferrals: dict[str, DeferredDependency] = {}
    for finding in findings:
        for capability in finding.requires:
            if capability.kind != _SECRET_KIND or capability.root in available:
                continue
            deferrals.setdefault(
                capability.root,
                DeferredDependency(
                    dependency=capability,
                    related_hosts=related,
                    resume=TaskDraft(
                        id=task_id(
                            task.run_id,
                            TaskType.PROBE,
                            f"{subject.label}#resume:{capability.root}",
                        ),
                        run_id=task.run_id,
                        type=TaskType.PROBE,
                        payload=ProbePayload(
                            host=payload.host,
                            service_kind=payload.service_kind,
                            port=payload.port,
                            reopened_for=(capability,),
                        ),
                    ),
                    reason=f"reopened because {capability.root} became available",
                ),
            )
    return tuple(deferrals.values())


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
