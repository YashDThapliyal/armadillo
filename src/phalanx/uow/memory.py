"""The in-memory fake database, and the unit of work that commits to it.

``MemoryState`` plays the role of the Postgres database: one object per test, passed explicitly into
every memory store, so a fake queue and a fake unit of work see the same rows. Records are frozen,
so a change replaces a table entry and never edits a record in place.

It lives here because a commit is the one operation that spans every table. The row-level functions
below are what the stores and the commit have in common, and they enforce the rules that
``migrations/0001_initial.sql`` enforces: foreign keys, unique keys, and check constraints.

Atomicity: every operation runs inside ``MemoryState.transaction`` and validates everything before
it applies anything, and applying cannot fail, so there is nothing to roll back.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Hashable, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import datetime
from typing import Any

from phalanx.core.errors import (
    EvidenceNotFoundError,
    FindingRejectedError,
    LeaseLostError,
    NotFoundError,
    PermanentError,
)
from phalanx.core.types import (
    Capability,
    Chain,
    ChainId,
    ChainStatus,
    DeadLetter,
    EdgeId,
    Event,
    EventDraft,
    Evidence,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    GraphEdge,
    GraphNode,
    Lease,
    NodeId,
    Run,
    RunId,
    Task,
    TaskDraft,
    TaskId,
    TaskStatus,
    TaskType,
    ToolCall,
    ToolExecution,
    Verdict,
    VerdictId,
)
from phalanx.uow.interface import (
    CheckpointCommit,
    CheckpointResult,
    CommitResult,
    TaskCommit,
    UnitOfWork,
)

Clock = Callable[[], datetime]
ExecutionKey = tuple[TaskId, int, int]


@dataclass(frozen=True)
class DeferredRow:
    """A parked dependency: the capability waited on, the bounded follow-up, and how often it has
    fired. Keyed in ``MemoryState`` by ``(run_id, resume.id)``, so re-deferring the same work is one
    row and two consumers waiting on one capability keep separate budgets."""

    dependency_root: str
    resume: TaskDraft
    resumptions_used: int = 0
    max_resumptions: int = 1
    related_hosts: frozenset[str] = frozenset()


@dataclass
class MemoryState:
    """Every table of the fake database. Dict insertion order stands in for ``created_at`` order."""

    clock: Clock
    runs: dict[RunId, Run] = field(default_factory=dict)
    tasks: dict[TaskId, Task] = field(default_factory=dict)
    dead_letters: dict[TaskId, DeadLetter] = field(default_factory=dict)
    evidence: dict[tuple[RunId, EvidenceId], Evidence] = field(default_factory=dict)
    findings: dict[FindingId, Finding] = field(default_factory=dict)
    checkpointed_findings: set[tuple[RunId, TaskId, FindingId]] = field(default_factory=set)
    nodes: dict[NodeId, GraphNode] = field(default_factory=dict)
    edges: dict[EdgeId, GraphEdge] = field(default_factory=dict)
    capabilities: dict[RunId, frozenset[Capability]] = field(default_factory=dict)
    chains: dict[ChainId, Chain] = field(default_factory=dict)
    verdicts: dict[VerdictId, Verdict] = field(default_factory=dict)
    # The call each verdict decided, kept beside the verdict so the execution log can recover the
    # real executed action by verdict_id -- the in-memory analogue of the verdicts.call column.
    verdict_calls: dict[VerdictId, ToolCall] = field(default_factory=dict)
    executions: dict[ExecutionKey, ToolExecution] = field(default_factory=dict)
    events: list[Event] = field(default_factory=list)
    event_keys: set[tuple[RunId, str]] = field(default_factory=set)
    deferred_work: dict[tuple[RunId, TaskId], DeferredRow] = field(default_factory=dict)
    # Capability roots made available (held or value-surfaced) across a run, so a dependency that
    # registers after its evidence arrived still sees it. Held caps alone would miss a surfaced
    # credential value, so this is kept apart from ``capabilities``.
    provided: dict[RunId, set[str]] = field(default_factory=dict)
    # Hosts on which a credential has been surfaced, for evidence-grounded reconsideration of work
    # grounded on the same host under a different credential name.
    provided_resources: dict[RunId, set[str]] = field(default_factory=dict)
    open_transactions: set[int] = field(default_factory=set)
    last_tx: int = 0
    last_seq: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        """Serialize access, and suspend once as a real round trip would.

        The suspension lets concurrent callers interleave here as they would against a database, so
        races in the code under test can show up. It happens before the body, and bodies do not
        await, so a cancellation can never land between validating and applying.
        """
        async with self._lock:
            await asyncio.sleep(0)
            yield


# Foreign keys and unique keys
def require_run(state: MemoryState, run_id: RunId) -> None:
    if run_id not in state.runs:
        raise NotFoundError(f"run {run_id} does not exist")


def require_task_in_run(state: MemoryState, run_id: RunId, task_id: TaskId) -> None:
    task = state.tasks.get(task_id)
    if task is None or task.run_id != run_id:
        raise NotFoundError(f"task {task_id} does not exist in run {run_id}")


def _require_unique(
    existing: Iterable[tuple[Hashable, str]], incoming: Iterable[tuple[Hashable, str]]
) -> None:
    """An ID and a natural identity belong to each other, in both directions.

    One identity may not be held by two IDs, which is the schema's unique key. One ID may not name
    two identities, which is the check Postgres makes after its insert hits a conflict.
    """
    owners = dict(existing)
    identities = {row_id: key for key, row_id in owners.items()}
    for key, row_id in incoming:
        if owners.setdefault(key, row_id) != row_id:
            raise PermanentError(f"{key} already exists under ID {owners[key]}, not {row_id}")
        if identities.setdefault(row_id, key) != key:
            raise PermanentError(f"ID {row_id} already names {identities[row_id]}, not {key}")


# Tasks
def _has_pending_chain_search(state: MemoryState, run_id: RunId) -> bool:
    return any(
        task.run_id == run_id
        and task.type is TaskType.CHAIN_SEARCH
        and task.status is TaskStatus.PENDING
        for task in state.tasks.values()
    )


def check_task_draft(state: MemoryState, draft: TaskDraft, max_attempts: int) -> None:
    require_run(state, draft.run_id)
    if max_attempts < 1:
        raise PermanentError(f"max_attempts must be at least 1, got {max_attempts}")


def insert_task(state: MemoryState, draft: TaskDraft, max_attempts: int) -> bool:
    """Insert a checked draft unless its ID exists or it coalesces, returning whether it did."""
    if draft.id in state.tasks:
        return False
    if draft.type is TaskType.CHAIN_SEARCH and _has_pending_chain_search(state, draft.run_id):
        return False
    state.tasks[draft.id] = Task(
        id=draft.id,
        run_id=draft.run_id,
        type=draft.type,
        payload=draft.payload,
        max_attempts=max_attempts,
        created_at=state.clock(),
    )
    return True


def replace_task(state: MemoryState, task: Task, **changes: Any) -> Task:
    """Store a changed copy, re-validated so a fake cannot reach a state the schema would refuse."""
    updated = Task.model_validate({**task.model_dump(), **changes})
    state.tasks[task.id] = updated
    return updated


def finish_task(state: MemoryState, task: Task, status: TaskStatus, **changes: Any) -> Task:
    """Give up the lease and move to a status without one."""
    return replace_task(
        state, task, status=status, lease_owner=None, lease_expires_at=None, **changes
    )


def return_task(state: MemoryState, task: Task, **changes: Any) -> Task:
    """Hand a leased task back. A chain search the index will not let return is superseded."""
    blocked = task.type is TaskType.CHAIN_SEARCH and _has_pending_chain_search(state, task.run_id)
    status = TaskStatus.SUPERSEDED if blocked else TaskStatus.PENDING
    return finish_task(state, task, status, **changes)


def bury_task(state: MemoryState, task: Task, reason: str) -> None:
    """Move a task to the dead letters, with its status change."""
    finish_task(state, task, TaskStatus.DEAD, last_error=reason)
    state.dead_letters[task.id] = DeadLetter(
        task_id=task.id, run_id=task.run_id, attempts=task.attempts, reason=reason
    )


def fenced_task(state: MemoryState, lease: Lease) -> Task:
    """The task, if this lease still holds it. Expiry alone does not fence: a new claim does."""
    task = state.tasks.get(lease.task_id)
    if (
        task is None
        or task.status is not TaskStatus.LEASED
        or task.lease_version != lease.lease_version
    ):
        raise LeaseLostError(lease.task_id, lease.lease_version)
    return task


# Graph
def check_nodes(state: MemoryState, nodes: Sequence[GraphNode]) -> None:
    for node in nodes:
        require_run(state, node.run_id)
    _require_unique(
        (((n.run_id, n.kind, n.label), n.id) for n in state.nodes.values()),
        (((n.run_id, n.kind, n.label), n.id) for n in nodes),
    )


def merge_node(state: MemoryState, node: GraphNode) -> None:
    """Status only moves forward, and a merge with no zone does not erase a known one."""
    existing = state.nodes.get(node.id)
    if existing is None:
        state.nodes[node.id] = node
        return
    status = node.status if node.status.rank > existing.status.rank else existing.status
    state.nodes[node.id] = existing.model_copy(
        update={"status": status, "zone": existing.zone or node.zone}
    )


def check_edges(
    state: MemoryState,
    edges: Sequence[GraphEdge],
    incoming_nodes: Mapping[NodeId, GraphNode] | None = None,
) -> None:
    """Both endpoints must exist in the edge's own run, possibly among nodes about to be written."""
    pending = incoming_nodes or {}
    for edge in edges:
        for endpoint in (edge.src, edge.dst):
            node = pending.get(endpoint) or state.nodes.get(endpoint)
            if node is None or node.run_id != edge.run_id:
                raise NotFoundError(f"edge {edge.id} names missing node {endpoint}")
    _require_unique(
        (((e.run_id, e.kind, e.src, e.dst), e.id) for e in state.edges.values()),
        (((e.run_id, e.kind, e.src, e.dst), e.id) for e in edges),
    )


def insert_edge(state: MemoryState, edge: GraphEdge) -> None:
    state.edges.setdefault(edge.id, edge)


def add_capabilities(state: MemoryState, run_id: RunId, granted: frozenset[Capability]) -> None:
    state.capabilities[run_id] = state.capabilities.get(run_id, frozenset()) | granted


# Findings
def _check_citation(state: MemoryState, run_id: RunId, citation: EvidenceRef) -> None:
    stored = state.evidence.get((run_id, citation.evidence_id))
    if stored is None:
        raise EvidenceNotFoundError(f"evidence {citation.evidence_id} is not in run {run_id}")
    if citation.quote not in stored.content:
        raise FindingRejectedError(f"quote is not in evidence {citation.evidence_id}")


def _check_findings(state: MemoryState, findings: Sequence[Finding]) -> None:
    for finding in findings:
        require_task_in_run(state, finding.run_id, finding.reported_by)
        for citation in finding.evidence:
            _check_citation(state, finding.run_id, citation)
    _require_unique(
        (((f.run_id, f.kind, f.subject, f.key), f.id) for f in state.findings.values()),
        (((f.run_id, f.kind, f.subject, f.key), f.id) for f in findings),
    )


def _merged_citations(*groups: Iterable[EvidenceRef]) -> tuple[EvidenceRef, ...]:
    """The union, in the order of the schema's key, so a finding reads the same every time."""
    unique = {citation for group in groups for citation in group}
    return tuple(sorted(unique, key=lambda c: (c.evidence_id, c.quote)))


def _merge_finding(state: MemoryState, finding: Finding) -> bool:
    """Insert a finding, or union its citations into the row that is otherwise append-only."""
    existing = state.findings.get(finding.id)
    base = existing or finding
    citations = _merged_citations(base.evidence, finding.evidence)
    state.findings[finding.id] = base.model_copy(update={"evidence": citations})
    return existing is None


# Chains
def _check_chains(
    state: MemoryState, chains: Sequence[Chain], incoming: Mapping[FindingId, Finding]
) -> None:
    for chain in chains:
        require_run(state, chain.run_id)
        for hop in chain.hops:
            finding = incoming.get(hop.finding_id) or state.findings.get(hop.finding_id)
            if finding is None or finding.run_id != chain.run_id:
                raise NotFoundError(f"chain {chain.id} names missing finding {hop.finding_id}")


def _merge_chain(state: MemoryState, chain: Chain) -> None:
    """Only a proposed chain can change, and only to a decision, so a decision is final and its
    proof is never erased. Proposing a chain again changes nothing, as in the database.
    """
    existing = state.chains.get(chain.id)
    decides = existing is not None and existing.status is ChainStatus.PROPOSED
    if existing is None or (decides and chain.status is not ChainStatus.PROPOSED):
        state.chains[chain.id] = chain


# Events
def check_events(state: MemoryState, drafts: Sequence[EventDraft]) -> None:
    for draft in drafts:
        require_run(state, draft.run_id)


def next_tx(state: MemoryState) -> int:
    state.last_tx += 1
    return state.last_tx


def append_event(state: MemoryState, draft: EventDraft, tx: int) -> None:
    """Append unless the dedupe key was seen. Validating the event copies the payload."""
    if draft.dedupe_key is not None:
        key = (draft.run_id, draft.dedupe_key)
        if key in state.event_keys:
            return
        state.event_keys.add(key)
    state.last_seq += 1
    state.events.append(
        Event(
            run_id=draft.run_id,
            type=draft.type,
            payload=draft.payload,
            dedupe_key=draft.dedupe_key,
            tx=tx,
            seq=state.last_seq,
            occurred_at=state.clock(),
        )
    )


# Deferred-dependency resumption
def _wake_deferred(state: MemoryState, key: tuple[RunId, TaskId], max_attempts: int) -> int:
    """Enqueue a parked row's follow-up once, within its budget. Idempotent: the resume ID is
    stable, so a repeated wake is a no-op, and the budget stops it even if the task row is gone."""
    row = state.deferred_work.get(key)
    if row is None or row.resumptions_used >= row.max_resumptions:
        return 0
    created = insert_task(state, row.resume, max_attempts)
    state.deferred_work[key] = replace(row, resumptions_used=row.resumptions_used + 1)
    return int(created)


def _register_and_wake(state: MemoryState, commit: TaskCommit, max_attempts: int) -> int:
    """Record what this commit provides, register its deferrals, and wake whatever now matches.

    The availability set is read *after* this commit's own provisions are recorded, so the opposite
    order -- the capability already available when the work registers -- wakes immediately. Matching
    is on the exact canonical capability root only: a model's claim never confers possession, and a
    differently named credential is never treated as equivalent.
    """
    run_id = commit.lease.run_id
    provided_now = {capability.root for capability in commit.granted}
    provided_now |= {capability.root for capability in commit.provides}
    available = state.provided.setdefault(run_id, set())
    fresh = provided_now - available
    available |= provided_now

    resources = state.provided_resources.setdefault(run_id, set())
    fresh_resources = commit.provides_resources - resources
    resources |= commit.provides_resources

    woken = 0
    for dependency in commit.deferred:
        key = (run_id, dependency.resume.id)
        state.deferred_work.setdefault(
            key,
            DeferredRow(
                dependency_root=dependency.dependency.root,
                resume=dependency.resume,
                max_resumptions=dependency.max_resumptions,
                related_hosts=dependency.related_hosts,
            ),
        )
        if dependency.dependency.root in available or (dependency.related_hosts & resources):
            woken += _wake_deferred(state, key, max_attempts)
    for key, row in list(state.deferred_work.items()):
        if key[0] != run_id:
            continue
        if row.dependency_root in fresh or (row.related_hosts & fresh_resources):
            woken += _wake_deferred(state, key, max_attempts)
    return woken


# The commit
def _check_commit(state: MemoryState, commit: TaskCommit, max_attempts: int) -> None:
    """Everything a commit can be refused for, so that applying it afterwards cannot fail."""
    _check_findings(state, commit.findings)
    check_nodes(state, commit.nodes)
    check_edges(state, commit.edges, {node.id: node for node in commit.nodes})
    _check_chains(state, commit.chains, {finding.id: finding for finding in commit.findings})
    for draft in commit.follow_ups:
        check_task_draft(state, draft, max_attempts)
    for dependency in commit.deferred:
        check_task_draft(state, dependency.resume, max_attempts)
    check_events(state, commit.events)


def _apply_commit(
    state: MemoryState, commit: TaskCommit, task: Task, max_attempts: int
) -> CommitResult:
    new_findings = sum(_merge_finding(state, finding) for finding in commit.findings)
    for node in commit.nodes:
        merge_node(state, node)
    for edge in commit.edges:
        insert_edge(state, edge)
    add_capabilities(state, task.run_id, commit.granted)
    for chain in commit.chains:
        _merge_chain(state, chain)
    new_tasks = sum(insert_task(state, draft, max_attempts) for draft in commit.follow_ups)
    new_tasks += _register_and_wake(state, commit, max_attempts)
    tx = next_tx(state)
    for event in commit.events:
        append_event(state, event, tx)
    finish_task(state, task, TaskStatus.COMPLETED)
    return CommitResult(new_findings=new_findings, new_tasks=new_tasks)


def _already_committed(state: MemoryState, lease: Lease) -> bool:
    task = state.tasks.get(lease.task_id)
    return (
        task is not None
        and task.run_id == lease.run_id
        and task.status is TaskStatus.COMPLETED
        and task.lease_version == lease.lease_version
    )


def _require_one_run(commit: TaskCommit) -> None:
    """A task's results belong to the task's run. Refused before anything else is looked at."""
    named = {
        *(finding.run_id for finding in commit.findings),
        *(node.run_id for node in commit.nodes),
        *(edge.run_id for edge in commit.edges),
        *(chain.run_id for chain in commit.chains),
        *(draft.run_id for draft in commit.follow_ups),
        *(dependency.resume.run_id for dependency in commit.deferred),
        *(event.run_id for event in commit.events),
    }
    foreign = named - {commit.lease.run_id}
    if foreign:
        raise PermanentError(
            f"commit for run {commit.lease.run_id} names other runs: {sorted(foreign)}"
        )


def _require_one_run_checkpoint(commit: CheckpointCommit) -> None:
    named = {
        *(finding.run_id for finding in commit.findings),
        *(node.run_id for node in commit.nodes),
        *(edge.run_id for edge in commit.edges),
        *(event.run_id for event in commit.events),
    }
    foreign = named - {commit.lease.run_id}
    if foreign:
        raise PermanentError(
            f"checkpoint for run {commit.lease.run_id} names other runs: {sorted(foreign)}"
        )


def _apply_checkpoint(state: MemoryState, commit: CheckpointCommit, task: Task) -> CheckpointResult:
    """Persist findings and their support, leaving the task leased. No completion, no follow-ups."""
    new_findings = sum(_merge_finding(state, finding) for finding in commit.findings)
    state.checkpointed_findings.update(
        (task.run_id, task.id, finding.id) for finding in commit.findings
    )
    for node in commit.nodes:
        merge_node(state, node)
    for edge in commit.edges:
        insert_edge(state, edge)
    add_capabilities(state, task.run_id, commit.granted)
    tx = next_tx(state)
    for event in commit.events:
        append_event(state, event, tx)
    return CheckpointResult(new_findings=new_findings)


class MemoryUnitOfWork(UnitOfWork):
    """Applies a task's results and its completion together, with the fence checked first."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
        _require_one_run(commit)
        async with self._state.transaction():
            if _already_committed(self._state, commit.lease):
                return CommitResult(already_committed=True)
            task = fenced_task(self._state, commit.lease)
            if task.run_id != commit.lease.run_id:
                raise LeaseLostError(commit.lease.task_id, commit.lease.lease_version)
            _check_commit(self._state, commit, max_attempts)
            return _apply_commit(self._state, commit, task, max_attempts)

    async def checkpoint(self, commit: CheckpointCommit, *, max_attempts: int) -> CheckpointResult:
        _require_one_run_checkpoint(commit)
        async with self._state.transaction():
            # Fenced like a commit, but the task stays leased: a checkpoint never completes it.
            task = fenced_task(self._state, commit.lease)
            if task.run_id != commit.lease.run_id:
                raise LeaseLostError(commit.lease.task_id, commit.lease.lease_version)
            _check_findings(self._state, commit.findings)
            check_nodes(self._state, commit.nodes)
            check_edges(self._state, commit.edges, {node.id: node for node in commit.nodes})
            check_events(self._state, commit.events)
            return _apply_checkpoint(self._state, commit, task)

    async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[FindingId]:
        async with self._state.transaction():
            task = fenced_task(self._state, lease)
            if task.run_id != lease.run_id:
                raise LeaseLostError(lease.task_id, lease.lease_version)
            return frozenset(
                finding_id
                for run_id, task_id, finding_id in self._state.checkpointed_findings
                if run_id == lease.run_id and task_id == lease.task_id
            )
