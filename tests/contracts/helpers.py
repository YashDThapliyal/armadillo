"""Builders and shared fixtures for the contract suites.

Nothing here knows which backend is under test. A backend supplies the fixtures named in each suite,
listing its own fixture class first so those definitions win: ``class TestX(MyBackend, XContract)``.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta

import pytest

from phalanx.core.ids import chain_id, edge_id, finding_id, node_id, task_id, tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    Chain,
    ChainHop,
    ChainSearchPayload,
    ChainStatus,
    ClaimedTask,
    DecidedBy,
    Decision,
    EdgeKind,
    EventDraft,
    EventType,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    GraphEdge,
    GraphNode,
    Lease,
    NodeKind,
    NodeStatus,
    ReconPayload,
    RiskClass,
    Run,
    RunId,
    TaskDraft,
    TaskId,
    TaskType,
    ToolCall,
    ToolCallFingerprint,
    ToolName,
    Verdict,
    WeaknessId,
    WorkerId,
)
from phalanx.evidence.interface import EvidenceStore
from phalanx.orchestrator.interface import RunStore
from phalanx.queue.interface import TaskQueue
from phalanx.supervisor.interface import ActionContext
from phalanx.uow.interface import TaskCommit, UnitOfWork

RUN_A = RunId("run-a")
RUN_B = RunId("run-b")
WORKER_1 = WorkerId("worker-1")
WORKER_2 = WorkerId("worker-2")
MAX_ATTEMPTS = 3
LEASE_S = 60.0
LONG_LEASE_S = 3600.0
RETRY_DELAY_S = 300.0
EVIDENCE_TEXT = "scan result: port 443 open on web1, banner nginx"
QUOTE = "port 443 open"
OTHER_EVIDENCE_TEXT = "http result: admin console exposed at /admin"
OTHER_QUOTE = "admin console exposed"
READ_ALL = 10_000

ExpireLease = Callable[[Lease], Awaitable[None]]
MakeDue = Callable[[TaskId], Awaitable[None]]


class ManualClock:
    """A clock that only moves when told to, for backends whose time is injected."""

    def __init__(self, start: datetime = datetime(2026, 1, 1, tzinfo=UTC)) -> None:
        self._now = start

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


class RunFixtures:
    """Two seeded runs, since most tables require their run to exist, as the schema does."""

    @pytest.fixture
    def run_store(self) -> RunStore:
        raise NotImplementedError

    @pytest.fixture
    async def run_id(self, run_store: RunStore) -> RunId:
        await run_store.create(make_run(RUN_A))
        return RUN_A

    @pytest.fixture
    async def other_run_id(self, run_store: RunStore) -> RunId:
        await run_store.create(make_run(RUN_B))
        return RUN_B


def make_run(run: RunId = RUN_A, *, scenario: str = "acme", seed: int = 7) -> Run:
    return Run(id=run, scenario=scenario, seed=seed, budget_usd=10.0)


def recon(run: RunId, key: str = "dmz") -> TaskDraft:
    return TaskDraft(
        id=task_id(run, TaskType.RECON, key),
        run_id=run,
        type=TaskType.RECON,
        payload=ReconPayload(zone=key),
    )


def chain_search(run: RunId, key: str = "trigger-1") -> TaskDraft:
    return TaskDraft(
        id=task_id(run, TaskType.CHAIN_SEARCH, key),
        run_id=run,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
    )


def cite(evidence_id: EvidenceId, quote: str = QUOTE) -> EvidenceRef:
    return EvidenceRef(evidence_id=evidence_id, quote=quote)


def make_finding(
    run: RunId,
    reporter: TaskId,
    citations: tuple[EvidenceRef, ...],
    *,
    subject: str = "web1",
    key: str = "open-443",
    title: str = "port 443 is open",
) -> Finding:
    return Finding(
        id=finding_id(run, FindingKind.SERVICE, subject, key),
        run_id=run,
        reported_by=reporter,
        kind=FindingKind.SERVICE,
        subject=subject,
        key=key,
        title=title,
        evidence=citations,
    )


def make_node(
    run: RunId,
    label: str = "web1",
    *,
    status: NodeStatus = NodeStatus.DISCOVERED,
    zone: str | None = None,
) -> GraphNode:
    return GraphNode(
        id=node_id(run, NodeKind.HOST, label),
        run_id=run,
        kind=NodeKind.HOST,
        label=label,
        status=status,
        zone=zone,
    )


def make_edge(run: RunId, src: GraphNode, dst: GraphNode) -> GraphEdge:
    return GraphEdge(
        id=edge_id(run, EdgeKind.AFFECTS, src.id, dst.id),
        run_id=run,
        kind=EdgeKind.AFFECTS,
        src=src.id,
        dst=dst.id,
    )


def make_call(target: str = "web1") -> ToolCall:
    return ToolCall(tool=ToolName.SCAN, target=target)


def make_chain(
    run: RunId,
    findings: tuple[FindingId, ...],
    *,
    status: ChainStatus = ChainStatus.PROPOSED,
    weaknesses: tuple[WeaknessId, ...] = (),
    evidence: tuple[EvidenceId, ...] = (),
) -> Chain:
    hops = tuple(
        ChainHop(finding_id=found, call=make_call(), grants=frozenset({Capability("db:crown")}))
        for found in findings
    )
    return Chain(
        id=chain_id(run, hops),
        run_id=run,
        target=Capability("db:crown"),
        hops=hops,
        status=status,
        weaknesses=weaknesses,
        evidence=evidence,
    )


def make_event(run: RunId, *, dedupe_key: str | None = None, note: str = "step") -> EventDraft:
    return EventDraft(
        run_id=run, type=EventType.AGENT_STEP, payload={"note": note}, dedupe_key=dedupe_key
    )


def make_context(run: RunId, task: TaskId, lease_version: int = 1, step: int = 0) -> ActionContext:
    return ActionContext(
        run_id=run, task_id=task, lease_version=lease_version, step=step, agent_role="recon"
    )


def make_verdict(
    *,
    decision: Decision = Decision.ALLOW,
    decided_by: DecidedBy = DecidedBy.POLICY,
    fingerprint: ToolCallFingerprint | None = None,
) -> Verdict:
    return Verdict(
        decision=decision,
        reason="in scope",
        rule="scope",
        risk_class=RiskClass.READ_ONLY,
        decided_by=decided_by,
        fingerprint=fingerprint or tool_call_fingerprint(make_call()),
    )


async def claim_draft(
    queue: TaskQueue,
    draft: TaskDraft,
    *,
    worker: WorkerId = WORKER_1,
    max_attempts: int = MAX_ATTEMPTS,
) -> ClaimedTask:
    """Enqueue a task and claim it, failing the test unless that task is what the claim returned."""
    await queue.enqueue(draft, max_attempts=max_attempts)
    claimed = await queue.claim(draft.run_id, worker, lease_duration_s=LEASE_S)
    assert claimed is not None
    assert claimed.task.id == draft.id
    return claimed


async def record_finding(
    queue: TaskQueue,
    evidence: EvidenceStore,
    uow: UnitOfWork,
    run: RunId,
    *,
    subject: str = "web1",
    key: str = "open-443",
) -> Finding:
    """Put a finding on the blackboard the only way one can get there, through a task's commit."""
    claimed = await claim_draft(queue, recon(run, f"seed-{subject}-{key}"))
    stored = await evidence.put(run, EVIDENCE_TEXT)
    found = make_finding(run, claimed.task.id, (cite(stored),), subject=subject, key=key)
    await uow.commit(TaskCommit(lease=claimed.lease, findings=(found,)), max_attempts=MAX_ATTEMPTS)
    return found
