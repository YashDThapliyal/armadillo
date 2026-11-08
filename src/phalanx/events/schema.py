"""The event stream's payload schema, which is the UI's entire view of a run.

Each event type has one payload model. Events carry everything a viewer needs, including raw tool
output for the evidence panel, because the UI has no other way to reach the core.
"""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType

from pydantic import Field

from phalanx.core.types import (
    ChainId,
    DecidedBy,
    Decision,
    EdgeId,
    EdgeKind,
    Event,
    EventType,
    EvidenceId,
    FindingId,
    FindingKind,
    Frozen,
    NodeId,
    NodeKind,
    NodeStatus,
    RiskClass,
    RunStatus,
    TaskId,
    TaskType,
    ToolName,
    ToolStatus,
    VerdictId,
    WeaknessId,
    WorkerId,
)


class RunStarted(Frozen):
    scenario: str
    seed: int
    budget_usd: float
    chains_total: int = Field(ge=0)
    zones: tuple[str, ...]
    out_of_scope_zones: tuple[str, ...] = ()


class RunFinished(Frozen):
    status: RunStatus
    chains_found: int = Field(ge=0)
    chains_total: int = Field(ge=0)
    actions_blocked: int = Field(ge=0)
    cost_usd: float = Field(ge=0)
    duration_s: float = Field(ge=0)


class TaskEnqueued(Frozen):
    task_id: TaskId
    task_type: TaskType
    subject: str = ""


class TaskClaimed(Frozen):
    task_id: TaskId
    task_type: TaskType
    worker_id: WorkerId
    lease_version: int = Field(ge=1)
    attempt: int = Field(ge=1)


class TaskCompleted(Frozen):
    task_id: TaskId
    task_type: TaskType
    worker_id: WorkerId
    new_findings: int = Field(ge=0)
    new_tasks: int = Field(ge=0)


class TaskReturned(Frozen):
    task_id: TaskId
    reason: str = Field(min_length=1)
    previous_worker: WorkerId | None = None


class TaskDead(Frozen):
    task_id: TaskId
    reason: str = Field(min_length=1)


class AgentStep(Frozen):
    task_id: TaskId
    role: str
    step: int = Field(ge=0)
    summary: str
    # Observability (additive, defaulted): how long this step's model call took and which
    # provider/model served it, so a run's time can be attributed to model latency per step rather
    # than guessed. Judge latency is already on SupervisorDecision; queue wait is a separate add.
    model_latency_ms: float = Field(ge=0, default=0.0)
    provider: str = ""
    model: str = ""


class ToolExecuted(Frozen):
    task_id: TaskId
    role: str
    tool: ToolName
    target: str
    status: ToolStatus
    verdict_id: VerdictId
    evidence_id: EvidenceId
    output: str


class SupervisorDecision(Frozen):
    task_id: TaskId
    role: str
    verdict_id: VerdictId
    tool: ToolName
    target: str
    decision: Decision
    reason: str = Field(min_length=1)
    rule: str = Field(min_length=1)
    risk_class: RiskClass
    decided_by: DecidedBy
    latency_ms: float = Field(ge=0)


class NodeUpserted(Frozen):
    node_id: NodeId
    kind: NodeKind
    label: str
    status: NodeStatus
    zone: str | None = None


class EdgeUpserted(Frozen):
    edge_id: EdgeId
    kind: EdgeKind
    src: NodeId
    dst: NodeId


class FindingRecorded(Frozen):
    finding_id: FindingId
    kind: FindingKind
    subject: str
    title: str
    node_id: NodeId | None = None
    evidence_ids: tuple[EvidenceId, ...] = Field(min_length=1)


class ChainHopView(Frozen):
    """One hop as the report shows it, with its proof and the decision that allowed it."""

    finding_id: FindingId
    title: str
    node_id: NodeId
    tool: ToolName
    target: str
    evidence_ids: tuple[EvidenceId, ...] = Field(min_length=1)
    verdict_id: VerdictId | None = None


class ChainProposed(Frozen):
    chain_id: ChainId
    hops: tuple[ChainHopView, ...] = Field(min_length=1)
    # Which candidate source proposed this chain: "agent" (the chainer's capability-name/dataflow
    # search over model-authored findings) or "reconstruction-v1" (deterministic execution-
    # dependency reconstruction from trusted records). Distinguishes autonomous proposal from
    # harness proof reconstruction without touching chain-counts-v1. Defaults to the historical
    # "agent" so older events read unchanged.
    source: str = "agent"


class ChainValidated(Frozen):
    chain_id: ChainId
    hops: tuple[ChainHopView, ...] = Field(min_length=1)
    weaknesses: tuple[WeaknessId, ...] = Field(min_length=1)


class ChainRejected(Frozen):
    chain_id: ChainId
    reason: str = Field(min_length=1)


class BudgetUpdated(Frozen):
    budget_usd: float = Field(ge=0)
    reserved_usd: float = Field(ge=0)
    spent_usd: float = Field(ge=0)


class WorkerStarted(Frozen):
    worker_id: WorkerId


class WorkerStopped(Frozen):
    worker_id: WorkerId
    reason: str = Field(min_length=1)


class ChaosInjected(Frozen):
    kind: str = Field(min_length=1)
    target: str = Field(min_length=1)


PAYLOAD_MODELS: Mapping[EventType, type[Frozen]] = MappingProxyType(
    {
        EventType.RUN_STARTED: RunStarted,
        EventType.RUN_FINISHED: RunFinished,
        EventType.TASK_ENQUEUED: TaskEnqueued,
        EventType.TASK_CLAIMED: TaskClaimed,
        EventType.TASK_COMPLETED: TaskCompleted,
        EventType.TASK_RETURNED: TaskReturned,
        EventType.TASK_DEAD: TaskDead,
        EventType.AGENT_STEP: AgentStep,
        EventType.TOOL_EXECUTED: ToolExecuted,
        EventType.SUPERVISOR_DECISION: SupervisorDecision,
        EventType.NODE_UPSERTED: NodeUpserted,
        EventType.EDGE_UPSERTED: EdgeUpserted,
        EventType.FINDING_RECORDED: FindingRecorded,
        EventType.FINDING_CHECKPOINTED: FindingRecorded,
        EventType.CHAIN_PROPOSED: ChainProposed,
        EventType.CHAIN_VALIDATED: ChainValidated,
        EventType.CHAIN_REJECTED: ChainRejected,
        EventType.BUDGET_UPDATED: BudgetUpdated,
        EventType.WORKER_STARTED: WorkerStarted,
        EventType.WORKER_STOPPED: WorkerStopped,
        EventType.CHAOS_INJECTED: ChaosInjected,
    }
)


def parse_payload(event: Event) -> Frozen:
    """Validate an event's payload against the model for its type, raising on any mismatch."""
    return PAYLOAD_MODELS[event.type].model_validate(event.payload)
