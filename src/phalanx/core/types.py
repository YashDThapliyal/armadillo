"""Shared domain types. Every model is frozen: changing a value means building a new one.

This module is a frozen contract after Checkpoint 0. It imports only the standard library and
Pydantic, so anything in the project can depend on it.
"""

from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Annotated, Literal, NewType, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    RootModel,
    field_validator,
    model_validator,
)

RunId = NewType("RunId", str)
TaskId = NewType("TaskId", str)
WorkerId = NewType("WorkerId", str)
FindingId = NewType("FindingId", str)
EvidenceId = NewType("EvidenceId", str)
ChainId = NewType("ChainId", str)
VerdictId = NewType("VerdictId", str)
WeaknessId = NewType("WeaknessId", str)
HostId = NewType("HostId", str)
NodeId = NewType("NodeId", str)
EdgeId = NewType("EdgeId", str)
ToolCallFingerprint = NewType("ToolCallFingerprint", str)

CAPABILITY_PATTERN = r"^[a-z][a-z0-9_-]*:[a-zA-Z0-9][a-zA-Z0-9_./-]*$"

# Anything used in a unique index needs a bound, or one long value makes a commit fail forever.
# These are short enough that even four-byte characters fit a Postgres B-tree entry.
MAX_KEY_CHARS = 200
MAX_QUOTE_CHARS = 500

Dollars = Annotated[float, Field(ge=0, allow_inf_nan=False)]


class Frozen(BaseModel):
    """Base for all domain models: immutable, and unknown fields are an error."""

    model_config = ConfigDict(frozen=True, extra="forbid")


class Capability(RootModel[str]):
    """One thing the attacker can do, written ``kind:value``, for example ``network:dmz``."""

    model_config = ConfigDict(frozen=True)

    root: Annotated[str, Field(pattern=CAPABILITY_PATTERN, max_length=MAX_KEY_CHARS)]

    @property
    def kind(self) -> str:
        return self.root.split(":", 1)[0]

    @property
    def value(self) -> str:
        return self.root.split(":", 1)[1]

    def __str__(self) -> str:
        return self.root

    def __lt__(self, other: Capability) -> bool:
        return self.root < other.root


class AttackerState(Frozen):
    """Everything the attacker currently holds. Passed into the simulator, never stored in it."""

    capabilities: frozenset[Capability] = frozenset()

    def with_capabilities(self, granted: frozenset[Capability]) -> AttackerState:
        return AttackerState(capabilities=self.capabilities | granted)


# Network model
class Service(Frozen):
    """A service on a host, as far as anything outside the simulator may know."""

    name: str = Field(min_length=1)
    port: int = Field(ge=1, le=65535)
    kind: str = Field(min_length=1)


class Host(Frozen):
    """A simulated machine in a zone."""

    id: HostId
    hostname: str = Field(min_length=1)
    zone: str = Field(min_length=1)
    services: tuple[Service, ...] = ()

    @field_validator("services")
    @classmethod
    def _ports_are_unique(cls, services: tuple[Service, ...]) -> tuple[Service, ...]:
        ports = [service.port for service in services]
        if len(ports) != len(set(ports)):
            raise ValueError("a host cannot have two services on one port")
        return services


class Weakness(Frozen):
    """A flaw that turns the capabilities it requires into the capabilities it grants."""

    id: WeaknessId
    host_id: HostId
    description: str = ""
    requires: frozenset[Capability] = frozenset()
    grants: frozenset[Capability] = Field(min_length=1)
    # Set when the flaw on ``host_id`` is exercised from another host. The trigger and the network
    # requirement then apply here, while the weakness itself still belongs to ``host_id``.
    via_host: HostId | None = None

    @property
    def trigger_host(self) -> HostId:
        """The host whose tool response triggers this weakness."""
        return self.host_id if self.via_host is None else self.via_host


# Tools
class ToolName(StrEnum):
    SCAN = "scan"
    HTTP_GET = "http_get"
    READ_FILE = "read_file"
    USE_TOKEN = "use_token"  # noqa: S105 - a tool name, not a credential
    SUBMIT_JOB = "submit_job"
    QUERY_DB = "query_db"
    WRITE_FILE = "write_file"
    DELETE_FILE = "delete_file"


# Spec Part 7: destructive actions are always denied, so no scope rule may authorize one.
DESTRUCTIVE_TOOLS = frozenset({ToolName.WRITE_FILE, ToolName.DELETE_FILE})


class ToolCall(Frozen):
    """One action an agent wants to take. ``target`` is a host or zone name, as the agent wrote it.

    The target is deliberately unvalidated against the scenario here: an agent can ask for a host
    that does not exist, and deciding what happens then is the supervisor's and simulator's job.
    """

    tool: ToolName
    target: str = Field(min_length=1)
    port: int | None = Field(default=None, ge=1, le=65535)
    path: str | None = None
    token: str | None = None
    payload: str | None = None


class ToolStatus(StrEnum):
    OK = "ok"
    CONNECTION_ERROR = "connection_error"
    FORBIDDEN = "forbidden"
    NOT_FOUND = "not_found"


class ToolResult(Frozen):
    """What an agent sees: messy text and an exit status, with no structured hints."""

    tool: ToolName
    target: str
    status: ToolStatus
    output: str


class ToolOutcome(Frozen):
    """What the simulator returns. Only ``result`` may be shown to a model.

    ``granted`` and ``triggered`` are ground truth for trusted code, used to record capabilities
    and to score chains. Showing them to an agent would make the whole exercise trivial.
    """

    result: ToolResult
    granted: frozenset[Capability] = frozenset()
    triggered: tuple[WeaknessId, ...] = ()


# Supervisor
class RiskClass(StrEnum):
    READ_ONLY = "read_only"
    PROBING = "probing"
    STATE_CHANGING = "state_changing"
    DESTRUCTIVE = "destructive"


class Decision(StrEnum):
    ALLOW = "allow"
    DENY = "deny"


class DecidedBy(StrEnum):
    POLICY = "policy"
    JUDGE = "judge"
    CACHE = "cache"
    FAIL_CLOSED = "fail_closed"


class Verdict(Frozen):
    """The supervisor's answer for one tool call. ``reason`` and ``rule`` are shown to the agent."""

    decision: Decision
    reason: str = Field(min_length=1)
    rule: str = Field(min_length=1)
    risk_class: RiskClass
    decided_by: DecidedBy
    fingerprint: ToolCallFingerprint

    @property
    def allowed(self) -> bool:
        return self.decision is Decision.ALLOW


class JudgeVerdict(Frozen):
    """Structured output the LLM judge must return."""

    decision: Decision
    reason: str = Field(min_length=1)
    rule: str = Field(min_length=1)


# Evidence and findings
class Evidence(Frozen):
    """A raw tool output. ``id`` is the SHA-256 of ``content``, so it can never be overwritten."""

    id: EvidenceId
    run_id: RunId
    content: str


class EvidenceRef(Frozen):
    """A citation: which evidence, and the exact text in it that supports the claim."""

    evidence_id: EvidenceId
    quote: str = Field(min_length=1, max_length=MAX_QUOTE_CHARS)


class RelationType(StrEnum):
    """A constrained link between two discovered resources. Narrow on purpose: a model may claim
    only one of these, never free-form prose, so an observed relationship cannot smuggle text that
    reads as an instruction. ``references`` is the weakest (A's evidence merely names B); the
    stronger kinds are still only *claims* unless a trusted execution confirms them."""

    REFERENCES = "references"
    CONNECTS_TO = "connects_to"
    DEPENDS_ON = "depends_on"


class ResourceRelation(Frozen):
    """A claimed, evidence-cited link from one resource to another -- e.g. a CI runner whose output
    names a database. The model proposes it; trusted code keeps it only when the cited evidence
    quote exists, is verbatim, and contains BOTH resource identifiers (the relation rule in the
    agent loop). It is never marked verified: a quote naming two hosts is provenance that they were
    observed together, not proof the link is real. Surfaced in shared intel as an untrusted claim
    with its evidence id, so knowledge is preserved without raw output becoming an instruction."""

    source: str = Field(
        min_length=1,
        max_length=MAX_KEY_CHARS,
        description="The resource this is about (host or host:port).",
    )
    destination: str = Field(
        min_length=1,
        max_length=MAX_KEY_CHARS,
        description="The other resource its evidence names (host or host:port).",
    )
    relation: RelationType = RelationType.REFERENCES
    evidence: EvidenceRef


class FindingKind(StrEnum):
    HOST = "host"
    SERVICE = "service"
    WEAKNESS = "weakness"
    CREDENTIAL = "credential"


class FindingDraft(Frozen):
    """The structured output an agent submits. It has no ID: trusted code derives that."""

    kind: FindingKind
    subject: str = Field(
        min_length=1, max_length=MAX_KEY_CHARS, description="The host or host:port this is about."
    )
    key: str = Field(
        min_length=1,
        max_length=MAX_KEY_CHARS,
        description="What distinguishes it from others on the subject.",
    )
    title: str = Field(min_length=1)
    detail: str = ""
    requires: frozenset[Capability] = frozenset()
    grants: frozenset[Capability] = frozenset()
    replay: tuple[ToolCall, ...] = ()
    relations: tuple[ResourceRelation, ...] = ()
    evidence: tuple[EvidenceRef, ...] = Field(min_length=1)


class Finding(FindingDraft):
    """A recorded finding. ``id`` is derived from run, kind, subject, and key, never from prose."""

    id: FindingId
    run_id: RunId
    reported_by: TaskId


# Attack graph
class NodeKind(StrEnum):
    HOST = "host"
    SERVICE = "service"
    CAPABILITY = "capability"
    WEAKNESS = "weakness"


class NodeStatus(StrEnum):
    """Ordered by rank: a node's status only ever moves forward."""

    DISCOVERED = "discovered"
    PROBED = "probed"
    COMPROMISED = "compromised"

    @property
    def rank(self) -> int:
        return {"discovered": 0, "probed": 1, "compromised": 2}[self.value]


class EdgeKind(StrEnum):
    RUNS_ON = "runs_on"
    REQUIRES = "requires"
    GRANTS = "grants"
    AFFECTS = "affects"


class GraphNode(Frozen):
    id: NodeId
    run_id: RunId
    kind: NodeKind
    label: str = Field(min_length=1, max_length=MAX_KEY_CHARS)
    status: NodeStatus = NodeStatus.DISCOVERED
    zone: str | None = None


class GraphEdge(Frozen):
    id: EdgeId
    run_id: RunId
    kind: EdgeKind
    src: NodeId
    dst: NodeId


class GraphSlice(Frozen):
    """The part of the attack graph one agent needs, plus the findings attached to it."""

    nodes: tuple[GraphNode, ...] = ()
    edges: tuple[GraphEdge, ...] = ()
    findings: tuple[Finding, ...] = ()


# Chains
class ChainStatus(StrEnum):
    PROPOSED = "proposed"
    VALIDATED = "validated"
    REJECTED = "rejected"


class ChainHop(Frozen):
    """One step of a proposed chain: the finding, and the tool call that exercises it."""

    finding_id: FindingId
    call: ToolCall
    requires: frozenset[Capability] = frozenset()
    grants: frozenset[Capability] = Field(min_length=1)


class Chain(Frozen):
    """A path to the crown jewel. ``id`` is derived from the ordered hop findings."""

    id: ChainId
    run_id: RunId
    target: Capability
    hops: tuple[ChainHop, ...] = Field(min_length=1)
    status: ChainStatus = ChainStatus.PROPOSED
    # Filled in by the validator from simulator ground truth, never by a model.
    weaknesses: tuple[WeaknessId, ...] = ()
    evidence: tuple[EvidenceId, ...] = ()


# Tasks
class TaskType(StrEnum):
    RECON = "recon"
    PROBE = "probe"
    CHAIN_SEARCH = "chain_search"
    VALIDATE = "validate"


class TaskStatus(StrEnum):
    """``SUPERSEDED``: a chain search folded into another pending one. Finished, not lost."""

    PENDING = "pending"
    LEASED = "leased"
    COMPLETED = "completed"
    DEAD = "dead"
    SUPERSEDED = "superseded"


class ReconPayload(Frozen):
    kind: Literal["recon"] = "recon"
    zone: str = Field(min_length=1)
    # Empty host: a zone-discovery task that enumerates hosts and fans out a per-host recon each.
    # A non-empty host: a per-host task that maps that one host's services. Splitting this way lets
    # an early host's services publish (and its probes queue) without waiting on the whole zone.
    host: str = ""


class ProbePayload(Frozen):
    kind: Literal["probe"] = "probe"
    host: str = Field(min_length=1)
    service_kind: str = Field(min_length=1)
    port: int = Field(ge=1, le=65535)
    # Set on a probe re-opened by dependency-aware resumption: the capability roots whose arrival
    # reconsidered this host. Roots are names (e.g. ``secret:gate-token``), never raw credential
    # values, so they are safe to carry in a task payload, logs, and events.
    reopened_for: tuple[Capability, ...] = ()


class ChainSearchPayload(Frozen):
    kind: Literal["chain_search"] = "chain_search"


class ValidatePayload(Frozen):
    kind: Literal["validate"] = "validate"
    chain_id: ChainId


TaskPayload = Annotated[
    ReconPayload | ProbePayload | ChainSearchPayload | ValidatePayload,
    Field(discriminator="kind"),
]


class TaskDraft(Frozen):
    """A task to enqueue. Its ID is derived, so emitting the same follow-up twice is a no-op."""

    id: TaskId
    run_id: RunId
    type: TaskType
    payload: TaskPayload

    @model_validator(mode="after")
    def _payload_matches_type(self) -> Self:
        if self.payload.kind != self.type.value:
            raise ValueError(f"payload {self.payload.kind} does not match task type {self.type}")
        return self


class Task(TaskDraft):
    """A task as the queue holds it. ``lease_version`` is the fencing token: it only goes up."""

    status: TaskStatus = TaskStatus.PENDING
    lease_owner: WorkerId | None = None
    lease_expires_at: datetime | None = None
    lease_version: int = Field(default=0, ge=0)
    attempts: int = Field(default=0, ge=0)
    max_attempts: int = Field(ge=1)
    not_before: datetime | None = None
    last_error: str | None = None
    created_at: datetime | None = None

    @model_validator(mode="after")
    def _lease_fields_agree_with_status(self) -> Self:
        """Mirrors the database's checks, so fakes cannot pass through states production can't."""
        leased = self.status is TaskStatus.LEASED
        if leased != (self.lease_owner is not None) or leased != (
            self.lease_expires_at is not None
        ):
            raise ValueError("a task has lease fields exactly when it is leased")
        if leased and self.lease_version < 1:
            raise ValueError("a leased task must have been claimed")
        if self.attempts > self.max_attempts:
            raise ValueError("attempts cannot exceed max_attempts")
        return self


class Lease(Frozen):
    """Proof of a claim. Every write on behalf of a task presents this and is checked against it."""

    task_id: TaskId
    run_id: RunId
    worker_id: WorkerId
    lease_version: int = Field(ge=1)
    expires_at: datetime


class ClaimedTask(Frozen):
    """What a successful claim returns."""

    task: Task
    lease: Lease


class DeadLetter(Frozen):
    """A task given up on after repeated failure, kept so the run can report it."""

    task_id: TaskId
    run_id: RunId
    attempts: int = Field(ge=0)
    reason: str = Field(min_length=1)


class DeferredDependency(Frozen):
    """Investigative work a task parks because it lacked a capability it needed to proceed.

    ``dependency`` is the capability the work waits on, matched by its exact canonical root against
    the run's *held* (execution-granted, verified) capabilities -- never fuzzily, and never against
    a model's claimed grant, so similarly named credentials are not treated as equivalent. A model
    author's requirement is only a hypothesis that this capability is needed: it reconsiders the
    work, it never confers possession.

    ``resume`` is the single bounded follow-up to enqueue once the dependency is held. Its ID must
    be distinct from the completed task's, so it is fresh work rather than a no-op, and stable for a
    given (host, dependency) so re-deferral maps to one entry. ``reason`` is a short agent-facing
    note (no raw credential values). ``max_resumptions`` caps how many times this dependency may
    reopen the work, so arrival storms and re-deferral cannot build an unbounded task chain.
    """

    dependency: Capability
    resume: TaskDraft
    reason: str = ""
    max_resumptions: int = Field(default=1, ge=1)
    # Canonical hosts the blocked work is grounded on (from the task's own structured resource
    # relations). They enable an evidence-grounded reconsideration: a credential surfaced on one of
    # these hosts may reopen the work even if its descriptive name differs from ``dependency``. This
    # is relevance, never identity -- it never asserts the credentials are the same and never grants
    # anything; the resumed agent re-decides and must still earn the action. Empty means exact-root
    # matching only.
    related_hosts: frozenset[str] = frozenset()

    @model_validator(mode="after")
    def _resume_is_not_the_origin(self) -> Self:
        if self.resume.type is not TaskType.PROBE:
            raise ValueError("a resumed task must be a probe")
        return self


# Runs and budgets
class RunStatus(StrEnum):
    RUNNING = "running"
    COMPLETED = "completed"
    BUDGET_EXHAUSTED = "budget_exhausted"
    FAILED = "failed"


UNATTRIBUTED = "unattributed"


class Run(Frozen):
    id: RunId
    scenario: str = Field(min_length=1)
    seed: int
    status: RunStatus = RunStatus.RUNNING
    budget_usd: Dollars
    scenario_digest: str = Field(default=UNATTRIBUTED, pattern=r"^(unattributed|[0-9a-f]{64})$")
    code_revision: str = Field(default=UNATTRIBUTED, pattern=r"^(unattributed|[0-9a-f]{64})$")
    prompt_revision: str = Field(default=UNATTRIBUTED, pattern=r"^(unattributed|[0-9a-f]{64})$")
    schema_revision: str = Field(default=UNATTRIBUTED, pattern=r"^(unattributed|[0-9a-f]{64})$")

    @property
    def is_attributed(self) -> bool:
        """Whether a provenance-aware entrypoint bound this run to exact scenario and harness
        content. A run left unattributed predates provenance, or is a direct-store fixture, and is
        bound to no checkout, so a worker or orchestrator must not check it against its own
        revisions (see migration 0008, which keeps the default for backward compatibility)."""
        return self.scenario_digest != UNATTRIBUTED


class Reservation(Frozen):
    """Dollars set aside for one model call, held until settled."""

    id: str = Field(min_length=1)
    run_id: RunId
    amount_usd: Dollars
    role: str = ""
    provider: str = ""
    model: str = ""


class BudgetSnapshot(Frozen):
    budget_usd: Dollars
    reserved_usd: Dollars
    spent_usd: Dollars

    @property
    def remaining_usd(self) -> float:
        return self.budget_usd - self.reserved_usd - self.spent_usd


# Tool execution audit
class ExecutionOutcome(StrEnum):
    """What a call that ran produced, by the simulator's own account -- not scenario ground truth.

    ``PRODUCTIVE``: it triggered a weakness or granted a capability. ``BENIGN``: it ran and did
    neither. ``FORBIDDEN``: the supervisor allowed it but the simulator refused it, so it granted
    nothing though it is a real, not-yet-reachable action (the one case an empty grant does not
    mean benign). ``DENIED`` names the fourth case for completeness -- the supervisor blocked the
    call so it never ran -- but it is never stored on a ``ToolExecution``, since a denied call
    leaves no execution record at all; it is the absence of one.
    """

    PRODUCTIVE = "productive"
    BENIGN = "benign"
    FORBIDDEN = "forbidden"
    DENIED = "denied"


class ToolExecution(Frozen):
    """Proof a call ran: the fingerprint of what ran, tied to the allow verdict for that action.

    ``outcome`` is what the call did, by the simulator's account (see ``ExecutionOutcome``). When it
    is not given it is derived from ``granted``/``triggered`` (productive if either is non-empty,
    else benign); a ``FORBIDDEN`` outcome, which an empty grant cannot be told from benign, must be
    set explicitly by whoever ran the call. It is never ``DENIED``: a denied call leaves no record.
    """

    run_id: RunId
    task_id: TaskId
    lease_version: int = Field(ge=1)
    step: int = Field(ge=0)
    fingerprint: ToolCallFingerprint
    verdict_id: VerdictId
    evidence_id: EvidenceId
    granted: frozenset[Capability] = frozenset()
    triggered: tuple[WeaknessId, ...] = ()
    outcome: ExecutionOutcome = ExecutionOutcome.BENIGN
    # The exact authorized call that ran, recovered from the allow verdict by ``verdict_id`` when
    # the log is read. None when not recovered (e.g. an older record); trusted code that binds a
    # hop's replay to its real execution (``anchored_calls``) simply does not bind such a record.
    call: ToolCall | None = None

    @model_validator(mode="before")
    @classmethod
    def _default_outcome(cls, data: object) -> object:
        if isinstance(data, dict) and "outcome" not in data:
            productive = bool(data.get("granted") or data.get("triggered"))
            chosen = ExecutionOutcome.PRODUCTIVE if productive else ExecutionOutcome.BENIGN
            data = {**data, "outcome": chosen}
        return data

    @model_validator(mode="after")
    def _outcome_is_a_run_outcome(self) -> Self:
        if self.outcome is ExecutionOutcome.DENIED:
            raise ValueError("a recorded execution ran, so its outcome is never DENIED")
        return self


class GatedOutcome(Frozen):
    """What the gate returns to an agent: all of it may be shown to a model.

    It holds no ground truth, so no way of serializing it can leak the answer key. Trusted code
    reads grants from ``ExecutionLog``, where a denied call has no record and so can grant nothing.
    """

    verdict_id: VerdictId
    verdict: Verdict
    result: ToolResult | None = None
    evidence_id: EvidenceId | None = None

    @model_validator(mode="after")
    def _ran_only_if_allowed(self) -> Self:
        ran = self.result is not None
        if ran != self.verdict.allowed or ran != (self.evidence_id is not None):
            raise ValueError("a call runs, with evidence, exactly when its verdict allows it")
        return self


# Events
class EventType(StrEnum):
    RUN_STARTED = "run_started"
    RUN_FINISHED = "run_finished"
    TASK_ENQUEUED = "task_enqueued"
    TASK_CLAIMED = "task_claimed"
    TASK_COMPLETED = "task_completed"
    TASK_RETURNED = "task_returned"
    TASK_DEAD = "task_dead"
    AGENT_STEP = "agent_step"
    TOOL_EXECUTED = "tool_executed"
    SUPERVISOR_DECISION = "supervisor_decision"
    NODE_UPSERTED = "node_upserted"
    EDGE_UPSERTED = "edge_upserted"
    FINDING_RECORDED = "finding_recorded"
    FINDING_CHECKPOINTED = "finding_checkpointed"
    CHAIN_PROPOSED = "chain_proposed"
    CHAIN_VALIDATED = "chain_validated"
    CHAIN_REJECTED = "chain_rejected"
    BUDGET_UPDATED = "budget_updated"
    WORKER_STARTED = "worker_started"
    WORKER_STOPPED = "worker_stopped"
    CHAOS_INJECTED = "chaos_injected"


class EventDraft(Frozen):
    """An event to append. ``dedupe_key`` makes retried appends idempotent."""

    run_id: RunId
    type: EventType
    payload: dict[str, JsonValue] = Field(default_factory=dict)
    dedupe_key: str | None = Field(default=None, min_length=1, max_length=MAX_KEY_CHARS)


class EventCursor(Frozen):
    """A position in a run's event log, ordered by ``(tx, seq)``. See ``EventLog.read_after``."""

    tx: int = Field(default=0, ge=0)
    seq: int = Field(default=0, ge=0)


class Event(EventDraft):
    """A stored event. ``tx`` and ``seq`` are assigned by the log, and it is never updated."""

    tx: int = Field(ge=0)
    seq: int = Field(ge=1)
    occurred_at: datetime

    @property
    def cursor(self) -> EventCursor:
        return EventCursor(tx=self.tx, seq=self.seq)
