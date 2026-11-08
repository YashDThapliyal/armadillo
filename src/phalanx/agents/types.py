"""What the agent loop shares with the model and with roles.

``AgentStep`` is the only thing a model can say. Everything a role contributes is either text for
the model or a pure ``build_commit`` hook, so a role cannot reach a store, a tool, or the network.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import Protocol, Self

from pydantic import Field, model_validator

from phalanx.core.reconstruction import ReconstructedHop
from phalanx.core.types import (
    Capability,
    Chain,
    DeferredDependency,
    EventDraft,
    Finding,
    FindingDraft,
    FindingId,
    Frozen,
    GraphEdge,
    GraphNode,
    GraphSlice,
    Task,
    TaskDraft,
    TaskId,
    ToolCall,
    ToolExecution,
)
from phalanx.llm.interface import ModelRole

MAX_RATIONALE_CHARS = 500
# Workers and the orchestrator share only Postgres, so the signal that a run's budget refused a call
# is a durable event. A dedupe key, not its text, marks it: a model's words cannot reach a key.
BUDGET_REFUSED_KEY_PREFIX = "budget_refused:"


class AgentStep(Frozen):
    """One model turn: a tool action, a final answer, or an action that also checkpoints findings.

    Flat, with both branches nullable, because the providers' strict schemas require every property
    and cannot express "one of these two objects" at the top level. An empty ``findings`` is a valid
    answer meaning nothing was found, which is why it is distinct from null.

    A step needs at least one of the two. The three meanings:
      - ``action`` only: a tool call, keep going.
      - ``findings`` only: the final answer; the task concludes and commits.
      - ``action`` and ``findings`` together: checkpoint the findings now (persist the completed
        work durably), then run the action and keep going. This is the incremental submission
        point; it does not conclude the task. The constraint is only relaxed here, in the Python
        validator -- the JSON schema sent to a provider is unchanged (both fields stay optional),
        so a model's behaviour is unchanged until a prompt invites the combined step.
    """

    rationale: str = Field(default="", max_length=MAX_RATIONALE_CHARS)
    action: ToolCall | None = None
    findings: tuple[FindingDraft, ...] | None = None

    @model_validator(mode="after")
    def _at_least_one_of_action_or_findings(self) -> Self:
        if self.action is None and self.findings is None:
            raise ValueError("a step needs an 'action', 'findings', or both")
        return self

    @property
    def checkpoints(self) -> bool:
        """True when this step carries findings to persist but is not the final answer."""
        return self.action is not None and self.findings is not None


class HostIntel(Frozen):
    """A known host and the services found on it anywhere in the run, as compact labels."""

    host: str
    services: tuple[str, ...] = ()


class RelationIntel(Frozen):
    """A claimed, evidence-cited link between two resources, surfaced run-wide for context. Always a
    claim, never a verified fact: the evidence id is provenance that both resources were observed
    named together in a real tool result, not proof the link is real. Shown as untrusted data."""

    source: str
    destination: str
    relation: str
    evidence_id: str


class DiscoveredIntel(Frozen):
    """A compact, run-wide summary of what the whole swarm has discovered so far.

    Derived only from recorded findings' structured fields and recorded artifacts, never from raw
    tool output, so hostile tool text cannot ride into it. The loop assembles it from all current
    findings and bounds it in count and length. A role renders it as plain untrusted data.
    """

    hosts: tuple[HostIntel, ...] = ()
    # Capability provenance is kept explicit so a model claim can never read as held access.
    # held: execution-granted (trusted facts from attacker state). claimed: asserted by a finding,
    # not yet confirmed. observed_identities: capability names referenced with no concrete value
    # seen. observed_values: concrete values seen in tool output, "root = value" -- unverified and
    # possibly an identifier (e.g. an account name), never asserted to be a usable credential.
    held_capabilities: tuple[str, ...] = ()
    claimed_capabilities: tuple[str, ...] = ()
    observed_identities: tuple[str, ...] = ()
    observed_values: tuple[str, ...] = ()
    endpoints: tuple[str, ...] = ()
    relations: tuple[RelationIntel, ...] = ()

    @property
    def is_empty(self) -> bool:
        return not (
            self.hosts
            or self.held_capabilities
            or self.claimed_capabilities
            or self.observed_identities
            or self.observed_values
            or self.endpoints
            or self.relations
        )


class TaskContext(Frozen):
    """What the task starts from. ``chain`` is set only for a validation task, which replays it.

    ``intel`` is a compact run-wide view across hosts, separate from the per-host ``graph`` slice,
    so widening it never widens the slice contract. It is None when nothing has been discovered yet.
    """

    task: Task
    graph: GraphSlice
    chain: Chain | None = None
    intel: DiscoveredIntel | None = None
    # Weakness findings whose grant a productive execution established, by evidence. Set only for a
    # chain-search task; the chainer trusts these over the model's claimed grant names.
    anchored_grants: Mapping[FindingId, frozenset[Capability]] = Field(default_factory=dict)
    # The real executed call to replay for a weakness finding, recovered from the productive
    # execution its cited evidence supports. Set only for a chain-search task; the chainer replays
    # these over the model's recorded replay call. See ``core.anchoring.anchored_calls``.
    anchored_calls: Mapping[FindingId, ToolCall] = Field(default_factory=dict)
    # An ordered, replay-valid path of the run's own executed calls to the objective, reconstructed
    # deterministically from trusted execution records (``core.reconstruction``). Set only for a
    # chain-search task when a reconstructor is wired. The chainer proposes it as an additional,
    # separately-sourced candidate; the independent validator still decides it.
    reconstructed_hops: tuple[ReconstructedHop, ...] = ()


class CommitContext(Frozen):
    """Trusted inputs to ``Role.build_commit``.

    ``granted`` and ``executions`` come from ``ExecutionLog``. They are the ground truth about this
    attempt. ``Finding.grants`` is only what the model claims, and must never decide attacker state.
    """

    context: TaskContext
    findings: tuple[Finding, ...] = ()
    granted: frozenset[Capability] = frozenset()
    executions: tuple[ToolExecution, ...] = ()


class CommitPlan(Frozen):
    """What a role adds to a commit. The loop adds findings, grants, and their events.

    ``events`` is for what only the role can describe, such as chain decisions. The loop gives each
    one its dedupe key, overwriting any set here. Chain search triggers are the loop's job, so a
    role does not emit them for new capabilities.
    """

    nodes: tuple[GraphNode, ...] = ()
    edges: tuple[GraphEdge, ...] = ()
    follow_ups: tuple[TaskDraft, ...] = ()
    chains: tuple[Chain, ...] = ()
    events: tuple[EventDraft, ...] = ()
    # Investigative work this task parks on an unmet capability dependency; the loop passes it
    # through to the commit, which registers and wakes it transactionally.
    deferred: tuple[DeferredDependency, ...] = ()


class Role(Protocol):
    """What makes one kind of agent different from another. Holds no state and does no I/O."""

    @property
    def model_role(self) -> ModelRole: ...

    @property
    def system_prompt(self) -> str: ...

    @property
    def max_output_tokens(self) -> int: ...

    def script_key(self, task: Task) -> str:
        """Selects a scripted reply in tests. Real providers ignore it."""
        ...

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        """Which subjects to read. None means the whole graph, and an empty tuple means nothing.

        ``GraphStore.read_slice`` matches a subject exactly, so a role that wants the findings about
        ``host:port`` as well as those about ``host`` must name both.
        """
        ...

    def render_first_message(self, context: TaskContext) -> str:
        """The first user message. Findings in the slice derive from hostile tool output."""
        ...

    def build_commit(self, context: CommitContext) -> CommitPlan:
        """Turn validated findings into graph changes, follow-ups, and chains. Pure."""
        ...


class OutcomeStatus(StrEnum):
    COMMITTED = "committed"
    LEASE_LOST = "lease_lost"
    # Handed back for another try. If no attempts remain, the queue buries the task instead.
    RETRY = "retry"
    DEAD_LETTERED = "dead_lettered"
    REFUSED = "refused"
    # The run's budget cannot cover this task's next call. Handed back with its attempt refunded.
    BUDGET_EXHAUSTED = "budget_exhausted"
    # The money is only held by calls in flight. Handed back after a wait, its attempt refunded.
    BUDGET_HELD = "budget_held"


class TaskOutcome(Frozen):
    """How an attempt ended. ``reason`` is what the queue recorded, empty if nothing went wrong."""

    task_id: TaskId
    lease_version: int = Field(ge=1)
    status: OutcomeStatus
    reason: str = ""
    new_findings: int = Field(default=0, ge=0)
    new_tasks: int = Field(default=0, ge=0)
    already_committed: bool = False
