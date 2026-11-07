"""The atomic commit contract: a task's results and its completion land together or not at all."""

from __future__ import annotations

from typing import Protocol

from phalanx.core.types import (
    Capability,
    Chain,
    DeferredDependency,
    EventDraft,
    Finding,
    FindingId,
    Frozen,
    GraphEdge,
    GraphNode,
    Lease,
    TaskDraft,
)


class TaskCommit(Frozen):
    """Everything one task produced. Evidence is stored first, so only citations appear here."""

    lease: Lease
    findings: tuple[Finding, ...] = ()
    nodes: tuple[GraphNode, ...] = ()
    edges: tuple[GraphEdge, ...] = ()
    granted: frozenset[Capability] = frozenset()
    chains: tuple[Chain, ...] = ()
    follow_ups: tuple[TaskDraft, ...] = ()
    events: tuple[EventDraft, ...] = ()
    # Capabilities this commit makes available to the rest of the run as verified evidence: the
    # execution-granted ``granted`` are always included, plus any whose concrete value a finding
    # here first surfaced (an execution-backed observed value). This is the wake signal matched
    # against parked dependencies by exact canonical root; it never confers possession.
    provides: frozenset[Capability] = frozenset()
    # Canonical hosts on which this commit surfaced a credential (a secret it granted or whose value
    # a finding here surfaced). They wake a parked dependency grounded on the same host even when
    # the credential's descriptive name differs -- an evidence-grounded reconsideration, matched by
    # resource, never by fuzzy name, and never conferring possession.
    provides_resources: frozenset[str] = frozenset()
    # Work this task parked because a capability it needed was not available. Registered in the same
    # transaction, and woken (its ``resume`` enqueued) either now, if the capability is already
    # available, or by a later commit that provides it -- so registration and wake-up share the
    # queue's transaction and cannot lose a notification between them.
    deferred: tuple[DeferredDependency, ...] = ()


class CommitResult(Frozen):
    """``already_committed`` means an earlier try of this same commit took effect."""

    already_committed: bool = False
    new_findings: int = 0
    new_tasks: int = 0


class CheckpointCommit(Frozen):
    """Completed, evidence-backed work to persist mid-task, without concluding the task.

    Carries only durability fields -- the findings an agent has already produced, the graph nodes
    and edges they imply, the execution-confirmed capabilities, and their events. It never carries
    follow-ups, chains, or deferrals, and never completes the task: those belong to conclusion. A
    checkpoint leaves the task leased so the same worker keeps investigating.
    """

    lease: Lease
    findings: tuple[Finding, ...] = ()
    nodes: tuple[GraphNode, ...] = ()
    edges: tuple[GraphEdge, ...] = ()
    granted: frozenset[Capability] = frozenset()
    events: tuple[EventDraft, ...] = ()


class CheckpointResult(Frozen):
    """``new_findings`` counts findings this checkpoint first recorded (merges are idempotent)."""

    new_findings: int = 0


class UnitOfWork(Protocol):
    """The only way an agent's results reach shared state."""

    async def commit(self, commit: TaskCommit, *, max_attempts: int) -> CommitResult:
        """Apply the whole commit and mark the task completed in one transaction.

        Fencing: locks the task row first, and raises ``LeaseLostError`` without writing anything
        if ``lease_version`` is stale or the task finished under another lease. Holding the row
        lock until commit means a concurrent claim either lands before this check, fencing this
        commit, or waits and then finds the task completed.

        Evidence: raises ``EvidenceNotFoundError`` if a citation names evidence absent from the
        run, or ``FindingRejectedError`` if its quote is not in that evidence. Nothing is written.

        Idempotency: safe to retry, including when a dropped connection hides whether the commit
        landed. If this lease already completed the task, nothing is written and the result has
        ``already_committed`` set. Findings, tasks, nodes, and edges merge on deterministic IDs,
        so two tasks reporting the same thing produce one row, and citations are unioned.

        Chain statuses move forward only: a validated or rejected chain never returns to proposed.

        Coalescing: a chain search follow-up joins any pending search instead of adding a row. It
        is guaranteed to observe this commit's results, because the pending search stays locked
        against claims until this transaction ends.

        Raises ``TransientError`` subclasses on database failure, with nothing applied or in the
        ambiguous case covered above. Retrying is always safe.
        """
        ...

    async def checkpoint(self, commit: CheckpointCommit, *, max_attempts: int) -> CheckpointResult:
        """Persist completed findings mid-task, in one transaction, without concluding the task.

        Fencing: locks the task row first and raises ``LeaseLostError`` without writing anything if
        the lease version is stale or the task is no longer leased (completed, superseded, or
        reclaimed). So a checkpoint from a fenced holder can never land -- the same guarantee a
        commit gives -- and the task is left leased for the holder to continue.

        Evidence: the same rule as ``commit`` -- a citation naming absent evidence or a quote not in
        it raises and nothing is written.

        Idempotency: safe to retry and safe to repeat. Findings, nodes, and edges merge on their
        deterministic IDs and citations union, so checkpointing the same finding twice records it
        once. ``granted`` capabilities union into attacker state. ``new_findings`` counts only those
        first recorded by this call.

        It never writes follow-ups or chains, never advances chain status, and never completes the
        task. A later ``commit`` re-including a checkpointed finding is an idempotent merge, so
        committed-at-conclusion and checkpointed-midway findings coexist as one row.

        Raises ``TransientError`` subclasses on database failure, with nothing applied. Retrying is
        always safe.
        """
        ...

    async def checkpointed_finding_ids(self, lease: Lease) -> frozenset[FindingId]:
        """Return every finding this task durably checkpointed, across all its attempts.

        The current lease is fenced before the read. Associations are written atomically with each
        checkpoint, so an ID here always names an accepted, persisted finding. Keeping ownership in
        a separate relation is necessary because a canonical finding row retains only its first
        reporter even when another task later checkpoints the same deterministic identity.
        """
        ...
