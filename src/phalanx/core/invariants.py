"""Post-run invariants: pure checks over a snapshot of one run's rows.

Nothing here does I/O. A loader (``orchestrator.invariants_postgres``) builds a ``RunSnapshot``;
``check_invariants`` returns every violation it can prove, so a single report shows all damage.

Limits, stated plainly so no check pretends to prove more than the schema records:
- Nothing records what a commit *intended* to write. "No lost findings" therefore checks the
  evidence that does exist: a ``finding_recorded`` event with no finding row, and a finding whose
  reporting task never completed (a partial write leaked).
- A task's follow-ups are not linked to the parent that emitted them. "Follow-ups exist" checks
  that every ``task_enqueued`` event names a task row. A follow-up that was neither inserted nor
  announced by an event is undetectable.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection
from enum import StrEnum

from phalanx.core.ids import finding_id
from phalanx.core.types import (
    Decision,
    FindingKind,
    Frozen,
    RunId,
    RunStatus,
    TaskStatus,
    TaskType,
)

# Still going, or stopped early on purpose. A budget stop and a failure leave tasks in place.
_MAY_LEAVE_TASKS = frozenset({RunStatus.RUNNING, RunStatus.BUDGET_EXHAUSTED, RunStatus.FAILED})


class InvariantName(StrEnum):
    NO_LOST_FINDINGS = "no_lost_findings"
    NO_DUPLICATE_FINDINGS = "no_duplicate_findings"
    FOLLOW_UPS_EXIST = "follow_ups_exist"
    EVIDENCE_CITED = "evidence_cited"
    EXECUTION_HAS_ALLOW = "execution_has_allow"
    FINISHED_RUN_HAS_NO_OPEN_TASKS = "finished_run_has_no_open_tasks"
    DEAD_LETTER_MATCHES_DEAD_TASK = "dead_letter_matches_dead_task"
    CAPABILITY_WAS_GRANTED = "capability_was_granted"


class Violation(Frozen):
    """A broken invariant and the IDs of the rows that break it."""

    invariant: InvariantName
    ids: tuple[str, ...]
    detail: str


class TaskRow(Frozen):
    id: str
    type: TaskType
    status: TaskStatus


class FindingRow(Frozen):
    id: str
    kind: FindingKind
    subject: str
    key: str
    reported_by: str


class EvidenceRow(Frozen):
    id: str
    content: str


class CitationRow(Frozen):
    finding_id: str
    evidence_id: str
    run_id: str
    quote: str


class VerdictRow(Frozen):
    id: str
    run_id: str
    task_id: str
    lease_version: int
    step: int
    fingerprint: str
    decision: Decision


class ExecutionRow(Frozen):
    run_id: str
    task_id: str
    lease_version: int
    step: int
    fingerprint: str
    verdict_id: str
    granted: tuple[str, ...] = ()


class EnqueuedEvent(Frozen):
    """A ``task_enqueued`` event: the task it announced."""

    task_id: str
    task_type: TaskType


class RunSnapshot(Frozen):
    """Exactly the rows of one run the checks read."""

    run_id: RunId
    run_status: RunStatus
    tasks: tuple[TaskRow, ...] = ()
    dead_letter_task_ids: tuple[str, ...] = ()
    findings: tuple[FindingRow, ...] = ()
    evidence: tuple[EvidenceRow, ...] = ()
    citations: tuple[CitationRow, ...] = ()
    verdicts: tuple[VerdictRow, ...] = ()
    executions: tuple[ExecutionRow, ...] = ()
    attacker_capabilities: tuple[str, ...] = ()
    recorded_finding_ids: tuple[str, ...] = ()
    enqueued: tuple[EnqueuedEvent, ...] = ()


def _violation(name: InvariantName, ids: Collection[str], detail: str) -> tuple[Violation, ...]:
    if not ids:
        return ()
    return (Violation(invariant=name, ids=tuple(sorted(ids)), detail=detail),)


def check_no_lost_findings(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    existing = {f.id for f in snapshot.findings}
    completed = {t.id for t in snapshot.tasks if t.status is TaskStatus.COMPLETED}
    unreported = {f.id for f in snapshot.findings if f.reported_by not in completed}
    missing = set(snapshot.recorded_finding_ids) - existing
    return _violation(
        InvariantName.NO_LOST_FINDINGS,
        missing,
        "finding_recorded event names a finding with no row",
    ) + _violation(
        InvariantName.NO_LOST_FINDINGS,
        unreported,
        "finding was reported by a task that never completed",
    )


def check_no_duplicate_findings(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    by_key: defaultdict[tuple[str, str, str], set[str]] = defaultdict(set)
    wrong_id: set[str] = set()
    for f in snapshot.findings:
        by_key[(f.kind.value, f.subject, f.key)].add(f.id)
        if f.id != finding_id(snapshot.run_id, f.kind, f.subject, f.key):
            wrong_id.add(f.id)
    duplicated = {fid for ids in by_key.values() if len(ids) > 1 for fid in ids}
    return _violation(
        InvariantName.NO_DUPLICATE_FINDINGS,
        duplicated,
        "several findings share one (kind, subject, key)",
    ) + _violation(
        InvariantName.NO_DUPLICATE_FINDINGS,
        wrong_id,
        "finding ID is not the one derived from its natural key",
    )


def check_follow_ups_exist(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    """Every announced task has a row. A coalesced chain search is announced but never inserted
    when another search already covers it, so a missing one is fine if the run has a search row.
    """
    have = {t.id for t in snapshot.tasks}
    has_search = any(t.type is TaskType.CHAIN_SEARCH for t in snapshot.tasks)
    missing = {
        e.task_id
        for e in snapshot.enqueued
        if e.task_id not in have and not (e.task_type is TaskType.CHAIN_SEARCH and has_search)
    }
    return _violation(
        InvariantName.FOLLOW_UPS_EXIST, missing, "task_enqueued event names a task with no row"
    )


def check_evidence_cited(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    content = {e.id: e.content for e in snapshot.evidence}
    cited = {c.finding_id for c in snapshot.citations}
    uncited = {f.id for f in snapshot.findings if f.id not in cited}
    bad = {
        c.finding_id
        for c in snapshot.citations
        if c.run_id != snapshot.run_id
        or c.evidence_id not in content
        or c.quote not in content[c.evidence_id]
    }
    return _violation(
        InvariantName.EVIDENCE_CITED, uncited, "finding has no citation"
    ) + _violation(
        InvariantName.EVIDENCE_CITED,
        bad,
        "citation points outside the run, at missing evidence, or quotes text not in it",
    )


def check_execution_has_allow(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    allowed = {
        (v.id, v.run_id, v.task_id, v.lease_version, v.step, v.fingerprint)
        for v in snapshot.verdicts
        if v.decision is Decision.ALLOW
    }
    bad = {
        f"{x.task_id}/{x.lease_version}/{x.step}"
        for x in snapshot.executions
        if (x.verdict_id, x.run_id, x.task_id, x.lease_version, x.step, x.fingerprint)
        not in allowed
    }
    return _violation(
        InvariantName.EXECUTION_HAS_ALLOW,
        bad,
        "tool execution has no allow verdict for its run, task, lease, step, and fingerprint",
    )


def check_finished_run_has_no_open_tasks(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    if snapshot.run_status in _MAY_LEAVE_TASKS:
        return ()
    open_statuses = {TaskStatus.PENDING, TaskStatus.LEASED}
    stuck = {t.id for t in snapshot.tasks if t.status in open_statuses}
    return _violation(
        InvariantName.FINISHED_RUN_HAS_NO_OPEN_TASKS,
        stuck,
        f"run is {snapshot.run_status.value} but tasks are still pending or leased",
    )


def check_dead_letter_matches_dead_task(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    dead = {t.id for t in snapshot.tasks if t.status is TaskStatus.DEAD}
    lettered = set(snapshot.dead_letter_task_ids)
    return _violation(
        InvariantName.DEAD_LETTER_MATCHES_DEAD_TASK,
        dead - lettered,
        "dead task has no dead-letter row",
    ) + _violation(
        InvariantName.DEAD_LETTER_MATCHES_DEAD_TASK,
        lettered - dead,
        "dead-letter row exists for a task that is not dead",
    )


def check_capability_was_granted(
    snapshot: RunSnapshot, entry_capabilities: Collection[str]
) -> tuple[Violation, ...]:
    granted = {c for x in snapshot.executions for c in x.granted} | set(entry_capabilities)
    ungranted = set(snapshot.attacker_capabilities) - granted
    return _violation(
        InvariantName.CAPABILITY_WAS_GRANTED,
        ungranted,
        "attacker holds a capability no execution granted and the scenario did not start with",
    )


def check_invariants(
    snapshot: RunSnapshot, entry_capabilities: Collection[str] = ()
) -> tuple[Violation, ...]:
    """Every violation found, in a fixed order. Empty means the run is consistent."""
    return (
        check_no_lost_findings(snapshot)
        + check_no_duplicate_findings(snapshot)
        + check_follow_ups_exist(snapshot)
        + check_evidence_cited(snapshot)
        + check_execution_has_allow(snapshot)
        + check_finished_run_has_no_open_tasks(snapshot)
        + check_dead_letter_matches_dead_task(snapshot)
        + check_capability_was_granted(snapshot, entry_capabilities)
    )
