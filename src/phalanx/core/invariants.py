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
- A chain search announced but not inserted coalesced into a search that was pending, and nothing
  records which, or what that search read. A completion time proves nothing: a search that loaded
  its graph early and finished late did not read a later finding. The one proof of what was read is
  a final search's ID, derived from its exact findings: see ``check_follow_ups_exist``.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Collection, Iterable
from enum import StrEnum

from phalanx.core.ids import finding_id, task_id
from phalanx.core.types import (
    Decision,
    FindingKind,
    Frozen,
    RunId,
    RunStatus,
    TaskId,
    TaskStatus,
    TaskType,
)

# Still going, or stopped early on purpose. A budget stop and a failure leave tasks in place.
_MAY_LEAVE_TASKS = frozenset({RunStatus.RUNNING, RunStatus.BUDGET_EXHAUSTED, RunStatus.FAILED})
_OPEN_TASK_STATUSES = frozenset({TaskStatus.PENDING, TaskStatus.LEASED})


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


class CheckpointOwnerRow(Frozen):
    """A durable ``task_checkpoint_findings`` association: a task that checkpointed a finding before
    concluding. Written in the checkpoint's own transaction, so a rolled-back or fenced checkpoint
    leaves none, and one finding may have several (more than one task may checkpoint it)."""

    task_id: str
    finding_id: str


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
    checkpoint_ownership: tuple[CheckpointOwnerRow, ...] = ()


def final_search_id(run_id: RunId, findings: Iterable[str], generation: int) -> TaskId:
    """The orchestrator's final chain search over exactly this set of findings.

    The one definition, shared with the checker: this ID is the proof of which findings a completed
    final search covered. A generation is a retry of the same set after a search covered nothing.
    """
    key = f"final:{generation}:" + ",".join(sorted(findings))
    return task_id(run_id, TaskType.CHAIN_SEARCH, key)


def _violation(name: InvariantName, ids: Collection[str], detail: str) -> tuple[Violation, ...]:
    if not ids:
        return ()
    return (Violation(invariant=name, ids=tuple(sorted(ids)), detail=detail),)


def check_no_lost_findings(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    existing = {f.id for f in snapshot.findings}
    completed = {t.id for t in snapshot.tasks if t.status is TaskStatus.COMPLETED}
    # A finding may be established before its task concludes, by a durable checkpoint. Ownership is
    # the task_checkpoint_findings association, written in the checkpoint's own transaction, so a
    # rolled-back or fenced checkpoint leaves no row. Require the owner to be a real task of this
    # run's snapshot (the row's foreign keys already pin it to this run), so neither a cross-run
    # association nor a phantom owner can launder a finding. This is not a blanket exemption for
    # non-completed tasks: a finding from a failed task with no ownership row is still a leak.
    task_ids = {t.id for t in snapshot.tasks}
    checkpoint_owned = {
        owner.finding_id for owner in snapshot.checkpoint_ownership if owner.task_id in task_ids
    }
    unowned = {
        f.id
        for f in snapshot.findings
        if f.reported_by not in completed and f.id not in checkpoint_owned
    }
    missing = set(snapshot.recorded_finding_ids) - existing
    return _violation(
        InvariantName.NO_LOST_FINDINGS,
        missing,
        "finding_recorded event names a finding with no row",
    ) + _violation(
        InvariantName.NO_LOST_FINDINGS,
        unowned,
        "finding has neither a completed-task commit nor a durable checkpoint owner",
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


def _final_search_covers_the_run(snapshot: RunSnapshot) -> bool:
    """Whether a completed final search read every finding this run now holds.

    Findings are never deleted and the orchestrator enqueues this search only once the set is what
    its ID says, so one that completed read at least that set. Each generation exists only after
    those before it, so a run with this many searches has no generation at or past that number.
    """
    searches = tuple(t for t in snapshot.tasks if t.type is TaskType.CHAIN_SEARCH)
    completed = {t.id for t in searches if t.status is TaskStatus.COMPLETED}
    findings = tuple(f.id for f in snapshot.findings)
    return any(
        final_search_id(snapshot.run_id, findings, generation) in completed
        for generation in range(len(searches))
    )


def _missing_searches_are_excused(snapshot: RunSnapshot) -> bool:
    if snapshot.run_status is RunStatus.COMPLETED:
        return _final_search_covers_the_run(snapshot)
    return any(t.type is TaskType.CHAIN_SEARCH for t in snapshot.tasks)


def check_follow_ups_exist(snapshot: RunSnapshot) -> tuple[Violation, ...]:
    """Every announced task has a row. Only a chain search may go without one, having coalesced.

    A completed run claims every finding was searched, so its missing search needs the proof above.
    A run that stopped early makes no such claim: what a missing search would have found is work
    left undone, like its pending tasks. But coalescing needs a search to join, and task rows are
    never deleted, so a stopped run with no search row in any status lost what it announced. No
    other kind of task is ever excused, in any run, since a follow-up that is not a search cannot
    coalesce and is simply lost.

    In a stopped run, a surviving chain search row of any status excuses a missing search
    follow-up. The schema does not record which search absorbed which trigger, and a stopped run
    makes no coverage claim, so nothing finer can be checked. A completed run is held to the exact
    final search.
    """
    have = {t.id for t in snapshot.tasks}
    lost = {e.task_id for e in snapshot.enqueued if e.task_id not in have}
    searches = {
        e.task_id
        for e in snapshot.enqueued
        if e.task_id in lost and e.task_type is TaskType.CHAIN_SEARCH
    }
    excused = searches if _missing_searches_are_excused(snapshot) else set()
    return _violation(
        InvariantName.FOLLOW_UPS_EXIST,
        lost - excused,
        "task_enqueued event names a task with no row",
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
    stuck = {t.id for t in snapshot.tasks if t.status in _OPEN_TASK_STATUSES}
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
