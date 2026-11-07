"""Each invariant is deliberately violated and must be caught; a clean snapshot has none."""

from __future__ import annotations

import pytest

from phalanx.core.ids import evidence_id, finding_id
from phalanx.core.invariants import (
    CheckpointOwnerRow,
    CitationRow,
    EnqueuedEvent,
    EvidenceRow,
    ExecutionRow,
    FindingRow,
    InvariantName,
    RunSnapshot,
    TaskRow,
    VerdictRow,
    check_invariants,
    final_search_id,
)
from phalanx.core.types import (
    Decision,
    FindingKind,
    RunId,
    RunStatus,
    TaskStatus,
    TaskType,
)

RUN = RunId("r1")
CONTENT = "open port 22 on web01"
EVIDENCE = evidence_id(CONTENT)
FINDING = finding_id(RUN, FindingKind.SERVICE, "web01", "ssh")
ENTRY = ("network:internet",)


def clean() -> RunSnapshot:
    return RunSnapshot(
        run_id=RUN,
        run_status=RunStatus.COMPLETED,
        tasks=(
            TaskRow(id="t1", type=TaskType.RECON, status=TaskStatus.COMPLETED),
            TaskRow(id="t2", type=TaskType.PROBE, status=TaskStatus.COMPLETED),
        ),
        findings=(
            FindingRow(
                id=FINDING, kind=FindingKind.SERVICE, subject="web01", key="ssh", reported_by="t1"
            ),
        ),
        evidence=(EvidenceRow(id=EVIDENCE, content=CONTENT),),
        citations=(
            CitationRow(finding_id=FINDING, evidence_id=EVIDENCE, run_id="r1", quote="port 22"),
        ),
        verdicts=(
            VerdictRow(
                id="v1",
                run_id="r1",
                task_id="t1",
                lease_version=1,
                step=0,
                fingerprint="fp",
                decision=Decision.ALLOW,
            ),
        ),
        executions=(
            ExecutionRow(
                run_id="r1",
                task_id="t1",
                lease_version=1,
                step=0,
                fingerprint="fp",
                verdict_id="v1",
                granted=("shell:web01",),
            ),
        ),
        attacker_capabilities=("network:internet", "shell:web01"),
        recorded_finding_ids=(FINDING,),
        enqueued=(EnqueuedEvent(task_id="t2", task_type=TaskType.PROBE),),
    )


def names(snapshot: RunSnapshot) -> set[InvariantName]:
    return {v.invariant for v in check_invariants(snapshot, ENTRY)}


def test_clean_snapshot_has_no_violations() -> None:
    assert check_invariants(clean(), ENTRY) == ()


def test_finding_event_without_row_is_lost() -> None:
    snap = clean().model_copy(update={"recorded_finding_ids": (FINDING, "ghost")})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.NO_LOST_FINDINGS, ("ghost",))


def test_finding_from_uncompleted_task_is_a_leak() -> None:
    tasks = (
        TaskRow(id="t1", type=TaskType.RECON, status=TaskStatus.LEASED),
        TaskRow(id="t2", type=TaskType.PROBE, status=TaskStatus.COMPLETED),
    )
    snap = clean().model_copy(update={"tasks": tasks, "run_status": RunStatus.RUNNING})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.NO_LOST_FINDINGS, (FINDING,))


def _dead(task: str = "t1") -> TaskRow:
    return TaskRow(id=task, type=TaskType.PROBE, status=TaskStatus.DEAD)


def _owned(task: str, finding: str = FINDING) -> CheckpointOwnerRow:
    return CheckpointOwnerRow(task_id=task, finding_id=finding)


def _checkpoint_then(status: TaskStatus, *, owner: bool = True) -> RunSnapshot:
    """The finding's reporter is t1, which checkpointed it then ended in ``status``. ``owner`` adds
    the durable ownership row. dead_letter_task_ids is kept consistent when t1 is DEAD."""
    tasks = (
        TaskRow(id="t1", type=TaskType.PROBE, status=status),
        TaskRow(id="t2", type=TaskType.PROBE, status=TaskStatus.COMPLETED),
    )
    update: dict[str, object] = {
        "tasks": tasks,
        "run_status": RunStatus.RUNNING,
        "checkpoint_ownership": (_owned("t1"),) if owner else (),
    }
    if status is TaskStatus.DEAD:
        update["dead_letter_task_ids"] = ("t1",)
    return clean().model_copy(update=update)


def test_checkpointed_finding_survives_a_terminal_refusal() -> None:
    # t1 checkpointed the finding, then its next call was a terminal provider refusal -> dead.
    assert InvariantName.NO_LOST_FINDINGS not in names(_checkpoint_then(TaskStatus.DEAD))


def test_checkpointed_finding_survives_a_worker_crash() -> None:
    # A crashed worker leaves the task leased; the checkpoint is still durable.
    assert InvariantName.NO_LOST_FINDINGS not in names(_checkpoint_then(TaskStatus.LEASED))


def test_checkpoint_then_normal_completion_is_valid() -> None:
    assert InvariantName.NO_LOST_FINDINGS not in names(_checkpoint_then(TaskStatus.COMPLETED))


def test_finding_from_a_failed_task_with_no_checkpoint_owner_is_still_a_leak() -> None:
    # A rolled-back/fenced checkpoint writes no ownership row: a genuine leak is still caught.
    assert InvariantName.NO_LOST_FINDINGS in names(_checkpoint_then(TaskStatus.DEAD, owner=False))


def test_checkpoint_owner_must_be_a_task_in_this_run() -> None:
    # An ownership row naming a task not in this run's snapshot cannot justify the finding.
    snap = _checkpoint_then(TaskStatus.DEAD).model_copy(
        update={"checkpoint_ownership": (_owned("t-from-another-run"),)}
    )
    assert InvariantName.NO_LOST_FINDINGS in names(snap)


def test_multiple_tasks_checkpointing_one_finding_is_valid() -> None:
    snap = _checkpoint_then(TaskStatus.DEAD).model_copy(
        update={"checkpoint_ownership": (_owned("t1"), _owned("t2"))}
    )
    assert InvariantName.NO_LOST_FINDINGS not in names(snap)


def test_two_ids_for_one_natural_key_are_duplicates() -> None:
    twin = FindingRow(
        id="other", kind=FindingKind.SERVICE, subject="web01", key="ssh", reported_by="t1"
    )
    cite = CitationRow(finding_id="other", evidence_id=EVIDENCE, run_id="r1", quote="port 22")
    base = clean()
    snap = base.model_copy(
        update={"findings": (*base.findings, twin), "citations": (*base.citations, cite)}
    )
    found = [
        v
        for v in check_invariants(snap, ENTRY)
        if v.invariant is InvariantName.NO_DUPLICATE_FINDINGS
    ]
    assert {i for v in found for i in v.ids} == {FINDING, "other"}


def test_id_not_derived_from_key_is_caught() -> None:
    bad = FindingRow(
        id=FINDING, kind=FindingKind.SERVICE, subject="web01", key="http", reported_by="t1"
    )
    snap = clean().model_copy(update={"findings": (bad,)})
    assert InvariantName.NO_DUPLICATE_FINDINGS in names(snap)


def test_enqueued_task_without_row_is_caught() -> None:
    snap = clean().model_copy(
        update={"enqueued": (EnqueuedEvent(task_id="gone", task_type=TaskType.PROBE),)}
    )
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.FOLLOW_UPS_EXIST, ("gone",))


OTHER_FINDING = finding_id(RUN, FindingKind.SERVICE, "web01", "http")
COALESCED = EnqueuedEvent(task_id="coalesced", task_type=TaskType.CHAIN_SEARCH)
LOST_PROBE = EnqueuedEvent(task_id="gone", task_type=TaskType.PROBE)
STOPPED_EARLY = (RunStatus.BUDGET_EXHAUSTED, RunStatus.FAILED, RunStatus.RUNNING)


def search(task: str, status: TaskStatus = TaskStatus.COMPLETED) -> TaskRow:
    return TaskRow(id=task, type=TaskType.CHAIN_SEARCH, status=status)


def final_over(
    findings: tuple[str, ...], generation: int = 0, status: TaskStatus = TaskStatus.COMPLETED
) -> TaskRow:
    return search(final_search_id(RUN, findings, generation), status)


def with_searches(
    *searches: TaskRow,
    run_status: RunStatus = RunStatus.COMPLETED,
    announced: tuple[EnqueuedEvent, ...] = (COALESCED,),
) -> RunSnapshot:
    """The clean run, whose only finding is FINDING, with one search announced and no row for it."""
    base = clean()
    return base.model_copy(
        update={
            "run_status": run_status,
            "tasks": (*base.tasks, *searches),
            "dead_letter_task_ids": tuple(
                row.id for row in searches if row.status is TaskStatus.DEAD
            ),
            "enqueued": announced,
        }
    )


def follow_up_violations(snapshot: RunSnapshot) -> set[tuple[str, ...]]:
    return {
        violation.ids
        for violation in check_invariants(snapshot, ENTRY)
        if violation.invariant is InvariantName.FOLLOW_UPS_EXIST
    }


class TestCoalescedSearchCoverage:
    """Nothing records what a search read, except a final search's ID, which names its findings."""

    def test_a_completed_final_search_over_the_complete_set_covers_it(self) -> None:
        assert check_invariants(with_searches(final_over((FINDING,))), ENTRY) == ()

    def test_finding_order_does_not_change_the_proof(self) -> None:
        one = final_search_id(RUN, (FINDING, OTHER_FINDING), 0)
        assert one == final_search_id(RUN, (OTHER_FINDING, FINDING), 0)

    def test_a_search_that_read_an_older_set_does_not_cover_a_later_finding(self) -> None:
        """It may well have completed after the finding. It still loaded its graph before it."""
        older = final_over(())
        assert follow_up_violations(with_searches(older)) == {("coalesced",)}

    def test_a_search_over_a_set_this_run_never_held_does_not_cover_it(self) -> None:
        superset = final_over((FINDING, OTHER_FINDING))
        assert follow_up_violations(with_searches(superset)) == {("coalesced",)}

    def test_an_ordinary_completed_search_proves_nothing_about_what_it_read(self) -> None:
        assert follow_up_violations(with_searches(search("trigger"))) == {("coalesced",)}

    @pytest.mark.parametrize(
        "status",
        [TaskStatus.PENDING, TaskStatus.LEASED, TaskStatus.DEAD, TaskStatus.SUPERSEDED],
    )
    def test_a_final_search_that_did_not_complete_covers_nothing(self, status: TaskStatus) -> None:
        snapshot = with_searches(final_over((FINDING,), status=status))
        assert follow_up_violations(snapshot) == {("coalesced",)}

    @pytest.mark.parametrize("gave_up", [TaskStatus.DEAD, TaskStatus.SUPERSEDED])
    def test_a_later_generation_repairs_one_that_covered_nothing(self, gave_up: TaskStatus) -> None:
        snapshot = with_searches(
            final_over((FINDING,), status=gave_up), final_over((FINDING,), generation=1)
        )
        assert check_invariants(snapshot, ENTRY) == ()

    def test_no_search_at_all_leaves_a_completed_run_uncovered(self) -> None:
        assert follow_up_violations(with_searches()) == {("coalesced",)}

    @pytest.mark.parametrize("status", STOPPED_EARLY)
    @pytest.mark.parametrize("left", list(TaskStatus))
    def test_a_run_stopped_early_makes_no_coverage_claim(
        self, status: RunStatus, left: TaskStatus
    ) -> None:
        """It never promised every chain, so an unfinished search is work left and not work lost."""
        snapshot = with_searches(search("the-one-it-joined", left), run_status=status)
        assert follow_up_violations(snapshot) == set()

    @pytest.mark.parametrize("status", STOPPED_EARLY)
    def test_a_stopped_run_with_no_search_row_at_all_lost_the_announced_one(
        self, status: RunStatus
    ) -> None:
        """Coalescing needs a search to join and rows are never deleted, so one must be there."""
        assert follow_up_violations(with_searches(run_status=status)) == {("coalesced",)}

    def test_an_exhausted_run_that_announced_a_search_with_no_task_rows_is_caught(self) -> None:
        snapshot = clean().model_copy(
            update={"run_status": RunStatus.BUDGET_EXHAUSTED, "tasks": (), "enqueued": (COALESCED,)}
        )
        assert follow_up_violations(snapshot) == {("coalesced",)}

    @pytest.mark.parametrize("status", [*STOPPED_EARLY, RunStatus.COMPLETED])
    def test_nothing_excuses_a_lost_follow_up_of_another_kind(self, status: RunStatus) -> None:
        """Not a stopped run, and not even a final search that really does cover the set."""
        snapshot = with_searches(
            final_over((FINDING,)), run_status=status, announced=(COALESCED, LOST_PROBE)
        )
        assert follow_up_violations(snapshot) == {("gone",)}


def test_finding_without_citation_is_caught() -> None:
    snap = clean().model_copy(update={"citations": ()})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.EVIDENCE_CITED, (FINDING,))


def test_citation_of_missing_evidence_is_caught() -> None:
    cite = CitationRow(finding_id=FINDING, evidence_id="nope", run_id="r1", quote="port 22")
    snap = clean().model_copy(update={"citations": (cite,)})
    assert names(snap) == {InvariantName.EVIDENCE_CITED}


def test_citation_from_another_run_is_caught() -> None:
    cite = CitationRow(finding_id=FINDING, evidence_id=EVIDENCE, run_id="r2", quote="port 22")
    snap = clean().model_copy(update={"citations": (cite,)})
    assert names(snap) == {InvariantName.EVIDENCE_CITED}


def test_quote_not_in_evidence_is_caught() -> None:
    cite = CitationRow(finding_id=FINDING, evidence_id=EVIDENCE, run_id="r1", quote="port 443")
    snap = clean().model_copy(update={"citations": (cite,)})
    assert names(snap) == {InvariantName.EVIDENCE_CITED}


def test_execution_without_verdict_is_caught() -> None:
    snap = clean().model_copy(update={"verdicts": ()})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.EXECUTION_HAS_ALLOW, ("t1/1/0",))


def test_execution_under_a_deny_is_caught() -> None:
    deny = clean().verdicts[0].model_copy(update={"decision": Decision.DENY})
    snap = clean().model_copy(update={"verdicts": (deny,)})
    assert InvariantName.EXECUTION_HAS_ALLOW in names(snap)


def test_allow_for_a_different_fingerprint_does_not_cover_execution() -> None:
    other = clean().verdicts[0].model_copy(update={"fingerprint": "different"})
    snap = clean().model_copy(update={"verdicts": (other,)})
    assert InvariantName.EXECUTION_HAS_ALLOW in names(snap)


def test_allow_for_a_different_lease_does_not_cover_execution() -> None:
    other = clean().verdicts[0].model_copy(update={"lease_version": 2})
    snap = clean().model_copy(update={"verdicts": (other,)})
    assert InvariantName.EXECUTION_HAS_ALLOW in names(snap)


def test_finished_run_with_open_task_is_caught() -> None:
    base = clean()
    stuck = TaskRow(id="t3", type=TaskType.PROBE, status=TaskStatus.PENDING)
    snap = base.model_copy(update={"tasks": (*base.tasks, stuck)})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.FINISHED_RUN_HAS_NO_OPEN_TASKS, ("t3",))


def test_running_run_may_have_open_tasks() -> None:
    base = clean()
    stuck = TaskRow(id="t3", type=TaskType.PROBE, status=TaskStatus.LEASED)
    snap = base.model_copy(update={"tasks": (*base.tasks, stuck), "run_status": RunStatus.RUNNING})
    assert check_invariants(snap, ENTRY) == ()


def test_dead_task_without_dead_letter_is_caught() -> None:
    base = clean()
    dead = TaskRow(id="t3", type=TaskType.PROBE, status=TaskStatus.DEAD)
    snap = base.model_copy(update={"tasks": (*base.tasks, dead)})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.DEAD_LETTER_MATCHES_DEAD_TASK, ("t3",))


def test_dead_letter_without_dead_task_is_caught() -> None:
    snap = clean().model_copy(update={"dead_letter_task_ids": ("t2",)})
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.DEAD_LETTER_MATCHES_DEAD_TASK, ("t2",))


def test_ungranted_capability_is_caught() -> None:
    snap = clean().model_copy(
        update={"attacker_capabilities": ("network:internet", "shell:web01", "admin:dc01")}
    )
    (v,) = check_invariants(snap, ENTRY)
    assert (v.invariant, v.ids) == (InvariantName.CAPABILITY_WAS_GRANTED, ("admin:dc01",))


def test_entry_capability_must_be_declared() -> None:
    undeclared = {v.invariant for v in check_invariants(clean(), ())}
    assert undeclared == {InvariantName.CAPABILITY_WAS_GRANTED}


@pytest.mark.parametrize("status", [RunStatus.BUDGET_EXHAUSTED, RunStatus.FAILED])
def test_a_run_that_stopped_early_may_leave_tasks_in_place(status: RunStatus) -> None:
    base = clean()
    left = TaskRow(id="t3", type=TaskType.PROBE, status=TaskStatus.PENDING)
    snap = base.model_copy(update={"tasks": (*base.tasks, left), "run_status": status})
    assert check_invariants(snap, ENTRY) == ()
