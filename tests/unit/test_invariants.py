"""Each invariant is deliberately violated and must be caught; a clean snapshot has none."""

from __future__ import annotations

import pytest

from phalanx.core.ids import evidence_id, finding_id
from phalanx.core.invariants import (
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


def test_coalesced_chain_search_is_not_a_violation() -> None:
    base = clean()
    snap = base.model_copy(
        update={
            "tasks": (
                *base.tasks,
                TaskRow(id="cs", type=TaskType.CHAIN_SEARCH, status=TaskStatus.COMPLETED),
            ),
            "enqueued": (EnqueuedEvent(task_id="cs2", task_type=TaskType.CHAIN_SEARCH),),
        }
    )
    assert check_invariants(snap, ENTRY) == ()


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
