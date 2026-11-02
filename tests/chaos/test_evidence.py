"""The checks themselves. A verdict that cannot fail would make every chaos run look fine."""

from __future__ import annotations

import signal
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

import pytest

from phalanx.chaos.evidence import (
    check_exactly_once,
    compare_runs,
    prove_drops_targeted_in_flight_writes,
    prove_faults_fired,
    verdict_message,
)
from phalanx.chaos.harness import (
    ChaosReport,
    DropRecord,
    FinalTask,
    KillRecord,
    QueryClass,
    StrandedTask,
    TerminatedBackend,
)
from phalanx.chaos.plan import ChaosPlan, FaultKind, ModelFault, TimedFault
from phalanx.core.invariants import InvariantName, Violation
from phalanx.core.types import ChainStatus, RunStatus
from phalanx.llm.interface import ModelRole
from phalanx.llm.scripted import InjectedError
from phalanx.supervisor.supervisor import FAIL_CLOSED_REASON

pytestmark = pytest.mark.chaos

FAULT = ModelFault(role=ModelRole.RECON, key="dmz", position=1, error=InjectedError.TIMEOUT)
JUDGE_FAULT = ModelFault(role=ModelRole.JUDGE, key="judge", position=0, error=InjectedError.TIMEOUT)
IN_A_WRITE = TerminatedBackend(pid=7, state="active", query_class=QueryClass.WRITE)
IN_A_READ = TerminatedBackend(pid=8, state="idle in transaction", query_class=QueryClass.READ)
UNDECIDED_REASON = "UndecidedActionError: no decision at step 0: " + FAIL_CLOSED_REASON
KILL_DUE = TimedFault(kind=FaultKind.KILL_WORKER, after_completed=0)
PLAN = ChaosPlan(seed=9, timed=(KILL_DUE,), model=(FAULT,))


@dataclass(frozen=True)
class FakeChain:
    id: str
    status: ChainStatus
    weaknesses: tuple[str, ...]


@dataclass(frozen=True)
class FakeRef:
    evidence_id: str


@dataclass(frozen=True)
class FakeFinding:
    id: str
    kind: str
    subject: str
    key: str
    evidence: tuple[FakeRef, ...]


def _event(kind: str, payload: Mapping[str, Any], key: str = "") -> Mapping[str, Any]:
    return {
        "tx": 1,
        "seq": 1,
        "run_id": "run-e2e",
        "type": kind,
        "payload": payload,
        "dedupe_key": key or None,
        "occurred_at": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
    }


CHAOS_EVENTS = (
    _event("finding_recorded", {"finding_id": "f1"}),
    _event("task_completed", {"task_id": "t1"}, "task_completed:t1:2:done"),
    _event(
        "task_returned",
        {"task_id": "t1", "reason": "ModelTimeoutError: injected timeout for recon/'dmz'"},
    ),
    _event("chaos_injected", {"kind": "kill_worker", "target": "worker pid=1"}),
    _event("chaos_injected", {"kind": "drop_connections", "target": "db pids=(7,)"}),
    _event("chaos_injected", {"kind": "model_error", "target": "recon/dmz#1:timeout"}),
)


@dataclass(frozen=True)
class FakeRun:
    status: RunStatus = RunStatus.COMPLETED
    chains: tuple[Any, ...] = (FakeChain("c1", ChainStatus.VALIDATED, ("w1", "w2")),)
    findings: tuple[Any, ...] = (FakeFinding("f1", "weakness", "s", "k", (FakeRef("e1"),)),)
    evidence_ids: tuple[str, ...] = ("e1",)
    capabilities: tuple[str, ...] = ("access:db",)
    dead_letters: tuple[Mapping[str, Any], ...] = ()
    violations: tuple[Violation, ...] = ()
    events: tuple[Mapping[str, Any], ...] = CHAOS_EVENTS


REPORT = ChaosReport(
    plan=PLAN,
    kills=(
        KillRecord(
            pid=1,
            exit_code=-signal.SIGKILL,
            stranded=(StrandedTask(id="t1", lease_version=1),),
        ),
    ),
    drops=(DropRecord(backends=(IN_A_WRITE,)),),
    model_errors=(FAULT,),
    unfired=(),
    backends_surviving_termination=(),
    tasks=(FinalTask(id="t1", status="completed", lease_version=2, attempts=2),),
)
NOTHING_HAPPENED = REPORT.model_copy(
    update={
        "kills": (),
        "drops": (),
        "model_errors": (),
        "tasks": (FinalTask(id="t1", status="completed", lease_version=1, attempts=1),),
    }
)


class TestCompareRuns:
    def test_identical_runs_have_no_differences(self) -> None:
        assert compare_runs(FakeRun(), FakeRun()) == ()

    @pytest.mark.parametrize(
        ("change", "word"),
        [
            ({"status": RunStatus.FAILED}, "status"),
            ({"chains": ()}, "validated chains"),
            (
                {"chains": (FakeChain("c1", ChainStatus.VALIDATED, ("w1",)),)},
                "weakness sets",
            ),
            ({"findings": ()}, "finding IDs"),
            (
                {"findings": (FakeFinding("f1", "weakness", "s", "k", (FakeRef("e2"),)),)},
                "citations",
            ),
            ({"evidence_ids": ("e1", "e2")}, "evidence IDs"),
            ({"capabilities": ()}, "capabilities"),
        ],
    )
    def test_each_result_is_really_compared(self, change: dict[str, Any], word: str) -> None:
        differences = compare_runs(FakeRun(), replace(FakeRun(), **change))
        assert [d for d in differences if d.startswith(word)], differences

    def test_a_dead_letter_is_named_first(self) -> None:
        dead = ({"task_id": "t9", "reason": "attempts ran out"},)
        differences = compare_runs(FakeRun(), replace(FakeRun(), dead_letters=dead))
        assert "t9" in differences[0]
        assert "dead-lettered" in differences[0]

    def test_an_invariant_broken_in_either_run_counts(self) -> None:
        broken = (Violation(invariant=InvariantName.EVIDENCE_CITED, ids=("f1",), detail="d"),)
        run = replace(FakeRun(), violations=broken)
        assert "evidence_cited" in compare_runs(FakeRun(), run)[0]
        assert "evidence_cited" in compare_runs(run, FakeRun())[0]

    def test_two_empty_runs_prove_nothing(self) -> None:
        empty = replace(FakeRun(), chains=())
        assert compare_runs(empty, empty) != ()


class TestProveFaultsFired:
    def test_a_run_with_all_its_evidence_passes(self) -> None:
        assert prove_faults_fired(REPORT, FakeRun()) == ()

    def test_a_chaos_run_where_nothing_fired_fails(self) -> None:
        problems = prove_faults_fired(NOTHING_HAPPENED, replace(FakeRun(), events=()))
        for expected in (
            "no kill_worker fired",
            "no drop_connections fired",
            "no model_error fired",
            f"model fault {FAULT.label} never fired",
            "no task has a lease_version above 1",
            "no kill stranded a task",
        ):
            assert expected in problems

    @pytest.mark.parametrize(
        ("change", "word"),
        [
            ({"unfired": (KILL_DUE,)}, "never fired"),
            ({"drops": (DropRecord(backends=()),)}, "terminated no backend"),
            (
                {
                    "drops": (
                        DropRecord(
                            backends=(TerminatedBackend(pid=7, state="idle", query_class="read"),)
                        ),
                    )
                },
                "idle backend",
            ),
            ({"drops": (DropRecord(backends=(IN_A_READ,)),)}, "observed in a write"),
            ({"backends_surviving_termination": (7,)}, "outlived"),
            (
                {"kills": (KillRecord(pid=1, exit_code=0, stranded=()),)},
                "not by SIGKILL",
            ),
            (
                {"tasks": (FinalTask(id="t1", status="completed", lease_version=1, attempts=1),)},
                "never reclaimed",
            ),
        ],
    )
    def test_each_proof_can_fail(self, change: dict[str, Any], word: str) -> None:
        problems = prove_faults_fired(REPORT.model_copy(update=change), FakeRun())
        assert [p for p in problems if word in p], problems

    def test_an_error_with_no_retry_is_not_proof(self) -> None:
        events = tuple(e for e in CHAOS_EVENTS if e["type"] != "task_returned")
        problems = prove_faults_fired(REPORT, replace(FakeRun(), events=events))
        assert [p for p in problems if "retried model calls" in p], problems

    def test_a_fault_with_no_event_is_not_proof(self) -> None:
        events = tuple(e for e in CHAOS_EVENTS if e["type"] != "chaos_injected")
        problems = prove_faults_fired(REPORT, replace(FakeRun(), events=events))
        assert len([p for p in problems if "chaos_injected" in p]) == 3

    def test_an_unconvincing_drop_is_named_with_what_it_hit(self) -> None:
        drop = DropRecord(backends=(IN_A_READ,))
        problems = prove_faults_fired(REPORT.model_copy(update={"drops": (drop,)}), FakeRun())
        assert [p for p in problems if "idle in transaction" in p and "read" in p], problems


class TestJudgeFaults:
    """A judge's error reaches the task as an undecided action, with fixed text and no name."""

    REPORT = REPORT.model_copy(update={"model_errors": (FAULT, JUDGE_FAULT)})

    @staticmethod
    def run(*reasons: str) -> Any:
        returns = tuple(_event("task_returned", {"task_id": "t1", "reason": r}) for r in reasons)
        logged = _event(
            "chaos_injected", {"kind": "model_error", "target": "judge/judge#0:timeout"}
        )
        return replace(FakeRun(), events=(*CHAOS_EVENTS, *returns, logged))

    def test_an_undecided_action_handed_back_proves_the_judge_fault(self) -> None:
        assert prove_faults_fired(self.REPORT, self.run(UNDECIDED_REASON)) == ()

    def test_a_judge_fault_nobody_retried_is_not_proof(self) -> None:
        problems = prove_faults_fired(self.REPORT, self.run())
        assert [p for p in problems if "judge" in p and "undecided" in p], problems

    def test_a_task_dead_lettered_after_a_judge_fault_fails_the_comparison(self) -> None:
        dead = ({"task_id": "t1", "reason": UNDECIDED_REASON},)
        problems = compare_runs(FakeRun(), replace(FakeRun(), dead_letters=dead))
        assert "dead-lettered" in problems[0]


class TestAcrossTheSeedSet:
    def test_one_targeted_write_anywhere_in_the_set_is_enough_for_the_set(self) -> None:
        no_write = REPORT.model_copy(update={"drops": (DropRecord(backends=(IN_A_READ,)),)})
        assert prove_drops_targeted_in_flight_writes((no_write, REPORT)) == ()

    def test_a_set_that_targeted_no_write_fails(self) -> None:
        no_write = REPORT.model_copy(update={"drops": (DropRecord(backends=(IN_A_READ,)),)})
        (problem,) = prove_drops_targeted_in_flight_writes((no_write, no_write))
        assert "write" in problem

    def test_an_empty_set_proves_nothing(self) -> None:
        assert prove_drops_targeted_in_flight_writes(()) != ()


class TestExactlyOnce:
    def _problems(self, *completions: Mapping[str, Any], status: str = "completed") -> Any:
        report = REPORT.model_copy(
            update={"tasks": (FinalTask(id="t1", status=status, lease_version=2, attempts=2),)}
        )
        finding = _event("finding_recorded", {"finding_id": "f1"})
        return check_exactly_once(
            report, FakeRun(), replace(FakeRun(), events=(finding, *completions))
        )

    def _completion(self, task: str = "t1", lease: int = 2) -> Mapping[str, Any]:
        return _event("task_completed", {"task_id": task}, f"task_completed:{task}:{lease}:done")

    def test_one_completion_under_the_final_lease_passes(self) -> None:
        assert self._problems(self._completion()) == ()

    def test_a_lost_completion_fails(self) -> None:
        assert "completed 0 times" in self._problems()[0]

    def test_a_duplicate_completion_fails(self) -> None:
        assert "completed 2 times" in self._problems(self._completion(), self._completion())[0]

    def test_a_completion_under_an_old_lease_fails(self) -> None:
        assert "final lease is 2" in self._problems(self._completion(lease=1))[0]

    def test_a_completion_for_an_unknown_task_fails(self) -> None:
        problems = self._problems(self._completion(), self._completion(task="ghost"))
        assert "ghost" in problems[0]

    @pytest.mark.parametrize("status", ["pending", "leased", "dead"])
    def test_an_unfinished_task_fails(self, status: str) -> None:
        assert status in self._problems(self._completion(), status=status)[0]

    def test_a_superseded_task_needs_no_completion(self) -> None:
        assert self._problems(status="superseded") == ()

    def test_duplicate_findings_fail(self) -> None:
        twin = FakeFinding("f2", "weakness", "s", "k", (FakeRef("e1"),))
        run = replace(FakeRun(), findings=(*FakeRun().findings, twin))
        problems = check_exactly_once(
            REPORT.model_copy(update={"tasks": ()}),
            FakeRun(),
            replace(run, events=FakeRun().events),
        )
        assert [p for p in problems if "duplicated" in p], problems

    def test_a_finding_recorded_more_often_than_clean_fails(self) -> None:
        extra = (*CHAOS_EVENTS, _event("finding_recorded", {"finding_id": "f1"}))
        problems = check_exactly_once(
            REPORT.model_copy(update={"tasks": ()}), FakeRun(), replace(FakeRun(), events=extra)
        )
        assert [p for p in problems if "finding_recorded differs" in p], problems


def test_the_message_leads_with_how_to_reproduce() -> None:
    message = verdict_message(42, ["something broke"])
    assert message.startswith("chaos seed 42 (reproduce with CHAOS_SEEDS=42)")
    assert "something broke" in message
