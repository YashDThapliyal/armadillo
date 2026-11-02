"""The verdict on a chaos run: did the faults really fire, and did they change anything?

Every function returns the problems it can prove, and an empty tuple means none. ``verdict_message``
puts the seed first, because a failure nobody can reproduce teaches nobody anything.

Dead letters come out as a problem of their own. The plan gives every task more attempts than its
faults can cost, so one here is not bad luck to be retried. It would change results, and it needs
looking at.
"""

from __future__ import annotations

import signal
from collections import Counter
from collections.abc import Mapping, Sequence
from typing import Any, Protocol

from phalanx.chaos.harness import ChaosReport, DropRecord, FinalTask, QueryClass
from phalanx.chaos.plan import FaultKind
from phalanx.core.invariants import Violation
from phalanx.core.types import Chain, ChainStatus, Event, EventType, Finding, RunStatus, TaskStatus
from phalanx.events.schema import ChaosInjected, parse_payload
from phalanx.llm.interface import ModelRole
from phalanx.supervisor.supervisor import FAIL_CLOSED_REASON

_INJECTED_WORD = "injected"
IDLE_STATE = "idle"
_OPEN_OR_DEAD = frozenset({TaskStatus.PENDING, TaskStatus.LEASED, TaskStatus.DEAD})


class RunView(Protocol):
    """The parts of one finished run a comparison reads."""

    @property
    def status(self) -> RunStatus: ...
    @property
    def chains(self) -> tuple[Chain, ...]: ...
    @property
    def findings(self) -> tuple[Finding, ...]: ...
    @property
    def evidence_ids(self) -> tuple[str, ...]: ...
    @property
    def capabilities(self) -> tuple[str, ...]: ...
    @property
    def dead_letters(self) -> tuple[Mapping[str, Any], ...]: ...
    @property
    def violations(self) -> tuple[Violation, ...]: ...
    @property
    def events(self) -> tuple[Mapping[str, Any], ...]: ...


def _validated(run: RunView) -> tuple[Chain, ...]:
    return tuple(chain for chain in run.chains if chain.status is ChainStatus.VALIDATED)


def _results(run: RunView) -> Mapping[str, object]:
    """What a fault may not change. Attempt counts and verdicts may: a retry asks again."""
    validated = _validated(run)
    return {
        "status": run.status,
        "validated chains": sorted(chain.id for chain in validated),
        "weakness sets": sorted(sorted(chain.weaknesses) for chain in validated),
        "all chains": sorted((chain.id, chain.status.value) for chain in run.chains),
        "finding IDs": sorted(finding.id for finding in run.findings),
        "citations": sorted(
            (finding.id, ref.evidence_id) for finding in run.findings for ref in finding.evidence
        ),
        "evidence IDs": sorted(run.evidence_ids),
        "capabilities": sorted(run.capabilities),
    }


def compare_runs(clean: RunView, chaos: RunView) -> tuple[str, ...]:
    """Every way the chaos run differs from the clean run, or breaks an invariant."""
    expected, actual = _results(clean), _results(chaos)
    differences = tuple(
        f"{name} differ: clean {expected[name]!r}, chaos {actual[name]!r}"
        for name in expected
        if expected[name] != actual[name]
    )
    dead = tuple(
        f"chaos run dead-lettered task {row['task_id']}: {row['reason']}"
        for row in chaos.dead_letters
    )
    broken = tuple(
        f"{label} run broke {violation.invariant.value} on {violation.ids}: {violation.detail}"
        for label, run in (("clean", clean), ("chaos", chaos))
        for violation in run.violations
    )
    empty = () if _validated(clean) else ("the clean run validated no chain, so proves nothing",)
    return (*dead, *differences, *broken, *empty)


def _events_of(run: RunView, kind: EventType) -> tuple[Mapping[str, Any], ...]:
    return tuple(event for event in run.events if event["type"] == kind.value)


def _completed_lease(dedupe_key: str) -> int:
    """A commit keys its completion ``task_completed:<task>:<lease version>:done``."""
    return int(dedupe_key.rsplit(":", 2)[1])


def _task_problems(task: FinalTask, completions: Sequence[int]) -> tuple[str, ...]:
    status = TaskStatus(task.status)
    if status in _OPEN_OR_DEAD:
        return (f"task {task.id} ended {task.status}",)
    if status is not TaskStatus.COMPLETED:
        return (f"superseded task {task.id} also completed",) if completions else ()
    if len(completions) != 1:
        return (f"task {task.id} completed {len(completions)} times",)
    if completions[0] != task.lease_version:
        return (
            f"task {task.id} completed under lease {completions[0]}, "
            f"but its final lease is {task.lease_version}",
        )
    return ()


def _recorded(run: RunView) -> Counter[str]:
    return Counter(
        event["payload"]["finding_id"] for event in _events_of(run, EventType.FINDING_RECORDED)
    )


def _finding_problems(clean: RunView, chaos: RunView) -> tuple[str, ...]:
    natural = Counter((f.kind, f.subject, f.key) for f in chaos.findings)
    doubled = [key for key, count in natural.items() if count > 1]
    rows = (f"findings duplicated for {doubled}",) if doubled else ()
    if _recorded(chaos) != _recorded(clean):
        return (*rows, f"finding_recorded differs: {_recorded(clean)} vs {_recorded(chaos)}")
    return rows


def check_exactly_once(report: ChaosReport, clean: RunView, chaos: RunView) -> tuple[str, ...]:
    """No work lost or done twice: one completion per task, under its final lease."""
    leases_by_task = [
        (event["payload"]["task_id"], _completed_lease(event["dedupe_key"]))
        for event in _events_of(chaos, EventType.TASK_COMPLETED)
    ]
    known = {task.id for task in report.tasks}
    ghosts = tuple(
        f"completion for unknown task {task}" for task, _ in leases_by_task if task not in known
    )
    per_task = tuple(
        problem
        for task in report.tasks
        for problem in _task_problems(
            task, [lease for owner, lease in leases_by_task if owner == task.id]
        )
    )
    return (*ghosts, *per_task, *_finding_problems(clean, chaos))


def _kill_problems(report: ChaosReport) -> tuple[str, ...]:
    final = {task.id: task.lease_version for task in report.tasks}
    wrong_exit = tuple(
        f"worker {kill.pid} exited {kill.exit_code}, not by SIGKILL"
        for kill in report.kills
        if kill.exit_code != -signal.SIGKILL
    )
    stranded = tuple(task for kill in report.kills for task in kill.stranded)
    costless = () if stranded else ("no kill stranded a task",)
    unreclaimed = tuple(
        f"task {task.id} was stranded at lease {task.lease_version} and never reclaimed"
        for task in stranded
        if final.get(task.id, 0) <= task.lease_version
    )
    return (*wrong_exit, *costless, *unreclaimed)


def _model_problems(report: ChaosReport, chaos: RunView) -> tuple[str, ...]:
    """Each injected error must show up as a task handed back because of it.

    A model's error names its reply. A judge's does not reach the task at all, since the supervisor
    keeps its reason fixed, so it shows as an action nobody decided, which is the point of it.
    """
    reasons = tuple(
        event["payload"]["reason"] for event in _events_of(chaos, EventType.TASK_RETURNED)
    )
    named = tuple(reason for reason in reasons if _INJECTED_WORD in reason)

    def retried(where: str) -> int:
        return sum(where in reason for reason in named)

    agents = tuple(fault for fault in report.model_errors if fault.role is not ModelRole.JUDGE)
    needed = Counter(fault.where for fault in agents)
    judged = len(report.model_errors) - len(agents)
    undecided = sum(FAIL_CLOSED_REASON in reason for reason in reasons)
    missed = (
        (f"{judged} injected judge errors, but {undecided} undecided actions were retried",)
        if undecided < judged
        else ()
    )
    return (
        *(
            f"{count} injected errors for {where}, but {retried(where)} retried model calls"
            for where, count in needed.items()
            if retried(where) < count
        ),
        *missed,
    )


def _logged_kind(raw: Mapping[str, Any]) -> str:
    payload = parse_payload(Event.model_validate(raw))
    if not isinstance(payload, ChaosInjected):
        raise TypeError(f"expected a chaos event, got {type(payload).__name__}")
    return payload.kind


def _event_problems(report: ChaosReport, chaos: RunView) -> tuple[str, ...]:
    logged = Counter(_logged_kind(event) for event in _events_of(chaos, EventType.CHAOS_INJECTED))
    fired = {
        FaultKind.KILL_WORKER.value: len(report.kills),
        FaultKind.DROP_CONNECTIONS.value: len(report.drops),
        FaultKind.MODEL_ERROR.value: len(report.model_errors),
    }
    return tuple(
        f"{count} {kind} faults fired but {logged[kind]} {EventType.CHAOS_INJECTED.value} events"
        for kind, count in fired.items()
        if logged[kind] != count
    )


def _one_drop_problems(drop: DropRecord) -> tuple[str, ...]:
    if not drop.backends:
        return ("a drop terminated no backend",)
    hit = ", ".join(f"{b.pid} ({b.state}, {b.query_class.value})" for b in drop.backends)
    idle = tuple(
        f"a drop terminated an idle backend: {hit}" for b in drop.backends if b.state == IDLE_STATE
    )
    wrote = any(b.query_class is QueryClass.WRITE for b in drop.backends)
    return (*idle, *(() if wrote else (f"a drop targeted no backend observed in a write: {hit}",)))


def _drop_problems(report: ChaosReport) -> tuple[str, ...]:
    alive = report.backends_surviving_termination
    return (
        *(problem for drop in report.drops for problem in _one_drop_problems(drop)),
        *((f"backends outlived termination: {alive}",) if alive else ()),
    )


def prove_faults_fired(report: ChaosReport, chaos: RunView) -> tuple[str, ...]:
    """A chaos run where nothing happened proves nothing, so it must not pass."""
    unfired = tuple(
        f"{fault.kind.value} due after {fault.after_completed} tasks never fired"
        for fault in report.unfired
    )
    missing = tuple(
        f"no {name} fired"
        for name, fired in (
            (FaultKind.KILL_WORKER.value, report.kills),
            (FaultKind.DROP_CONNECTIONS.value, report.drops),
            (FaultKind.MODEL_ERROR.value, report.model_errors),
        )
        if not fired
    )
    unclaimed = tuple(
        f"model fault {fault.label} never fired"
        for fault in report.plan.model
        if fault not in report.model_errors
    )
    reclaimed = any(task.lease_version > 1 for task in report.tasks)
    no_retry = () if reclaimed else ("no task has a lease_version above 1",)
    return (
        *unfired,
        *missing,
        *unclaimed,
        *no_retry,
        *_drop_problems(report),
        *_kill_problems(report),
        *_model_problems(report, chaos),
        *_event_problems(report, chaos),
    )


def prove_drops_targeted_in_flight_writes(reports: Sequence[ChaosReport]) -> tuple[str, ...]:
    """Across a seed set, some drop was aimed at a backend observed in a write. No more than that.

    The harness samples ``pg_stat_activity`` and terminates in one statement, but a sampled backend
    can still commit before its termination lands, so this cannot say any write was really cut off.
    Exact proof of recovery from a killed write lives in the deterministic tests, which park a
    writer inside its transaction and kill it there:

    - Unit of work, ``tests/integration/test_uow_postgres.py``, ``TestLostConnection``:
      ``test_a_backend_killed_inside_commit_rolls_back_and_the_retry_applies`` and
      ``test_with_retries_off_the_kill_surfaces_typed_and_nothing_is_applied``.
    - Queue, ``tests/integration/test_queue_postgres.py``, ``TestDroppedConnection``:
      ``test_fenced_write_surfaces_typed_and_the_pool_recovers`` and
      ``test_claim_transaction_surfaces_typed_and_rolls_back``.
    """
    targeted = any(
        backend.query_class is QueryClass.WRITE
        for report in reports
        for drop in report.drops
        for backend in drop.backends
    )
    if targeted:
        return ()
    return (f"{len(reports)} chaos runs aimed no drop at a backend observed in a write",)


def verdict_message(seed: int, problems: Sequence[str], log: str = "") -> str:
    listed = "\n".join(f"- {problem}" for problem in problems)
    return f"chaos seed {seed} (reproduce with CHAOS_SEEDS={seed}):\n{listed}\n{log}"
