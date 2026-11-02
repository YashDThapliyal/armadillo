"""The headline claim: kill anything mid-run and the results do not change.

Each seed gets one clean run and one chaos run, shared by every test for that seed, and each in its
own database. Default seeds fit in CI. ``CHAOS_SEEDS=3,17`` runs exactly those, to reproduce a
failure, and ``CHAOS_SEED_COUNT=50`` runs seeds 1 through 50.
"""

from __future__ import annotations

import asyncio
import os
import signal
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import asyncpg
import pytest
from swarm_rig import (
    RUN,
    SCENARIO,
    SCRIPT,
    SETTINGS,
    RunRecord,
    outcome_of,
    run_swarm,
)

from phalanx.chaos.evidence import (
    check_exactly_once,
    compare_runs,
    prove_drops_targeted_in_flight_writes,
    prove_faults_fired,
    verdict_message,
)
from phalanx.chaos.harness import (
    ChaosConfigError,
    ChaosDeadlineError,
    ChaosHarness,
    ChaosReport,
)
from phalanx.chaos.plan import ChaosPlan, read_script
from phalanx.core.chains import ground_truth
from phalanx.core.types import ChainStatus, RunStatus
from phalanx.sim.loader import load_scenario

pytestmark = pytest.mark.chaos

DEFAULT_SEEDS = (1, 2, 3, 4, 5)
# The rig's fresh databases are named with this. Faults may be aimed nowhere else.
RIG_DATABASE_PREFIX = "phalanx_e2e_"
INITIAL_WORKERS = 3
CLEAN_WORKERS = 2
ATTEMPTS_SETTING = "PHALANX_MAX_TASK_ATTEMPTS"
CASE_DEADLINE_S = 100.0
ADMIN_DSN = os.environ.get(
    "PHALANX_DATABASE_URL", "postgresql://phalanx:phalanx@localhost:5432/phalanx"
)
CONNECT_TIMEOUT_S = 5.0


def _seeds() -> tuple[int, ...]:
    listed = os.environ.get("CHAOS_SEEDS")
    if listed:
        return tuple(int(seed) for seed in listed.split(","))
    count = os.environ.get("CHAOS_SEED_COUNT")
    return tuple(range(1, int(count) + 1)) if count else DEFAULT_SEEDS


@dataclass(frozen=True)
class Case:
    seed: int
    clean: RunRecord
    chaos: RunRecord
    report: ChaosReport
    bystander_survived: bool


async def _run_case(seed: int, directory: Path) -> Case:
    """The bystander is a live connection to another database on the same server."""
    script = read_script(SCRIPT)
    plan = ChaosPlan.generate(seed, script)
    harness = ChaosHarness(
        plan, script, directory / "faults", run_id=RUN, database_prefix=RIG_DATABASE_PREFIX
    )
    bystander = await asyncpg.connect(ADMIN_DSN, timeout=CONNECT_TIMEOUT_S)
    try:
        clean = await run_swarm(directory / "clean", processes=CLEAN_WORKERS)
        chaos = await run_swarm(
            directory / "chaos",
            processes=INITIAL_WORKERS,
            worker_prefix=harness.worker_prefix(),
            midway=harness.drive,
        )
        survived = await bystander.fetchval("SELECT 1") == 1
    finally:
        await bystander.close(timeout=CONNECT_TIMEOUT_S)
    return Case(seed, clean, chaos, harness.report, survived)


type CaseFor = Callable[[int], Case]


@pytest.fixture(scope="module")
def case_for(tmp_path_factory: pytest.TempPathFactory) -> CaseFor:
    """Each seed runs once, whoever asks first, and a failure is remembered as one."""
    outcomes: dict[int, Case | AssertionError] = {}

    def run_seed(seed: int) -> Case | AssertionError:
        plan = ChaosPlan.generate(seed, read_script(SCRIPT))
        directory = tmp_path_factory.mktemp(f"chaos-{seed}")

        async def bounded() -> Case:
            async with asyncio.timeout(CASE_DEADLINE_S):
                return await _run_case(seed, directory)

        with pytest.MonkeyPatch.context() as patch:
            patch.setitem(SETTINGS, ATTEMPTS_SETTING, str(plan.task_attempts()))
            try:
                return asyncio.run(bounded())
            except (AssertionError, ChaosConfigError, ChaosDeadlineError) as error:
                return AssertionError(verdict_message(seed, [str(error)]))

    def outcome(seed: int) -> Case:
        if seed not in outcomes:
            outcomes[seed] = run_seed(seed)
        found = outcomes[seed]
        if isinstance(found, AssertionError):
            raise found
        return found

    return outcome


@pytest.fixture(scope="module", params=_seeds(), ids=lambda seed: f"seed={seed}")
def case(request: pytest.FixtureRequest, case_for: CaseFor) -> Case:
    return case_for(request.param)


def _require_none(case: Case, problems: tuple[str, ...]) -> None:
    assert problems == (), verdict_message(case.seed, problems, case.chaos.log)


class TestResultsDoNotChange:
    def test_nothing_was_dead_lettered_and_results_match_the_clean_run(self, case: Case) -> None:
        _require_none(case, compare_runs(case.clean, case.chaos))

    def test_the_e2e_definition_of_results_agrees(self, case: Case) -> None:
        assert outcome_of(case.chaos) == outcome_of(case.clean), verdict_message(
            case.seed, ["outcome differs"], case.chaos.log
        )

    def test_both_runs_found_the_planted_chain(self, case: Case) -> None:
        scenario = load_scenario(SCENARIO)
        truth = ground_truth(
            scenario.entry_capabilities,
            scenario.weaknesses,
            scenario.crown_jewel.capability,
            max_length=len(scenario.weaknesses),
        )
        expected = {frozenset(step.id for step in chain) for chain in truth.chains}
        assert expected
        for record in (case.clean, case.chaos):
            validated = [c for c in record.chains if c.status is ChainStatus.VALIDATED]
            assert {frozenset(c.weaknesses) for c in validated} == expected
            assert record.status is RunStatus.COMPLETED


class TestInvariants:
    def test_all_hold_under_chaos(self, case: Case) -> None:
        assert case.chaos.violations == (), verdict_message(
            case.seed, [str(v) for v in case.chaos.violations], case.chaos.log
        )


class TestEveryFaultReallyFired:
    def test_the_evidence_proves_each_fault_type(self, case: Case) -> None:
        _require_none(case, prove_faults_fired(case.report, case.chaos))

    def test_a_killed_worker_lost_a_lease_that_a_replacement_took_over(self, case: Case) -> None:
        versions = {task.id: task.lease_version for task in case.report.tasks}
        stranded = [task for kill in case.report.kills for task in kill.stranded]
        assert stranded, verdict_message(case.seed, ["no kill stranded a task"])
        assert all(versions[task.id] > task.lease_version for task in stranded)

    def test_killed_workers_were_replaced(self, case: Case) -> None:
        kills = len(case.report.kills)
        assert kills > 0
        assert len(case.chaos.worker_exits) == INITIAL_WORKERS + kills
        assert case.chaos.worker_exits.count(-signal.SIGKILL) == kills

    def test_no_worker_failed_on_its_own(self, case: Case) -> None:
        unexpected = [code for code in case.chaos.worker_exits if code not in (0, -signal.SIGKILL)]
        assert unexpected == [], verdict_message(case.seed, [str(unexpected)], case.chaos.log)
        assert case.chaos.orchestrator_exit == 0, verdict_message(
            case.seed, ["orchestrator failed"], case.chaos.log
        )

    def test_drops_stayed_inside_the_test_database(self, case: Case) -> None:
        assert case.bystander_survived


def test_the_seed_set_aimed_drops_at_backends_observed_writing(case_for: CaseFor) -> None:
    """Asked of the whole set, so it holds however many seeds this run was given."""
    reports = tuple(case_for(seed).report for seed in _seeds())
    assert prove_drops_targeted_in_flight_writes(reports) == ()


class TestNoWorkLostOrDuplicated:
    def test_every_task_completed_exactly_once_under_its_final_lease(self, case: Case) -> None:
        _require_none(case, check_exactly_once(case.report, case.clean, case.chaos))


async def test_the_harness_refuses_a_database_it_does_not_own(tmp_path: Path) -> None:
    """The server is shared. No fault may reach the admin database or another agent's."""
    script = read_script(SCRIPT)
    harness = ChaosHarness(
        ChaosPlan.generate(1, script),
        script,
        tmp_path,
        run_id=RUN,
        database_prefix=RIG_DATABASE_PREFIX,
    )

    class NoSwarm:
        dsn = ADMIN_DSN
        orchestrator = None
        workers: list[asyncio.subprocess.Process] = []  # noqa: RUF012 - never used

        async def start_worker(self, prefix: tuple[str, ...]) -> None:
            raise AssertionError("must not reach the swarm")

        async def wait_finished(self) -> tuple[int, tuple[int, ...]]:
            raise AssertionError("must not reach the swarm")

    monitor = await asyncpg.connect(ADMIN_DSN, timeout=CONNECT_TIMEOUT_S)
    try:
        with pytest.raises(ChaosConfigError, match="refusing"):
            await harness.drive(NoSwarm(), monitor)
    finally:
        await monitor.close(timeout=CONNECT_TIMEOUT_S)
