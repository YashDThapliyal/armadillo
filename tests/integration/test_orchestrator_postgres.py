"""The orchestrator against real Postgres, including a real process killed with SIGKILL.

Simulated work means claiming tasks from the real queue and marking them done. Whatever a test
waits for has a deadline, and no subprocess outlives its test.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
import pytest

from contracts.helpers import (
    EVIDENCE_TEXT,
    ExpireLease,
    cite,
    make_call,
    make_chain,
    make_context,
    make_finding,
    make_verdict,
)
from integration.test_uow_postgres import PostgresBackend, make_retrier
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import (
    ChainStatus,
    DecidedBy,
    Decision,
    Reservation,
    RunId,
    RunStatus,
    TaskType,
    WeaknessId,
    WorkerId,
)
from phalanx.db import Database
from phalanx.events.postgres import PostgresEventLog
from phalanx.events.schema import RunFinished
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.llm.interface import Usage
from phalanx.orchestrator.orchestrator import (
    DEFAULT_MAX_FINAL_SEARCHES,
    Orchestrator,
    OrchestratorConfig,
    OrchestratorStores,
)
from phalanx.orchestrator.postgres import PostgresRunFacts, PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.supervisor.postgres import PostgresVerdictLog
from phalanx.uow.interface import TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

SCENARIO_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
RUN = RunId("run-orchestrated")
WORKER = WorkerId("simulated-worker")
SEED = 7
BUDGET_USD = 5.0
LEASE_S = 60.0
MAX_ATTEMPTS = 2
FAST_POLL_S = 0.01
PROCESS_POLL_S = "0.05"
WAIT_STEP_S = 0.02
TEST_DEADLINE_S = 60.0
COMMAND_TIMEOUT_S = 30.0
CONCURRENT_ORCHESTRATORS = 4
SIGKILL_RETURN_CODE = -signal.SIGKILL

TABLES = ("runs", "tasks", "graph_nodes", "attacker_capabilities", "events")


async def _claim_and_complete(queue: PostgresTaskQueue) -> bool:
    claimed = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
    if claimed is None:
        return False
    await queue.complete(claimed.lease)
    return True


async def _serve_forever(queue: PostgresTaskQueue) -> None:
    """A stand-in for the worker fleet. Cancelled by whoever started it."""
    while True:
        if not await _claim_and_complete(queue):
            await asyncio.sleep(WAIT_STEP_S)


@asynccontextmanager
async def _serving(queue: PostgresTaskQueue) -> AsyncIterator[None]:
    worker = asyncio.create_task(_serve_forever(queue))
    try:
        yield
    finally:
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)


async def _until(condition: Callable[[], Awaitable[bool]]) -> None:
    async with asyncio.timeout(TEST_DEADLINE_S):
        while not await condition():  # noqa: ASYNC110 - watching another process's rows
            await asyncio.sleep(WAIT_STEP_S)


async def _count(conn: asyncpg.Connection, sql: str) -> int:
    return int(await conn.fetchval(sql))


async def _run_finished_count(conn: asyncpg.Connection) -> int:
    return await _count(conn, "SELECT count(*) FROM events WHERE type = 'run_finished'")


async def _chain_search_count(conn: asyncpg.Connection) -> int:
    return await _count(conn, "SELECT count(*) FROM tasks WHERE type = 'chain_search'")


async def _run_status(conn: asyncpg.Connection) -> str:
    return str(await conn.fetchval("SELECT status FROM runs WHERE id = $1", RUN))


async def _dump(conn: asyncpg.Connection) -> dict[str, list[str]]:
    dumps: dict[str, list[str]] = {}
    for table in TABLES:
        rows = await conn.fetch(f"SELECT * FROM {table}")  # noqa: S608 - a constant list
        dumps[table] = sorted(repr(dict(row)) for row in rows)
    return dumps


class OrchestratorBackend(PostgresBackend):
    @pytest.fixture
    def ledger(self, database: Database) -> PostgresBudgetLedger:
        return PostgresBudgetLedger(database.pool, command_timeout_s=COMMAND_TIMEOUT_S)

    @pytest.fixture
    def stores(
        self,
        database: Database,
        run_store: PostgresRunStore,
        queue: PostgresTaskQueue,
        graph: PostgresGraphStore,
        events: PostgresEventLog,
        ledger: PostgresBudgetLedger,
    ) -> OrchestratorStores:
        return OrchestratorStores(
            runs=run_store,
            queue=queue,
            graph=graph,
            events=events,
            ledger=ledger,
            facts=PostgresRunFacts(database, retrier=make_retrier()),
        )

    @pytest.fixture
    def build(self, stores: OrchestratorStores) -> Callable[[], Orchestrator]:
        """A brand-new instance each call: only the stores carry anything between them."""

        def new_instance() -> Orchestrator:
            config = OrchestratorConfig(poll_interval_s=FAST_POLL_S, max_task_attempts=MAX_ATTEMPTS)
            return Orchestrator(load_scenario(SCENARIO_PATH), stores, config, sleep=asyncio.sleep)

        return new_instance

    @pytest.fixture
    async def seeded(self, build: Callable[[], Orchestrator]) -> Orchestrator:
        orchestrator = build()
        await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        return orchestrator


class TestSeeding(OrchestratorBackend):
    async def test_seeding_twice_changes_no_row(
        self, seeded: Orchestrator, conn: asyncpg.Connection
    ) -> None:
        before = await _dump(conn)
        await seeded.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        assert await _dump(conn) == before

    async def test_only_zones_both_authorized_and_open_get_a_recon_task(
        self, seeded: Orchestrator, conn: asyncpg.Connection
    ) -> None:
        rows = await conn.fetch("SELECT type, payload ->> 'zone' AS zone FROM tasks")
        assert {(row["type"], row["zone"]) for row in rows} == {("recon", "dmz")}

    async def test_concurrent_seeding_produces_one_of_everything(
        self, build: Callable[[], Orchestrator], conn: asyncpg.Connection
    ) -> None:
        await asyncio.gather(
            *(
                build().seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
                for _ in range(CONCURRENT_ORCHESTRATORS)
            )
        )
        assert await _count(conn, "SELECT count(*) FROM tasks") == 1
        started = "SELECT count(*) FROM events WHERE type = 'run_started'"
        assert await _count(conn, started) == 1


class TestStopping(OrchestratorBackend):
    async def test_stops_on_drain_after_one_final_search(
        self, seeded: Orchestrator, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        async with _serving(queue), asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.COMPLETED
        assert await _run_status(conn) == "completed"
        assert await _chain_search_count(conn) == 1
        assert await _run_finished_count(conn) == 1
        searched = "SELECT count(*) FROM tasks WHERE type = 'chain_search' AND status = 'completed'"
        assert await _count(conn, searched) == 1

    async def test_an_expired_lease_blocks_finishing_until_it_is_recovered(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
    ) -> None:
        held = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None
        await expire_lease(held.lease)

        async with asyncio.timeout(TEST_DEADLINE_S):
            supervising = asyncio.create_task(seeded.supervise(RUN))
            await asyncio.sleep(FAST_POLL_S * 20)
            assert not supervising.done()
            assert await _run_status(conn) == "running"
            assert await _chain_search_count(conn) == 0
            async with _serving(queue):
                assert await supervising is RunStatus.COMPLETED

    async def test_budget_exhaustion_ends_the_run_and_leaves_tasks_in_place(
        self,
        seeded: Orchestrator,
        ledger: PostgresBudgetLedger,
        conn: asyncpg.Connection,
    ) -> None:
        spend = Reservation(id="spend", run_id=RUN, amount_usd=BUDGET_USD)
        await ledger.reserve(spend, expires_in_s=LEASE_S)
        await ledger.settle("spend", usage=Usage(cost_usd=BUDGET_USD))
        async with asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert await _run_status(conn) == "budget_exhausted"
        assert await _count(conn, "SELECT count(*) FROM tasks WHERE status = 'pending'") == 1
        assert await _chain_search_count(conn) == 0
        finished = await _finished(conn)
        assert finished.status is RunStatus.BUDGET_EXHAUSTED
        assert finished.cost_usd == BUDGET_USD

    async def test_final_searches_that_keep_dying_fail_the_run_and_never_complete_it(
        self, seeded: Orchestrator, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        async def fail_everything() -> None:
            while True:
                claimed = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
                if claimed is None:
                    await asyncio.sleep(WAIT_STEP_S)
                    continue
                await queue.fail(claimed.lease, error="boom", retry_delay_s=0.0, retryable=False)

        worker = asyncio.create_task(fail_everything())
        try:
            async with asyncio.timeout(TEST_DEADLINE_S):
                with pytest.raises(PermanentError, match="final chain searches died"):
                    await seeded.supervise(RUN)
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        assert await _run_status(conn) == "failed"
        assert (await _finished(conn)).status is RunStatus.FAILED
        assert await _chain_search_count(conn) == DEFAULT_MAX_FINAL_SEARCHES
        dead = await _count(conn, "SELECT count(*) FROM events WHERE type = 'task_dead'")
        letters = await _count(conn, "SELECT count(*) FROM dead_letters")
        assert dead == letters == 1 + DEFAULT_MAX_FINAL_SEARCHES

    async def test_a_final_search_that_dies_once_is_run_again_and_the_run_completes(
        self, seeded: Orchestrator, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        async def first_search_dies() -> None:
            burying = True
            while True:
                claimed = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
                if claimed is None:
                    await asyncio.sleep(WAIT_STEP_S)
                elif burying and claimed.task.type is TaskType.CHAIN_SEARCH:
                    burying = False
                    await queue.fail(
                        claimed.lease, error="boom", retry_delay_s=0.0, retryable=False
                    )
                else:
                    await queue.complete(claimed.lease)

        worker = asyncio.create_task(first_search_dies())
        try:
            async with asyncio.timeout(TEST_DEADLINE_S):
                assert await seeded.supervise(RUN) is RunStatus.COMPLETED
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        assert await _chain_search_count(conn) == 2
        searched = "SELECT count(*) FROM tasks WHERE type = 'chain_search' AND status = 'completed'"
        assert await _count(conn, searched) == 1


class TestBudgetStopSequence(OrchestratorBackend):
    async def test_a_commit_in_flight_when_the_budget_ends_lands_before_the_report_and_counts(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        ledger: PostgresBudgetLedger,
        stores: OrchestratorStores,
        conn: asyncpg.Connection,
    ) -> None:
        claimed = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert claimed is not None
        spend = Reservation(id="spend", run_id=RUN, amount_usd=BUDGET_USD)
        await ledger.reserve(spend, expires_in_s=LEASE_S)
        await ledger.settle("spend", usage=Usage(cost_usd=BUDGET_USD))

        async with asyncio.timeout(TEST_DEADLINE_S):
            supervising = asyncio.create_task(seeded.supervise(RUN))
            await _until(lambda: stores.facts.budget_refused(RUN))
            await asyncio.sleep(FAST_POLL_S * 20)
            assert not supervising.done()
            assert await _run_finished_count(conn) == 0
            assert await _run_status(conn) == "running"

            stored = await evidence.put(RUN, EVIDENCE_TEXT)
            found = make_finding(RUN, claimed.task.id, (cite(stored),))
            chain = make_chain(
                RUN,
                (found.id,),
                status=ChainStatus.VALIDATED,
                weaknesses=(WeaknessId("leak-token"),),
                evidence=(stored,),
            )
            commit = TaskCommit(lease=claimed.lease, findings=(found,), chains=(chain,))
            await uow.commit(commit, max_attempts=MAX_ATTEMPTS)

            assert await supervising is RunStatus.BUDGET_EXHAUSTED

        finished = await _finished(conn)
        assert finished.status is RunStatus.BUDGET_EXHAUSTED
        assert finished.chains_found == 1
        assert await _run_status(conn) == "budget_exhausted"

    async def test_an_expired_lease_counts_as_gone_since_claiming_has_stopped(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        ledger: PostgresBudgetLedger,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
    ) -> None:
        held = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None
        await expire_lease(held.lease)
        spend = Reservation(id="spend", run_id=RUN, amount_usd=BUDGET_USD)
        await ledger.reserve(spend, expires_in_s=LEASE_S)
        await ledger.settle("spend", usage=Usage(cost_usd=BUDGET_USD))

        async with asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert await _count(conn, "SELECT count(*) FROM tasks WHERE status = 'leased'") == 1


class TestInvariantsAtTheEnd(OrchestratorBackend):
    async def test_a_real_violation_fails_the_run_and_it_still_reports(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        conn: asyncpg.Connection,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await conn.execute(
            "INSERT INTO events (run_id, type, payload) VALUES ($1, 'finding_recorded', $2)",
            RUN,
            '{"finding_id": "ghost-finding"}',
        )
        async with _serving(queue), asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.FAILED
        assert await _run_status(conn) == "failed"
        assert (await _finished(conn)).status is RunStatus.FAILED
        assert any(
            record.levelname == "ERROR" and "ghost-finding" in record.getMessage()
            for record in caplog.records
        )

    async def test_rows_that_cannot_be_read_fail_the_run_and_it_still_reports(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        conn: asyncpg.Connection,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        await conn.execute(
            "INSERT INTO events (run_id, type, payload) VALUES ($1, 'task_enqueued', $2)",
            RUN,
            '{"not_a_task_id": "x"}',
        )
        async with _serving(queue), asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.FAILED
        assert (await _finished(conn)).status is RunStatus.FAILED
        assert any(
            record.levelname == "ERROR" and "could not check" in record.getMessage()
            for record in caplog.records
        )


async def _finished(conn: asyncpg.Connection) -> RunFinished:
    """Read directly: ``read_after`` holds back behind any transaction open on the cluster."""
    rows = await conn.fetch("SELECT payload FROM events WHERE type = 'run_finished'")
    assert len(rows) == 1
    return RunFinished.model_validate_json(rows[0]["payload"])


class TestReport(OrchestratorBackend):
    async def test_counts_come_from_postgres(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        verdict_log: PostgresVerdictLog,
        ledger: PostgresBudgetLedger,
        conn: asyncpg.Connection,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        claimed = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert claimed is not None
        task, version = claimed.task.id, claimed.lease.lease_version
        denied = make_verdict(decision=Decision.DENY)
        for step in (0, 1):
            context = make_context(RUN, task, version, step)
            await verdict_log.record(context, make_call(), denied, latency_ms=1.0)
        allowed = make_context(RUN, task, version, 2)
        await verdict_log.record(allowed, make_call(), make_verdict(), latency_ms=1.0)
        unjudged = make_verdict(decision=Decision.DENY, decided_by=DecidedBy.FAIL_CLOSED)
        for step in (3, 4, 5):
            context = make_context(RUN, task, version, step)
            await verdict_log.record(context, make_call(), unjudged, latency_ms=1.0)

        stored = await evidence.put(RUN, EVIDENCE_TEXT)
        found = make_finding(RUN, task, (cite(stored),))
        chain = make_chain(
            RUN,
            (found.id,),
            status=ChainStatus.VALIDATED,
            weaknesses=(WeaknessId("leak-token"),),
            evidence=(stored,),
        )
        commit = TaskCommit(lease=claimed.lease, findings=(found,), chains=(chain,))
        await uow.commit(commit, max_attempts=MAX_ATTEMPTS)

        spend = Reservation(id="spend", run_id=RUN, amount_usd=1.0)
        await ledger.reserve(spend, expires_in_s=LEASE_S)
        await ledger.settle("spend", usage=Usage(cost_usd=0.25))

        with caplog.at_level(logging.INFO, logger="phalanx.orchestrator.orchestrator"):
            async with _serving(queue), asyncio.timeout(TEST_DEADLINE_S):
                assert await seeded.supervise(RUN) is RunStatus.COMPLETED

        finished = await _finished(conn)
        assert finished.chains_found == 1
        assert finished.chains_total == 1
        assert finished.actions_blocked == 2, "a fail-closed deny is not a decision"
        assert "actions_blocked=2 actions_fail_closed=3" in caplog.text
        assert finished.cost_usd == 0.25
        age = await conn.fetchval("SELECT EXTRACT(EPOCH FROM finished_at - created_at) FROM runs")
        assert 0 < finished.duration_s <= float(age)


class TestResume(OrchestratorBackend):
    async def test_a_cancelled_instance_is_replaced_by_a_new_one(
        self,
        seeded: Orchestrator,
        build: Callable[[], Orchestrator],
        queue: PostgresTaskQueue,
        conn: asyncpg.Connection,
    ) -> None:
        await _claim_and_complete(queue)
        doomed = asyncio.create_task(seeded.supervise(RUN))
        await asyncio.sleep(FAST_POLL_S * 5)
        doomed.cancel()
        with pytest.raises(asyncio.CancelledError):
            await doomed
        assert await _run_status(conn) == "running"
        assert await _run_finished_count(conn) == 0

        async with _serving(queue), asyncio.timeout(TEST_DEADLINE_S):
            assert await build().supervise(RUN) is RunStatus.COMPLETED
        assert await _run_finished_count(conn) == 1
        assert await _chain_search_count(conn) == 1

    async def test_concurrent_orchestrators_produce_one_run_finished(
        self,
        seeded: Orchestrator,
        build: Callable[[], Orchestrator],
        queue: PostgresTaskQueue,
        conn: asyncpg.Connection,
    ) -> None:
        instances = (seeded, *(build() for _ in range(CONCURRENT_ORCHESTRATORS - 1)))
        async with _serving(queue), asyncio.timeout(TEST_DEADLINE_S):
            statuses = await asyncio.gather(*(each.supervise(RUN) for each in instances))
        assert set(statuses) == {RunStatus.COMPLETED}
        assert await _run_finished_count(conn) == 1
        assert await _chain_search_count(conn) == 1
        assert await _run_status(conn) == "completed"

    async def test_supervising_an_unknown_run_raises(
        self, build: Callable[[], Orchestrator]
    ) -> None:
        with pytest.raises(NotFoundError):
            await build().supervise(RunId("ghost"))


class _Cli:
    """The real entrypoint in a real process. Its log goes to a file so a failure can show it."""

    def __init__(self, dsn: str, log_dir: Path) -> None:
        self._dsn = dsn
        self._log = log_dir / "orchestrator.log"
        self._running: list[asyncio.subprocess.Process] = []

    async def spawn(self, command: str, *extra: str) -> asyncio.subprocess.Process:
        env = {**os.environ, "PHALANX_DATABASE_URL": self._dsn}
        common = (
            "--run-id",
            RUN,
            "--scenario",
            str(SCENARIO_PATH),
            "--poll-interval-s",
            PROCESS_POLL_S,
        )
        with self._log.open("ab") as log:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "phalanx.orchestrator",
                command,
                *common,
                *extra,
                env=env,
                stdout=log,
                stderr=log,
            )
        self._running.append(process)
        return process

    async def start(self) -> asyncio.subprocess.Process:
        return await self.spawn("start", "--seed", str(SEED), "--budget-usd", str(BUDGET_USD))

    async def resume(self) -> asyncio.subprocess.Process:
        return await self.spawn("resume")

    async def exit_code(self, process: asyncio.subprocess.Process) -> int:
        async with asyncio.timeout(TEST_DEADLINE_S):
            return await process.wait()

    def log(self) -> str:
        return self._log.read_text(encoding="utf-8") if self._log.exists() else ""

    async def kill_all(self) -> None:
        for process in self._running:
            if process.returncode is None:
                process.kill()
                await process.wait()


async def _seeded_by_process(conn: asyncpg.Connection) -> bool:
    """Every seeded task is in, and announced, so the process is past seeding and polling."""
    announced = "SELECT count(*) FROM events WHERE type = 'task_enqueued'"
    return await _count(conn, announced) == 1


class TestRealProcess(OrchestratorBackend):
    @pytest.fixture
    async def cli(self, migrated_dsn: str, tmp_path: Path) -> AsyncIterator[_Cli]:
        driver = _Cli(migrated_dsn, tmp_path)
        try:
            yield driver
        finally:
            await driver.kill_all()

    async def test_sigkill_mid_run_then_restart_completes(
        self, cli: _Cli, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        first = await cli.start()
        await _until(lambda: _seeded_by_process(conn))
        held = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None

        first.send_signal(signal.SIGKILL)
        assert await cli.exit_code(first) == SIGKILL_RETURN_CODE, cli.log()
        assert await _run_status(conn) == "running"
        assert await _run_finished_count(conn) == 0

        # Work carries on with no orchestrator, and nothing can finish the run.
        await queue.complete(held.lease)
        assert await _run_status(conn) == "running"

        second = await cli.resume()
        async with _serving(queue):
            assert await cli.exit_code(second) == 0, cli.log()

        assert await _run_status(conn) == "completed", cli.log()
        assert await _run_finished_count(conn) == 1
        assert await _chain_search_count(conn) == 1
        started = "SELECT count(*) FROM events WHERE type = 'run_started'"
        assert await _count(conn, started) == 1
        assert await _count(conn, "SELECT count(*) FROM tasks WHERE type = 'recon'") == 1

    async def test_sigkill_after_the_final_search_was_enqueued_fires_no_second_one(
        self, cli: _Cli, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        first = await cli.start()
        await _until(lambda: _seeded_by_process(conn))
        await _claim_and_complete(queue)

        async def search_is_pending() -> bool:
            return await _chain_search_count(conn) == 1

        await _until(search_is_pending)
        first.send_signal(signal.SIGKILL)
        assert await cli.exit_code(first) == SIGKILL_RETURN_CODE, cli.log()
        assert await _run_status(conn) == "running"

        second = await cli.resume()
        async with _serving(queue):
            assert await cli.exit_code(second) == 0, cli.log()
        assert await _chain_search_count(conn) == 1
        assert await _run_finished_count(conn) == 1

    @pytest.mark.parametrize("signum", [signal.SIGTERM, signal.SIGINT])
    async def test_a_polite_signal_exits_cleanly_and_the_run_resumes(
        self, signum: signal.Signals, cli: _Cli, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        first = await cli.start()
        await _until(lambda: _seeded_by_process(conn))
        first.send_signal(signum)
        assert await cli.exit_code(first) == 0, cli.log()
        assert await _run_status(conn) == "running"
        assert await _run_finished_count(conn) == 0

        second = await cli.resume()
        async with _serving(queue):
            assert await cli.exit_code(second) == 0, cli.log()
        assert await _run_status(conn) == "completed", cli.log()

    async def test_two_real_processes_produce_one_run_finished(
        self, cli: _Cli, queue: PostgresTaskQueue, conn: asyncpg.Connection
    ) -> None:
        first = await cli.start()
        await _until(lambda: _seeded_by_process(conn))
        second = await cli.resume()
        async with _serving(queue):
            codes = [await cli.exit_code(first), await cli.exit_code(second)]
        assert codes == [0, 0], cli.log()
        assert await _run_finished_count(conn) == 1

    async def test_resuming_an_unknown_run_exits_with_an_error(self, cli: _Cli) -> None:
        process = await cli.resume()
        assert await cli.exit_code(process) == 1, cli.log()
        assert "does not exist" in cli.log()
