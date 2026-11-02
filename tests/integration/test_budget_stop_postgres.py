"""A nearly spent run stops as BUDGET_EXHAUSTED, on real Postgres and the real ledger.

Before this, a refused reservation dead-lettered its task as permanent. The worker went on to the
next task, so the whole queue was buried, the queue read as drained, and the run ended COMPLETED.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import asyncpg
import pytest
import yaml
from pydantic import BaseModel

from integration.test_uow_postgres import make_retrier
from phalanx.agents.roles import recon_draft
from phalanx.config import Settings
from phalanx.core.errors import BudgetExhaustedError
from phalanx.core.invariants import check_invariants
from phalanx.core.types import Reservation, RunId, RunStatus
from phalanx.db import Database, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader
from phalanx.orchestrator.orchestrator import Orchestrator, OrchestratorConfig, OrchestratorStores
from phalanx.orchestrator.postgres import PostgresRunFacts, PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.worker.wiring import WorkerMode, WorkerOptions, open_worker
from phalanx.worker.worker import STOP_BUDGET

pytestmark = pytest.mark.integration

SCENARIO = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
RUN = RunId("run-budget")
BUDGET_USD = 0.5
WORST_CASE_USD = 1.0
DEADLINE_S = 30.0
EXPIRY_S = 60.0
POLL_S = 0.02
NOTHING = {"output": {"rationale": "done", "action": None, "findings": []}}
SNAPSHOT_TIMEOUT_MS = 5_000


class ReservingModel:
    """Asks the real ledger first, as the router does, and counts what the ledger refuses."""

    def __init__(self, inner: ModelClient, ledger: PostgresBudgetLedger) -> None:
        self._inner = inner
        self._ledger = ledger
        self.refusals = 0

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        reservation = Reservation(
            id=uuid.uuid4().hex, run_id=request.run_id, amount_usd=WORST_CASE_USD
        )
        try:
            await self._ledger.reserve(reservation, expires_in_s=EXPIRY_S)
        except BudgetExhaustedError:
            self.refusals += 1
            raise
        return await self._inner.complete(request, schema)


@pytest.fixture
async def database(migrated_dsn: str) -> AsyncIterator[Database]:
    opened = await open_database(
        migrated_dsn,
        min_size=1,
        max_size=4,
        connect_timeout_s=5.0,
        command_timeout_s=30.0,
        acquire_timeout_s=30.0,
        close_timeout_s=5.0,
    )
    try:
        yield opened
    finally:
        await opened.close()


def _orchestrator(database: Database, ledger: PostgresBudgetLedger) -> Orchestrator:
    retrier = make_retrier()
    stores = OrchestratorStores(
        runs=PostgresRunStore(database, retrier=retrier),
        queue=PostgresTaskQueue(database, retrier=retrier, max_burials_per_claim=10),
        graph=PostgresGraphStore(database, retrier=retrier),
        events=PostgresEventLog(database, retrier=retrier, stream_batch=100),
        ledger=ledger,
        facts=PostgresRunFacts(database, retrier=retrier),
    )
    config = OrchestratorConfig(poll_interval_s=POLL_S, max_task_attempts=3)
    return Orchestrator(load_scenario(SCENARIO), stores, config, sleep=asyncio.sleep)


def _worker_options(script: Path) -> WorkerOptions:
    return WorkerOptions(
        run_id=RUN,
        scenario_path=SCENARIO,
        mode=WorkerMode.SCRIPTED,
        script_path=script,
        concurrency=1,
        process_share=1,
    )


async def test_a_refused_reservation_ends_the_run_as_budget_exhausted(
    database: Database, migrated_dsn: str, conn: asyncpg.Connection, tmp_path: Path
) -> None:
    ledger = PostgresBudgetLedger(database.pool, command_timeout_s=30.0)
    orchestrator = _orchestrator(database, ledger)
    await orchestrator.seed_run(RUN, seed=7, budget_usd=BUDGET_USD)
    queue = PostgresTaskQueue(database, retrier=make_retrier(), max_burials_per_claim=10)
    for zone in ("second", "third"):
        await queue.enqueue(recon_draft(RUN, zone), max_attempts=3)

    script = tmp_path / "script.yaml"
    script.write_text(yaml.safe_dump({"recon": {"dmz": [NOTHING]}}), encoding="utf-8")
    settings = Settings.model_validate(
        {
            "database_url": migrated_dsn,
            "db_pool_min_size": 1,
            "db_pool_max_size": 4,
            "worker_poll_interval_s": POLL_S,
            "worker_poll_jitter_s": POLL_S,
        }
    )
    wrapped: list[ReservingModel] = []

    def wrap(inner: ModelClient) -> ModelClient:
        wrapped.append(ReservingModel(inner, ledger))
        return wrapped[0]

    async with (
        open_worker(_worker_options(script), settings=settings, wrap_model=wrap) as worker,
        asyncio.timeout(DEADLINE_S),
    ):
        supervising = asyncio.create_task(orchestrator.supervise(RUN))
        assert await worker.run() == STOP_BUDGET
        assert await supervising is RunStatus.BUDGET_EXHAUSTED

    assert wrapped[0].refusals == 1, "one refusal stops this worker"
    tasks = await conn.fetch("SELECT status, attempts FROM tasks WHERE run_id = $1", RUN)
    assert len(tasks) == 3
    assert {row["status"] for row in tasks} == {"pending"}, "nothing was burned"
    assert {row["attempts"] for row in tasks} == {0}, "the refused attempt was refunded"
    assert await conn.fetch("SELECT * FROM dead_letters WHERE run_id = $1", RUN) == []

    finished = await conn.fetchval(
        "SELECT payload FROM events WHERE run_id = $1 AND type = 'run_finished'", RUN
    )
    assert json.loads(finished)["status"] == RunStatus.BUDGET_EXHAUSTED.value
    status = await conn.fetchval("SELECT status FROM runs WHERE id = $1", RUN)
    assert status == RunStatus.BUDGET_EXHAUSTED.value

    loader = PostgresSnapshotLoader(
        database, retrier=make_retrier(), timeout_ms=SNAPSHOT_TIMEOUT_MS
    )
    entry = {c.root for c in load_scenario(SCENARIO).entry_capabilities}
    assert check_invariants(await loader.load(RUN), entry) == ()
