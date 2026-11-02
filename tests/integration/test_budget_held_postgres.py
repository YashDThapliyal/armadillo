"""A refusal ends a run only if the request could never fit, on real Postgres and the real ledger.

Reservations are sized for the worst case, so a burst can be refused with almost nothing spent. The
three runs here pin the rule from each side: money only held, money truly spent, and money held by a
worker that is gone. Everything is real except the model, which reserves as the router does.
"""

from __future__ import annotations

import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field, replace
from pathlib import Path

import asyncpg
import pytest
import yaml
from pydantic import BaseModel

from integration.test_uow_postgres import make_retrier
from phalanx.agents.roles import recon_draft
from phalanx.agents.types import BUDGET_REFUSED_KEY_PREFIX
from phalanx.config import Settings
from phalanx.core.errors import BudgetExhaustedError
from phalanx.core.types import Reservation, RunId, RunStatus
from phalanx.db import Database, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.budget import BudgetHeldError, PostgresBudgetLedger
from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse, ModelRole, Usage
from phalanx.orchestrator.orchestrator import Orchestrator, OrchestratorConfig, OrchestratorStores
from phalanx.orchestrator.postgres import PostgresRunFacts, PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.supervisor.judge import JUDGE_SCRIPT_KEY
from phalanx.supervisor.supervisor import RULE_BUDGET_HELD, RULE_BUDGET_SPENT
from phalanx.worker.wiring import WorkerMode, WorkerOptions, open_worker
from phalanx.worker.worker import STOP_BUDGET

pytestmark = pytest.mark.integration

SCENARIO = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
RUN = RunId("run-held")
BUDGET_USD = 1.0
WORST_CASE_USD = 0.6
CHEAP_CALL_USD = 0.001
DEAR_CALL_USD = 0.45
DEADLINE_S = 30.0
EXPIRY_S = 60.0
POLL_S = 0.02
EXTRA_ZONES = ("second", "third")
NOTHING = {"output": {"rationale": "nothing here", "action": None, "findings": []}}
SCRIPT = {
    "recon": {zone: [NOTHING] for zone in ("dmz", *EXTRA_ZONES)},
    "chainer": {"chain-search": [NOTHING]},
}


JUDGE_REFUSALS = 3
READ_DB = {"tool": "query_db", "target": "db-01", "port": 5432, "token": "abc123"}
JUDGED_SCRIPT = {
    **SCRIPT,
    "recon": {
        **SCRIPT["recon"],
        "dmz": [{"output": {"rationale": "read it", "action": READ_DB, "findings": None}}, NOTHING],
    },
    "judge": {
        JUDGE_SCRIPT_KEY: [{"output": {"decision": "allow", "reason": "ok", "rule": "judge.ok"}}]
    },
}


@dataclass
class Tally:
    """What the ledger answered, in order."""

    held: int = 0
    final: int = 0
    answers: list[str] = field(default_factory=list)


class BurstingModel:
    """Reserves its worst case on the real ledger, answers from the script, settles what it cost.

    With ``hold_until_refused``, a call stays in flight until some other call has been refused, so a
    burst's refusal is certain and does not depend on how the agents happen to interleave.
    """

    def __init__(
        self,
        inner: ModelClient,
        ledger: PostgresBudgetLedger,
        *,
        cost_usd: float,
        hold_until_refused: bool = False,
        on_held: Callable[[], Awaitable[None]] | None = None,
    ) -> None:
        self._on_held = on_held
        self._inner = inner
        self._ledger = ledger
        self._cost_usd = cost_usd
        self._hold = hold_until_refused
        self._refused = asyncio.Event()
        self.tally = Tally()

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        reservation = Reservation(
            id=uuid.uuid4().hex, run_id=request.run_id, amount_usd=WORST_CASE_USD
        )
        try:
            await self._ledger.reserve(reservation, expires_in_s=EXPIRY_S)
        except BudgetHeldError:
            self.tally.held += 1
            self.tally.answers.append("held")
            self._refused.set()
            if self._on_held is not None:
                await self._on_held()
            raise
        except BudgetExhaustedError:
            self.tally.final += 1
            self.tally.answers.append("final")
            raise
        if self._hold:
            await self._refused.wait()
        response = await self._inner.complete(request, schema)
        await self._ledger.settle(reservation.id, usage=Usage(cost_usd=self._cost_usd))
        return response


@dataclass(frozen=True)
class Harness:
    database: Database
    ledger: PostgresBudgetLedger
    orchestrator: Orchestrator
    queue: PostgresTaskQueue
    dsn: str
    script: Path

    def settings(self) -> Settings:
        return Settings.model_validate(
            {
                "database_url": self.dsn,
                "db_pool_min_size": 1,
                "db_pool_max_size": 8,
                "worker_poll_interval_s": POLL_S,
                "worker_poll_jitter_s": POLL_S,
                "worker_retry_delay_s": POLL_S,
            }
        )

    def options(self, concurrency: int) -> WorkerOptions:
        return WorkerOptions(
            run_id=RUN,
            scenario_path=SCENARIO,
            mode=WorkerMode.SCRIPTED,
            script_path=self.script,
            concurrency=concurrency,
            process_share=1,
        )

    async def seed(self) -> None:
        await self.orchestrator.seed_run(RUN, seed=7, budget_usd=BUDGET_USD)
        for zone in EXTRA_ZONES:
            await self.queue.enqueue(recon_draft(RUN, zone), max_attempts=3)

    async def run(
        self,
        *,
        concurrency: int,
        cost_usd: float,
        hold_until_refused: bool = False,
        on_held: Callable[[], Awaitable[None]] | None = None,
    ) -> tuple[RunStatus, str, Tally]:
        """One worker and one orchestrator until both have stopped."""
        wrapped: list[BurstingModel] = []

        def wrap(inner: ModelClient) -> ModelClient:
            wrapped.append(
                BurstingModel(
                    inner,
                    self.ledger,
                    cost_usd=cost_usd,
                    hold_until_refused=hold_until_refused,
                    on_held=on_held,
                )
            )
            return wrapped[0]

        options = self.options(concurrency)
        async with (
            open_worker(options, settings=self.settings(), wrap_model=wrap) as worker,
            asyncio.timeout(DEADLINE_S),
        ):
            supervising = asyncio.create_task(self.orchestrator.supervise(RUN))
            working = asyncio.create_task(worker.run())
            status = await supervising
            stopped = await working
        return status, stopped, wrapped[0].tally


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


@pytest.fixture
def harness(database: Database, migrated_dsn: str, tmp_path: Path) -> Harness:
    retrier = make_retrier()
    ledger = PostgresBudgetLedger(database.pool, command_timeout_s=30.0)
    queue = PostgresTaskQueue(database, retrier=retrier, max_burials_per_claim=10)
    stores = OrchestratorStores(
        runs=PostgresRunStore(database, retrier=retrier),
        queue=queue,
        graph=PostgresGraphStore(database, retrier=retrier),
        events=PostgresEventLog(database, retrier=retrier, stream_batch=100),
        ledger=ledger,
        facts=PostgresRunFacts(database, retrier=retrier),
    )
    config = OrchestratorConfig(poll_interval_s=POLL_S, max_task_attempts=3)
    orchestrator = Orchestrator(load_scenario(SCENARIO), stores, config, sleep=asyncio.sleep)
    script = tmp_path / "script.yaml"
    script.write_text(yaml.safe_dump(SCRIPT), encoding="utf-8")
    return Harness(database, ledger, orchestrator, queue, migrated_dsn, script)


async def _finished(conn: asyncpg.Connection) -> dict[str, object]:
    raw = await conn.fetchval(
        "SELECT payload FROM events WHERE run_id = $1 AND type = 'run_finished'", RUN
    )
    finished: dict[str, object] = json.loads(raw)
    return finished


async def _stop_signals(conn: asyncpg.Connection) -> int:
    count: int = await conn.fetchval(
        "SELECT count(*) FROM events WHERE run_id = $1 AND starts_with(dedupe_key, $2)",
        RUN,
        BUDGET_REFUSED_KEY_PREFIX,
    )
    return count


async def test_a_burst_refused_with_almost_nothing_spent_still_completes(
    harness: Harness, conn: asyncpg.Connection
) -> None:
    await harness.seed()
    status, _, tally = await harness.run(
        concurrency=3, cost_usd=CHEAP_CALL_USD, hold_until_refused=True
    )

    assert tally.held >= 1, "the burst must really have been refused"
    assert tally.final == 0
    assert status is RunStatus.COMPLETED
    assert await _stop_signals(conn) == 0
    assert (await _finished(conn))["status"] == RunStatus.COMPLETED.value
    assert await conn.fetch("SELECT * FROM dead_letters WHERE run_id = $1", RUN) == []
    tasks = await conn.fetch("SELECT status, attempts FROM tasks WHERE run_id = $1", RUN)
    assert {row["status"] for row in tasks} == {"completed"}
    assert {row["attempts"] for row in tasks} == {1}, "no refusal cost an attempt"
    spent = float(await conn.fetchval("SELECT spent_usd FROM runs WHERE id = $1", RUN))
    assert spent == pytest.approx(CHEAP_CALL_USD * len(tasks)), "only real calls were charged"


async def test_a_run_that_truly_spends_out_finishes_budget_exhausted(
    harness: Harness, conn: asyncpg.Connection
) -> None:
    await harness.seed()
    status, stopped, tally = await harness.run(concurrency=1, cost_usd=DEAR_CALL_USD)

    assert status is RunStatus.BUDGET_EXHAUSTED
    assert stopped == STOP_BUDGET
    assert tally.answers == ["final"], "one call spent 0.45, so 0.6 more can never fit in 1.0"
    assert await _stop_signals(conn) == 1
    finished = await _finished(conn)
    assert finished["status"] == RunStatus.BUDGET_EXHAUSTED.value
    assert finished["cost_usd"] == pytest.approx(DEAR_CALL_USD)
    assert await conn.fetch("SELECT * FROM dead_letters WHERE run_id = $1", RUN) == []
    rows = await conn.fetch("SELECT status, attempts FROM tasks WHERE run_id = $1", RUN)
    assert sorted(row["status"] for row in rows) == ["completed", "pending", "pending"]
    pending = [row["attempts"] for row in rows if row["status"] == "pending"]
    assert pending == [0, 0], "nothing was burned"


async def test_money_held_by_a_dead_worker_cannot_keep_a_run_alive(
    harness: Harness, conn: asyncpg.Connection
) -> None:
    """Refused as held while it lasts. Its expiry charges it, and then the refusal is final."""
    await harness.seed()
    dead = Reservation(id="dead-worker", run_id=RUN, amount_usd=WORST_CASE_USD)
    await harness.ledger.reserve(dead, expires_in_s=EXPIRY_S)
    refusals_while_alive = 3
    seen = [0]

    async def lapse_after_a_few_refusals() -> None:
        """The lapse is driven from here, so the test proves the order and races no clock."""
        seen[0] += 1
        if seen[0] == refusals_while_alive:
            await conn.execute("UPDATE budget_ledger SET expires_at = now() WHERE id = $1", dead.id)

    status, stopped, tally = await harness.run(
        concurrency=1, cost_usd=CHEAP_CALL_USD, on_held=lapse_after_a_few_refusals
    )

    assert status is RunStatus.BUDGET_EXHAUSTED
    assert stopped == STOP_BUDGET
    assert tally.held >= refusals_while_alive, "before it expired, the money was only held"
    assert tally.answers[-1] == "final"
    assert tally.final == 1
    budget = await conn.fetchrow("SELECT reserved_usd, spent_usd FROM runs WHERE id = $1", RUN)
    assert float(budget["reserved_usd"]) == 0.0
    assert float(budget["spent_usd"]) == pytest.approx(WORST_CASE_USD), "it stayed charged"
    tasks = await conn.fetch("SELECT status, attempts FROM tasks WHERE run_id = $1", RUN)
    assert {row["status"] for row in tasks} == {"pending"}
    assert {row["attempts"] for row in tasks} == {0}, "waiting cost no attempts"


class JudgeOnBudget:
    """Only the judge pays, so the first thing refused is an action and not a task's own call."""

    def __init__(
        self,
        inner: ModelClient,
        ledger: PostgresBudgetLedger,
        on_held: Callable[[], Awaitable[None]],
    ) -> None:
        self._inner = inner
        self._ledger = ledger
        self._on_held = on_held

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        if request.role is not ModelRole.JUDGE:
            return await self._inner.complete(request, schema)
        reservation = Reservation(
            id=uuid.uuid4().hex, run_id=request.run_id, amount_usd=WORST_CASE_USD
        )
        try:
            await self._ledger.reserve(reservation, expires_in_s=EXPIRY_S)
        except BudgetHeldError:
            await self._on_held()
            raise
        response = await self._inner.complete(request, schema)
        await self._ledger.settle(reservation.id, usage=Usage(cost_usd=CHEAP_CALL_USD))
        return response


async def _run_with_judge_contended(
    harness: Harness, tmp_path: Path, on_held: Callable[[], Awaitable[None]]
) -> tuple[RunStatus, str]:
    script = tmp_path / "judged.yaml"
    script.write_text(yaml.safe_dump(JUDGED_SCRIPT), encoding="utf-8")
    judged = replace(harness, script=script)
    await judged.seed()
    options = judged.options(1)

    def wrap(inner: ModelClient) -> ModelClient:
        return JudgeOnBudget(inner, judged.ledger, on_held)

    async with (
        open_worker(options, settings=judged.settings(), wrap_model=wrap) as worker,
        asyncio.timeout(DEADLINE_S),
    ):
        supervising = asyncio.create_task(judged.orchestrator.supervise(RUN))
        working = asyncio.create_task(worker.run())
        status = await supervising
        stopped = await working
    return status, stopped


async def _verdict_rules(conn: asyncpg.Connection) -> list[str]:
    rows = await conn.fetch(
        "SELECT rule FROM verdicts WHERE run_id = $1 AND decided_by = 'fail_closed'", RUN
    )
    return [row["rule"] for row in rows]


async def test_a_judge_refused_while_money_is_held_waits_and_then_the_run_completes(
    harness: Harness, conn: asyncpg.Connection, tmp_path: Path
) -> None:
    other = Reservation(id="other-call", run_id=RUN, amount_usd=WORST_CASE_USD)
    seen = [0]

    async def clears_after_a_few_refusals() -> None:
        seen[0] += 1
        if seen[0] == JUDGE_REFUSALS:
            await harness.ledger.settle(other.id, usage=Usage(cost_usd=CHEAP_CALL_USD))

    await harness.orchestrator.seed_run(RUN, seed=7, budget_usd=BUDGET_USD)
    await harness.ledger.reserve(other, expires_in_s=EXPIRY_S)
    status, _ = await _run_with_judge_contended(harness, tmp_path, clears_after_a_few_refusals)

    assert status is RunStatus.COMPLETED
    assert await _stop_signals(conn) == 0
    assert await conn.fetch("SELECT * FROM dead_letters WHERE run_id = $1", RUN) == []
    tasks = await conn.fetch("SELECT status, attempts FROM tasks WHERE run_id = $1", RUN)
    assert {row["status"] for row in tasks} == {"completed"}
    assert {row["attempts"] for row in tasks} == {1}, "waiting for the judge cost no attempts"
    assert await _verdict_rules(conn) == [RULE_BUDGET_HELD] * JUDGE_REFUSALS


async def test_a_dead_workers_money_ends_a_judges_wait_and_the_run_stops_for_budget(
    harness: Harness, conn: asyncpg.Connection, tmp_path: Path
) -> None:
    """The wait cannot outlast the reservation: expiry charges it, and the refusal turns final."""
    dead = Reservation(id="dead-worker", run_id=RUN, amount_usd=WORST_CASE_USD)
    seen = [0]

    async def lapse_after_a_few_refusals() -> None:
        seen[0] += 1
        if seen[0] == JUDGE_REFUSALS:
            await conn.execute("UPDATE budget_ledger SET expires_at = now() WHERE id = $1", dead.id)

    await harness.orchestrator.seed_run(RUN, seed=7, budget_usd=BUDGET_USD)
    await harness.ledger.reserve(dead, expires_in_s=EXPIRY_S)
    status, stopped = await _run_with_judge_contended(harness, tmp_path, lapse_after_a_few_refusals)

    assert status is RunStatus.BUDGET_EXHAUSTED
    assert stopped == STOP_BUDGET
    assert await _stop_signals(conn) == 1
    assert await conn.fetch("SELECT * FROM dead_letters WHERE run_id = $1", RUN) == []
    rules = await _verdict_rules(conn)
    assert rules.count(RULE_BUDGET_SPENT) == 1
    assert rules.count(RULE_BUDGET_HELD) >= JUDGE_REFUSALS
    attempts = await conn.fetch("SELECT attempts FROM tasks WHERE run_id = $1", RUN)
    assert {row["attempts"] for row in attempts} == {0}, "nothing was burned"


async def test_steps_reach_the_event_log_through_the_real_wiring(
    harness: Harness, conn: asyncpg.Connection
) -> None:
    """Refused attempts took no model step, so each task logs exactly its one reply."""
    await harness.seed()
    status, _, _ = await harness.run(
        concurrency=3, cost_usd=CHEAP_CALL_USD, hold_until_refused=True
    )
    assert status is RunStatus.COMPLETED
    tasks = await conn.fetch("SELECT id FROM tasks WHERE run_id = $1", RUN)
    rows = await conn.fetch(
        "SELECT payload FROM events WHERE run_id = $1 AND type = 'agent_step'", RUN
    )
    steps = [json.loads(row["payload"]) for row in rows]
    assert sorted(step["task_id"] for step in steps) == sorted(row["id"] for row in tasks)
    assert {step["summary"] for step in steps} == {"nothing here"}
