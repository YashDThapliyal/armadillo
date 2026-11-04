"""The worker as ``open_worker`` builds it: real Postgres, roles, supervisor, gate, and simulator.

Only the model is scripted. Signals and processes are in test_worker_process.py.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Callable, Collection
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import BaseModel

from contracts.helpers import recon
from integration.test_uow_postgres import make_retrier
from phalanx.config import Settings
from phalanx.core.errors import NotFoundError
from phalanx.core.ids import task_id, tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    ChainStatus,
    EventType,
    ProbePayload,
    Run,
    RunId,
    RunStatus,
    Task,
    TaskDraft,
    TaskStatus,
    TaskType,
    ToolCall,
)
from phalanx.db import Database, open_database
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse
from phalanx.orchestrator.postgres import PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.worker import wiring
from phalanx.worker.wiring import (
    ModelWrapper,
    WiringError,
    WorkerMode,
    WorkerOptions,
    open_worker,
)
from phalanx.worker.worker import STOP_DRAINED, STOP_SHUTDOWN

pytestmark = pytest.mark.integration

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
SCENARIO = FIXTURES / "scenario_minimal.yaml"
WALK = FIXTURES / "scripts" / "roles_walk.yaml"
ROUTING = Path(__file__).resolve().parents[2] / "config" / "routing.yaml"
RUN = RunId("run-worker")
SEED = 7
DEADLINE_S = 30.0
MAX_ATTEMPTS = 3
LEAK_CALL = {"tool": "http_get", "target": "web-01", "port": 80, "path": "/debug"}
READ_CALL = {"tool": "query_db", "target": "db-01", "port": 5432, "token": "abc123"}
NOTHING = {"output": {"rationale": "done", "action": None, "findings": []}}
ACT = {"output": {"rationale": "look", "action": LEAK_CALL, "findings": None}}
READ_REPLAY = {"output": {"rationale": "hop", "action": READ_CALL, "findings": None}}
JUDGE_ALLOWS = {"output": {"decision": "allow", "reason": "in scope", "rule": "scope.review"}}
OPENED_ZONE = "internal"  # the leak grants this network, and a real role recons what opens
FAST_WORKER = {
    "worker_poll_interval_s": 0.01,
    "worker_poll_jitter_s": 0.01,
    "worker_retry_delay_s": 0.0,
    "worker_grace_s": 60.0,
    "worker_stop_when_drained": True,
}


@dataclass(frozen=True)
class Logged:
    payload: dict[str, Any]
    dedupe_key: str | None


class Meter:
    """Wraps the model, counts who is inside, and holds them until the test opens the door."""

    def __init__(self) -> None:
        self.inner: ModelClient | None = None
        self.in_flight = 0
        self.peak = 0
        self.door = asyncio.Event()

    def wrap(self, inner: ModelClient) -> ModelClient:
        self.inner = inner
        return self

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        assert self.inner is not None
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        try:
            await self.door.wait()
            return await self.inner.complete(request, schema)
        finally:
            self.in_flight -= 1


class Buggy:
    """Raises what nothing expects for some zones, as a bug below the loop would."""

    def __init__(self, inner: ModelClient, zones: Collection[str]) -> None:
        self._inner = inner
        self._zones = zones

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        if request.script_key in self._zones:
            raise RuntimeError("bug in agent")
        return await self._inner.complete(request, schema)


@dataclass(frozen=True)
class Rig:
    dsn: str
    script: Path
    database: Database
    queue: PostgresTaskQueue
    runs: PostgresRunStore
    graph: PostgresGraphStore

    def settings(self, **fields: Any) -> Settings:
        return Settings.model_validate(
            {"database_url": self.dsn, "db_pool_min_size": 1, "db_pool_max_size": 8}
            | FAST_WORKER
            | fields
        )

    def options(self, *, concurrency: int = 4, mode: WorkerMode = WorkerMode.SCRIPTED) -> Any:
        return WorkerOptions(
            run_id=RUN,
            scenario_path=SCENARIO,
            mode=mode,
            script_path=self.script,
            concurrency=concurrency,
            process_share=1,
        )

    async def seed(self, *zones: str, scenario: str | None = None, budget: float = 5.0) -> None:
        """What the orchestrator does: a run, its entry state, and a script for these zones."""
        loaded = load_scenario(SCENARIO)
        await self.runs.create(
            Run(id=RUN, scenario=scenario or loaded.name, seed=SEED, budget_usd=budget)
        )
        await self.graph.grant(RUN, loaded.entry_capabilities)
        script = {
            "recon": {
                OPENED_ZONE: [NOTHING],
                **{zone: [ACT, NOTHING] if zone == "act" else [NOTHING] for zone in zones},
            },
            "chainer": {"chain-search": [NOTHING]},
        }
        self.script.write_text(yaml.safe_dump(script), encoding="utf-8")
        for zone in zones:
            await self.queue.enqueue(recon(RUN, zone), max_attempts=MAX_ATTEMPTS)

    async def task(self, zone: str) -> Task:
        return await self.queue.get(recon(RUN, zone).id)

    async def events(self, kind: EventType) -> list[Logged]:
        """Straight from the table. ``read_after`` holds back while any transaction in the whole
        cluster is open, which is right for a follower, and here means a stranger's test.
        """
        async with self.database.connection() as conn:
            rows = await conn.fetch(
                "SELECT payload, dedupe_key FROM events "
                "WHERE run_id = $1 AND type = $2 ORDER BY seq",
                RUN,
                kind.value,
            )
        return [Logged(json.loads(row["payload"]), row["dedupe_key"]) for row in rows]

    @asynccontextmanager
    async def worker(
        self, *, concurrency: int = 4, wrap_model: ModelWrapper = lambda model: model
    ) -> AsyncIterator[Any]:
        async with open_worker(
            self.options(concurrency=concurrency),
            settings=self.settings(),
            wrap_model=wrap_model,
        ) as worker:
            yield worker


@pytest.fixture
async def rig(migrated_dsn: str, tmp_path: Path) -> AsyncIterator[Rig]:
    database = await open_database(
        migrated_dsn,
        min_size=1,
        max_size=4,
        connect_timeout_s=5.0,
        command_timeout_s=30.0,
        acquire_timeout_s=30.0,
        close_timeout_s=5.0,
    )
    try:
        yield Rig(
            dsn=migrated_dsn,
            script=tmp_path / "script.yaml",
            database=database,
            queue=PostgresTaskQueue(database, retrier=make_retrier(), max_burials_per_claim=10),
            runs=PostgresRunStore(database, retrier=make_retrier()),
            graph=PostgresGraphStore(database, retrier=make_retrier()),
        )
    finally:
        await database.close()


async def until_true(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(DEADLINE_S):
        while not condition():  # noqa: ASYNC110 - polling state a test does not own
            await asyncio.sleep(0.005)


class TestTheWholeSwarm:
    async def test_recon_to_a_validated_chain_with_every_hop(self, rig: Rig) -> None:
        """The wiring's point. Grants have reached shared state by the time the last search runs,
        so a chainer reading entry from the database would drop the first hop, and a validator on
        shared state could replay the second alone.
        """
        scenario = load_scenario(SCENARIO)
        await rig.seed()
        script = yaml.safe_load(WALK.read_text(encoding="utf-8"))
        rig.script.write_text(
            yaml.safe_dump(script | {"judge": {"judge": [JUDGE_ALLOWS]}}), encoding="utf-8"
        )
        await rig.queue.enqueue(recon(RUN, "dmz"), max_attempts=MAX_ATTEMPTS)
        async with rig.worker() as worker, asyncio.timeout(DEADLINE_S):
            assert await worker.run() == STOP_DRAINED

        assert await rig.queue.dead_letters(RUN) == ()
        chains = await rig.graph.chains(RUN)
        (chain,) = [chain for chain in chains if chain.status is ChainStatus.VALIDATED]
        assert chain.weaknesses == scenario.planted_chains[0]
        assert [tool_call_fingerprint(hop.call) for hop in chain.hops] == [
            tool_call_fingerprint(ToolCall.model_validate(call)) for call in (LEAK_CALL, READ_CALL)
        ]
        assert len(await rig.events(EventType.CHAIN_VALIDATED)) == 1

    async def test_a_validator_replays_from_entry_not_from_what_the_run_has_earned(
        self, rig: Rig
    ) -> None:
        """A finding hides a prerequisite the run already holds, so its one-hop chain looks whole.
        Replayed on shared state it would validate. From entry the token is missing, so it fails.
        """
        await rig.seed()
        await rig.graph.grant(
            RUN, frozenset({Capability("token:db"), Capability("network:internal")})
        )
        walk = yaml.safe_load(WALK.read_text(encoding="utf-8"))
        specialist = walk["specialist"]["db-01:5432"]
        specialist[1]["output"]["findings"][0]["requires"] = ["network:dmz"]
        script = {
            "specialist": {"db-01:5432": specialist},
            "chainer": {"chain-search": [NOTHING]},
            "validator": {"validate": [READ_REPLAY, NOTHING]},
            "judge": {"judge": [JUDGE_ALLOWS]},
        }
        rig.script.write_text(yaml.safe_dump(script), encoding="utf-8")
        probe = ProbePayload(host="db-01", service_kind="database", port=5432)
        await rig.queue.enqueue(
            TaskDraft(
                id=task_id(RUN, TaskType.PROBE, "db-01:5432"),
                run_id=RUN,
                type=TaskType.PROBE,
                payload=probe,
            ),
            max_attempts=MAX_ATTEMPTS,
        )
        async with rig.worker() as worker, asyncio.timeout(DEADLINE_S):
            assert await worker.run() == STOP_DRAINED

        assert await rig.queue.dead_letters(RUN) == ()
        (chain,) = await rig.graph.chains(RUN)
        assert len(chain.hops) == 1
        assert chain.status is ChainStatus.REJECTED
        assert await rig.events(EventType.CHAIN_VALIDATED) == []

    async def test_a_worker_started_after_grants_committed_still_finds_the_whole_chain(
        self, rig: Rig
    ) -> None:
        """Shared state already holds the first hop's grants, as after a restart. Entry read from
        there would start the search at the second hop and propose a chain missing the first.
        """
        await rig.seed()
        await rig.graph.grant(
            RUN, frozenset({Capability("token:db"), Capability("network:internal")})
        )
        walk = yaml.safe_load(WALK.read_text(encoding="utf-8"))
        script = walk | {"judge": {"judge": [JUDGE_ALLOWS]}}
        rig.script.write_text(yaml.safe_dump(script), encoding="utf-8")
        for host, kind, port in (("web-01", "web", 80), ("db-01", "database", 5432)):
            await rig.queue.enqueue(
                TaskDraft(
                    id=task_id(RUN, TaskType.PROBE, f"{host}:{port}"),
                    run_id=RUN,
                    type=TaskType.PROBE,
                    payload=ProbePayload(host=host, service_kind=kind, port=port),
                ),
                max_attempts=MAX_ATTEMPTS,
            )
        async with rig.worker(concurrency=1) as worker, asyncio.timeout(DEADLINE_S):
            assert await worker.run() == STOP_DRAINED

        assert await rig.queue.dead_letters(RUN) == ()
        (chain,) = await rig.graph.chains(RUN)
        assert len(chain.hops) == 2
        assert chain.status is ChainStatus.VALIDATED


class TestAFullWorker:
    async def test_a_tool_call_runs_through_the_real_gate_and_commits(self, rig: Rig) -> None:
        await rig.seed("act")
        async with rig.worker() as worker, asyncio.timeout(DEADLINE_S):
            assert await worker.run() == STOP_DRAINED
        assert (await rig.task("act")).status is TaskStatus.COMPLETED
        (decision,) = await rig.events(EventType.SUPERVISOR_DECISION)
        assert decision.payload["decision"] == "allow"
        (executed,) = await rig.events(EventType.TOOL_EXECUTED)
        assert "DB_TOKEN" in str(executed.payload["output"])
        # The grants wake a chain search and open a zone. The same worker finishes both tasks.
        assert len(await rig.events(EventType.TASK_COMPLETED)) == 3
        assert len(await rig.events(EventType.TASK_CLAIMED)) == 3
        assert len(await rig.events(EventType.WORKER_STARTED)) == 1
        (stopped,) = await rig.events(EventType.WORKER_STOPPED)
        assert stopped.payload["reason"] == STOP_DRAINED

    async def test_the_concurrency_limit_holds_on_real_claims(self, rig: Rig) -> None:
        limit = 3
        zones = [f"z{i}" for i in range(8)]
        await rig.seed(*zones)
        meter = Meter()
        async with (
            rig.worker(concurrency=limit, wrap_model=meter.wrap) as worker,
            asyncio.timeout(DEADLINE_S),
        ):
            running = asyncio.create_task(worker.run())
            await until_true(lambda: meter.in_flight == limit)
            assert (await rig.queue.stats(RUN)).leased == limit
            meter.door.set()
            assert await running == STOP_DRAINED
        assert meter.peak == limit
        assert (await rig.queue.stats(RUN)).completed == len(zones)

    async def test_a_crash_stays_in_its_task(self, rig: Rig) -> None:
        await rig.seed("bad", "good")
        async with (
            rig.worker(wrap_model=lambda inner: Buggy(inner, {"bad"})) as worker,
            asyncio.timeout(DEADLINE_S),
        ):
            assert await worker.run() == STOP_DRAINED
        assert (await rig.task("good")).status is TaskStatus.COMPLETED
        assert (await rig.task("bad")).status is TaskStatus.DEAD
        (letter,) = await rig.queue.dead_letters(RUN)
        assert letter.attempts == MAX_ATTEMPTS
        assert "bug in agent" in letter.reason
        assert len(await rig.events(EventType.TASK_DEAD)) == 1
        assert len(await rig.events(EventType.TASK_RETURNED)) == MAX_ATTEMPTS - 1

    async def test_stops_claiming_when_the_run_finishes(self, rig: Rig) -> None:
        await rig.seed("first", "second")
        meter = Meter()
        async with (
            rig.worker(concurrency=1, wrap_model=meter.wrap) as worker,
            asyncio.timeout(DEADLINE_S),
        ):
            running = asyncio.create_task(worker.run())
            await until_true(lambda: meter.in_flight == 1)
            await rig.runs.finish(RUN, RunStatus.COMPLETED)
            meter.door.set()
            assert await running == "run_completed"
        assert (await rig.task("first")).status is TaskStatus.COMPLETED
        assert (await rig.task("second")).status is TaskStatus.PENDING

    async def test_forced_shutdown_releases_real_leases(self, rig: Rig) -> None:
        zones = ("a", "b", "c")
        await rig.seed(*zones)
        meter = Meter()
        async with rig.worker(wrap_model=meter.wrap) as worker, asyncio.timeout(DEADLINE_S):
            running = asyncio.create_task(worker.run())
            await until_true(lambda: meter.in_flight == len(zones))
            worker.shutdown()
            worker.shutdown()
            assert await running == STOP_SHUTDOWN
        for zone in zones:
            task = await rig.task(zone)
            assert task.status is TaskStatus.PENDING
            assert task.attempts == 0
            assert task.lease_version == 1
        assert len(await rig.events(EventType.TASK_RETURNED)) == len(zones)


class TestOpeningAWorker:
    async def test_refuses_a_run_that_does_not_exist(self, rig: Rig) -> None:
        with pytest.raises(NotFoundError):
            async with rig.worker():
                pytest.fail("opened a worker for no run")

    async def test_refuses_a_scenario_the_run_is_not_about(self, rig: Rig) -> None:
        await rig.seed(scenario="some-other-network")
        with pytest.raises(WiringError, match="some-other-network"):
            async with rig.worker():
                pytest.fail("opened a worker for the wrong scenario")

    async def test_real_mode_refuses_a_run_with_no_budget(self, rig: Rig) -> None:
        await rig.seed(budget=0.0)
        settings = rig.settings(
            ANTHROPIC_API_KEY="unused",
            OPENAI_API_KEY="unused",
            OPENROUTER_API_KEY="unused",
            worker_routing_path=ROUTING,
        )
        with pytest.raises(WiringError, match="positive budget"):
            async with open_worker(rig.options(mode=WorkerMode.REAL), settings=settings):
                pytest.fail("opened a real worker with no budget")

    async def test_real_mode_builds_a_router_with_the_worker_count_as_its_share(
        self, rig: Rig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Builds the client and sends nothing: no provider is called."""
        seen: dict[str, Any] = {}
        real = wiring.build_routed_client

        def spy(**fields: Any) -> Any:
            seen.update(fields)
            return real(**fields)

        monkeypatch.setattr(wiring, "build_routed_client", spy)
        await rig.seed()
        settings = rig.settings(
            ANTHROPIC_API_KEY="unused",
            OPENAI_API_KEY="unused",
            OPENROUTER_API_KEY="unused",
            worker_routing_path=ROUTING,
        )
        options = WorkerOptions(
            run_id=RUN,
            scenario_path=SCENARIO,
            mode=WorkerMode.REAL,
            script_path=None,
            concurrency=1,
            process_share=4,
        )
        async with open_worker(options, settings=settings):
            assert seen["process_share"] == 4
