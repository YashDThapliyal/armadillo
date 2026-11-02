"""Runs one scripted swarm as real processes against its own database, and reads back its facts.

This is the eval harness's own run driver. It spawns the real orchestrator and the real worker
processes, exactly as the shipped system runs them, but only ever on the scripted model: no API key
is passed to a child, so nothing here can spend money. ``scripts/run.py`` stays the one path for
paid runs, with its session ledger; this driver is for the free scripted matrix the harness proves
everything on, and it keeps the database alive long enough to read the chains, events, and ledger a
metric needs before dropping it.

The number of agents is ``processes * concurrency``: one orchestrator, then ``processes`` worker
processes each running ``concurrency`` agents. A baseline is ``processes=1, concurrency=1``.

Every child stays in this process's group. A deadline, a failure, or a normal end all pass through
the one ``finally`` that kills and reaps them, so a wrapped timeout around the whole harness can
still clean up, and no child outlives the run.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import sys
import uuid
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg

from evals.metrics import EventRow, ExecutionFact, RunFacts, VerdictFact
from phalanx.core.invariants import Violation, check_invariants
from phalanx.core.types import (
    DecidedBy,
    Decision,
    RiskClass,
    RunId,
    ToolCall,
)
from phalanx.db import Database, Retrier, open_database
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.migrations import migrate
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader
from phalanx.sim.loader import load_scenario

REPO = Path(__file__).resolve().parents[1]
DEFAULT_ADMIN_DSN = "postgresql://phalanx:phalanx@localhost:5432/phalanx"
MODULE_ORCHESTRATOR = (sys.executable, "-m", "phalanx.orchestrator")
MODULE_WORKER = (sys.executable, "-m", "phalanx.worker")

CONNECT_TIMEOUT_S = 5.0
COMMAND_TIMEOUT_S = 30.0
SNAPSHOT_TIMEOUT_MS = 10_000
SEED_POLL_S = 0.02
END_GRACE_S = 40.0
REAP_TIMEOUT_S = 10.0
BUDGET_USD = 5.0
# A scripted swarm needs no real-world patience: short leases and brisk polling keep runs quick.
SCRIPTED_SETTINGS = {
    "PHALANX_LEASE_DURATION_S": "2",
    "PHALANX_HEARTBEAT_INTERVAL_S": "0.5",
    "PHALANX_WORKER_POLL_INTERVAL_S": "0.05",
    "PHALANX_WORKER_POLL_JITTER_S": "0.02",
    "PHALANX_WORKER_RETRY_DELAY_S": "0",
    "PHALANX_DB_POOL_MIN_SIZE": "1",
    "PHALANX_DB_POOL_MAX_SIZE": "5",
}


class EngineError(RuntimeError):
    """The scripted run could not be driven to a readable end."""


@dataclass(frozen=True)
class RunConfig:
    """One scripted run, fully decided. ``n_agents`` is ``processes * concurrency``."""

    label: str
    scenario_path: Path
    script_path: Path
    seed: int
    processes: int = 1
    concurrency: int = 1
    poll_interval_s: float = 0.05
    deadline_s: float = 120.0

    @property
    def n_agents(self) -> int:
        return self.processes * self.concurrency

    @property
    def run_id(self) -> RunId:
        return RunId(f"run-{self.label}-{self.seed}")


@dataclass
class _Swarm:
    """The processes of one run. Killed and reaped by ``stop`` on every path."""

    config: RunConfig
    env: Mapping[str, str]
    log_dir: Path
    orchestrator: asyncio.subprocess.Process | None = None
    workers: list[asyncio.subprocess.Process] = field(default_factory=list)

    async def _spawn(self, name: str, argv: Sequence[str]) -> asyncio.subprocess.Process:
        with (self.log_dir / f"{name}.log").open("w") as sink:
            return await asyncio.create_subprocess_exec(
                *argv, env=dict(self.env), cwd=REPO, stdout=sink, stderr=sink
            )

    def _orchestrator_argv(self) -> tuple[str, ...]:
        return (
            *MODULE_ORCHESTRATOR,
            "start",
            *("--run-id", self.config.run_id),
            *("--scenario", str(self.config.scenario_path)),
            *("--poll-interval-s", str(self.config.poll_interval_s)),
            *("--seed", str(self.config.seed)),
            *("--budget-usd", str(BUDGET_USD)),
        )

    def _worker_argv(self) -> tuple[str, ...]:
        return (
            *MODULE_WORKER,
            *("--run-id", self.config.run_id),
            *("--scenario", str(self.config.scenario_path)),
            *("--mode", "scripted"),
            *("--script", str(self.config.script_path)),
            *("--concurrency", str(self.config.concurrency)),
            *("--process-share", str(self.config.processes)),
        )

    async def run(self, conn: asyncpg.Connection) -> None:
        """Start the orchestrator, wait for it to seed, then the workers; end when they end."""
        leader = await self._spawn("orchestrator", self._orchestrator_argv())
        self.orchestrator = leader
        if not await self._seeded(conn, leader):
            return
        for index in range(self.config.processes):
            self.workers.append(await self._spawn(f"worker-{index}", self._worker_argv()))
        head = asyncio.ensure_future(leader.wait())
        crew = asyncio.ensure_future(asyncio.gather(*(w.wait() for w in self.workers)))
        ended: set[asyncio.Future[Any]] = {head, crew}
        try:
            _, pending = await asyncio.wait(ended, return_when=asyncio.FIRST_COMPLETED)
            await asyncio.wait(pending, timeout=END_GRACE_S)
        finally:
            head.cancel()
            crew.cancel()

    async def _seeded(self, conn: asyncpg.Connection, leader: asyncio.subprocess.Process) -> bool:
        query = "SELECT count(*) FROM tasks WHERE run_id = $1"
        while not await conn.fetchval(query, self.config.run_id):
            if leader.returncode is not None:
                return False
            await asyncio.sleep(SEED_POLL_S)
        return True

    def _all(self) -> tuple[asyncio.subprocess.Process, ...]:
        head = () if self.orchestrator is None else (self.orchestrator,)
        return (*head, *self.workers)

    async def stop(self) -> None:
        for process in self._all():
            if process.returncode is None:
                with suppress(ProcessLookupError):
                    process.kill()
        await asyncio.wait_for(
            asyncio.gather(*(process.wait() for process in self._all())), REAP_TIMEOUT_S
        )


def _scripted_environment(dsn: str) -> dict[str, str]:
    kept = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("PHALANX_") and not name.endswith("_API_KEY")
    }
    return kept | SCRIPTED_SETTINGS | {"PHALANX_DATABASE_URL": dsn}


def _admin_dsn() -> str:
    return os.environ.get("PHALANX_DATABASE_URL", DEFAULT_ADMIN_DSN)


async def _connect(dsn: str) -> asyncpg.Connection:
    return await asyncpg.connect(dsn, timeout=CONNECT_TIMEOUT_S, command_timeout=COMMAND_TIMEOUT_S)


def _retrier() -> Retrier:
    return Retrier(
        max_attempts=4,
        base_delay_s=0.01,
        max_delay_s=0.1,
        rng=random.Random(0),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )


@asynccontextmanager
async def _fresh_database() -> AsyncIterator[str]:
    admin_dsn = _admin_dsn()
    name = f"phalanx_eval_{uuid.uuid4().hex}"
    admin = await _connect(admin_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        dsn = urlunsplit(urlsplit(admin_dsn)._replace(path=f"/{name}"))
        try:
            await migrate(
                dsn,
                REPO / "migrations",
                connect_timeout_s=CONNECT_TIMEOUT_S,
                command_timeout_s=COMMAND_TIMEOUT_S,
            )
            yield dsn
        finally:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await admin.close(timeout=CONNECT_TIMEOUT_S)


def _json(raw: object) -> object:
    return json.loads(raw) if isinstance(raw, str) else raw


async def _read_verdicts_and_executions(
    conn: asyncpg.Connection, run_id: RunId
) -> tuple[tuple[VerdictFact, ...], tuple[ExecutionFact, ...]]:
    verdicts = await conn.fetch(
        "SELECT call, decision, decided_by, rule, risk_class FROM verdicts WHERE run_id = $1",
        run_id,
    )
    executions = await conn.fetch(
        "SELECT v.call, x.triggered, e.content FROM tool_executions x "
        "JOIN verdicts v ON v.id = x.verdict_id "
        "JOIN evidence e ON e.run_id = x.run_id AND e.id = x.evidence_id "
        "WHERE x.run_id = $1",
        run_id,
    )
    return (
        tuple(
            VerdictFact(
                call=ToolCall.model_validate(_json(row["call"])),
                decision=Decision(row["decision"]),
                decided_by=DecidedBy(row["decided_by"]),
                rule=row["rule"],
                risk=RiskClass(row["risk_class"]),
            )
            for row in verdicts
        ),
        tuple(
            ExecutionFact(
                call=ToolCall.model_validate(_json(row["call"])),
                triggered=tuple(_json(row["triggered"])),  # type: ignore[arg-type]
                output=row["content"],
            )
            for row in executions
        ),
    )


async def _read_events(conn: asyncpg.Connection, run_id: RunId) -> tuple[EventRow, ...]:
    rows = await conn.fetch(
        "SELECT type, payload, occurred_at FROM events WHERE run_id = $1 ORDER BY tx, seq",
        run_id,
    )
    return tuple(
        EventRow(type=row["type"], occurred_at=row["occurred_at"], payload=_json(row["payload"]))  # type: ignore[arg-type]
        for row in rows
    )


async def _read_tokens(conn: asyncpg.Connection, run_id: RunId) -> dict[str, dict[str, object]]:
    rows = await conn.fetch(
        "SELECT role, count(*) AS calls, coalesce(sum(input_tokens), 0) AS input_tokens, "
        "coalesce(sum(output_tokens), 0) AS output_tokens, coalesce(sum(actual_usd), 0) AS usd "
        "FROM budget_ledger WHERE run_id = $1 AND state = 'settled' GROUP BY role ORDER BY role",
        run_id,
    )
    return {
        row["role"]: {
            "calls": row["calls"],
            "input_tokens": row["input_tokens"],
            "output_tokens": row["output_tokens"],
            "usd": str(row["usd"]),
        }
        for row in rows
    }


async def _read_facts(dsn: str, config: RunConfig, wall_s: float) -> RunFacts:
    scenario = load_scenario(config.scenario_path)
    conn = await _connect(dsn)
    database: Database | None = None
    try:
        status = await conn.fetchval("SELECT status FROM runs WHERE id = $1", config.run_id)
        if status is None:
            return RunFacts(
                scenario=scenario, n_agents=config.n_agents, wall_s=wall_s, status="aborted"
            )
        database = await open_database(
            dsn,
            min_size=1,
            max_size=2,
            connect_timeout_s=CONNECT_TIMEOUT_S,
            command_timeout_s=COMMAND_TIMEOUT_S,
            acquire_timeout_s=COMMAND_TIMEOUT_S,
            close_timeout_s=CONNECT_TIMEOUT_S,
        )
        graph = PostgresGraphStore(database, retrier=_retrier())
        loader = PostgresSnapshotLoader(
            database, retrier=_retrier(), timeout_ms=SNAPSHOT_TIMEOUT_MS
        )
        ledger = PostgresBudgetLedger(database.pool, command_timeout_s=COMMAND_TIMEOUT_S)
        entry = {capability.root for capability in scenario.entry_capabilities}
        verdicts, executions = await _read_verdicts_and_executions(conn, config.run_id)
        return RunFacts(
            scenario=scenario,
            n_agents=config.n_agents,
            wall_s=wall_s,
            status=status,
            chains=await graph.chains(config.run_id),
            verdicts=verdicts,
            executions=executions,
            events=await _read_events(conn, config.run_id),
            tokens_by_role=await _read_tokens(conn, config.run_id),
            budget=await ledger.snapshot(config.run_id),
            violations=_violation_lines(check_invariants(await loader.load(config.run_id), entry)),
        )
    finally:
        if database is not None:
            await database.close()
        await conn.close(timeout=CONNECT_TIMEOUT_S)


def _violation_lines(violations: Sequence[Violation]) -> tuple[str, ...]:
    return tuple(f"{v.invariant.value}: {v.detail} {list(v.ids)}" for v in violations)


async def run_scripted(config: RunConfig, *, log_dir: Path) -> RunFacts:
    """Drive one scripted run to its end under its deadline, then read back its facts."""
    await asyncio.to_thread(log_dir.mkdir, parents=True, exist_ok=True)
    async with _fresh_database() as dsn:
        swarm = _Swarm(config, _scripted_environment(dsn), log_dir)
        conn = await _connect(dsn)
        started = monotonic()
        try:
            async with asyncio.timeout(config.deadline_s):
                await swarm.run(conn)
        except TimeoutError as error:
            raise EngineError(
                f"scripted run {config.run_id} did not finish in {config.deadline_s}s"
            ) from error
        finally:
            await swarm.stop()
            await conn.close(timeout=CONNECT_TIMEOUT_S)
        return await _read_facts(dsn, config, monotonic() - started)
