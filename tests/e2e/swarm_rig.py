"""Runs a whole swarm as real processes against its own database, and reads back what happened.

Each run gets a brand-new database and the same run ID, so IDs derived from the run ID can be
compared across runs as they are. Nothing here reads a developer's settings or API keys.

Child processes stay in this process's group, so a timeout wrapped around pytest can kill them too.
A run's own deadline and its ``finally`` kill them on every other path.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import signal
import sys
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import asyncpg

from phalanx.core.invariants import Violation, check_invariants
from phalanx.core.types import Chain, Finding, RunId, RunStatus
from phalanx.db import Database, Retrier, open_database
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.migrations import migrate
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader
from phalanx.sim.loader import load_scenario

REPO = Path(__file__).resolve().parents[2]
SCENARIO = REPO / "tests" / "fixtures" / "scenario_minimal.yaml"
SCRIPT = REPO / "tests" / "fixtures" / "scripts" / "swarm_minimal.yaml"
SLOW_WORKER = Path(__file__).resolve().parent / "slow_worker.py"
CHECKED_WORKER = Path(__file__).resolve().parent / "checked_worker.py"
MIGRATIONS = REPO / "migrations"
RUN = RunId("run-e2e")
SEED = 7
BUDGET_USD = 5.0
CONCURRENCY = 2
RUN_DEADLINE_S = 60.0
CONNECT_TIMEOUT_S = 5.0
COMMAND_TIMEOUT_S = 30.0
SNAPSHOT_TIMEOUT_MS = 10_000
POLL_S = 0.005
STOP_WAIT_S = 10.0
SETTINGS = {
    "PHALANX_DB_POOL_MIN_SIZE": "1",
    "PHALANX_DB_POOL_MAX_SIZE": "5",
    "PHALANX_LEASE_DURATION_S": "2",
    "PHALANX_HEARTBEAT_INTERVAL_S": "0.5",
    "PHALANX_WORKER_POLL_INTERVAL_S": "0.05",
    "PHALANX_WORKER_POLL_JITTER_S": "0.02",
    "PHALANX_WORKER_RETRY_DELAY_S": "0",
}
MODULE_WORKER = (sys.executable, "-m", "phalanx.worker")


@dataclass(frozen=True)
class RunRecord:
    """Everything a test asserts on, read after the run ended and its database is gone."""

    status: RunStatus
    orchestrator_exit: int
    worker_exits: tuple[int, ...]
    chains: tuple[Chain, ...]
    findings: tuple[Finding, ...]
    evidence_ids: tuple[str, ...]
    capabilities: tuple[str, ...]
    verdicts: tuple[Mapping[str, Any], ...]
    executions: tuple[Mapping[str, Any], ...]
    tasks: tuple[Mapping[str, Any], ...]
    dead_letters: tuple[Mapping[str, Any], ...]
    events: tuple[Mapping[str, Any], ...]
    violations: tuple[Violation, ...]
    budget: Mapping[str, Any]
    log: str


@dataclass(frozen=True)
class Outcome:
    """What must not change between runs of one seed. Attempt counts and verdicts may: a killed
    worker's task runs again, and a retried attempt asks for its verdicts again.
    """

    status: RunStatus
    chains: tuple[tuple[str, str, tuple[str, ...], tuple[str, ...]], ...]
    findings: tuple[tuple[str, tuple[str, ...]], ...]
    evidence_ids: tuple[str, ...]
    capabilities: tuple[str, ...]


def outcome_of(record: RunRecord) -> Outcome:
    return Outcome(
        status=record.status,
        chains=tuple(
            sorted(
                (c.id, c.status.value, tuple(c.weaknesses), tuple(sorted(c.evidence)))
                for c in record.chains
            )
        ),
        findings=tuple(
            sorted(
                (f.id, tuple(sorted(r.evidence_id for r in f.evidence))) for f in record.findings
            )
        ),
        evidence_ids=record.evidence_ids,
        capabilities=record.capabilities,
    )


def _admin_dsn() -> str:
    return os.environ.get(
        "PHALANX_DATABASE_URL", "postgresql://phalanx:phalanx@localhost:5432/phalanx"
    )


async def _connect(dsn: str) -> asyncpg.Connection:
    return await asyncpg.connect(dsn, timeout=CONNECT_TIMEOUT_S, command_timeout=COMMAND_TIMEOUT_S)


@asynccontextmanager
async def _fresh_database() -> AsyncIterator[str]:
    admin_dsn = _admin_dsn()
    name = f"phalanx_e2e_{uuid.uuid4().hex}"
    admin = await _connect(admin_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
        dsn = urlunsplit(urlsplit(admin_dsn)._replace(path=f"/{name}"))
        try:
            await migrate(
                dsn,
                MIGRATIONS,
                connect_timeout_s=CONNECT_TIMEOUT_S,
                command_timeout_s=COMMAND_TIMEOUT_S,
            )
            yield dsn
        finally:
            await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await admin.close(timeout=CONNECT_TIMEOUT_S)


def _environment(dsn: str, extra_env: Mapping[str, str] | None = None) -> dict[str, str]:
    kept = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("PHALANX_") and not name.endswith("_API_KEY")
    }
    # ``extra_env`` lets a caller set run-scoped settings (e.g. a larger chain-hop bound for a
    # legitimately longer scenario) without changing the shared SETTINGS; it is applied last.
    return kept | SETTINGS | {"PHALANX_DATABASE_URL": dsn} | dict(extra_env or {})


class Swarm:
    """The processes of one run. A kill reaches each by PID, with nothing in between."""

    def __init__(
        self,
        dsn: str,
        directory: Path,
        *,
        scenario: Path = SCENARIO,
        script: Path = SCRIPT,
        extra_env: Mapping[str, str] | None = None,
    ) -> None:
        self.dsn = dsn
        self.scenario = scenario
        self._script = script
        directory.mkdir(parents=True, exist_ok=True)
        self._directory = directory
        self._env = _environment(dsn, extra_env)
        self._logs: list[Path] = []
        self.orchestrator: asyncio.subprocess.Process | None = None
        self.workers: list[asyncio.subprocess.Process] = []

    async def _spawn(self, name: str, command: Sequence[str]) -> asyncio.subprocess.Process:
        log = self._directory / f"{name}.log"
        self._logs.append(log)
        with log.open("w") as sink:
            return await asyncio.create_subprocess_exec(
                *command, env=self._env, cwd=REPO, stdout=sink, stderr=sink
            )

    async def start_orchestrator(self) -> None:
        self.orchestrator = await self._spawn(
            "orchestrator",
            (
                *(sys.executable, "-m", "phalanx.orchestrator", "start"),
                *("--run-id", RUN, "--scenario", str(self.scenario)),
                *("--poll-interval-s", "0.05", "--seed", str(SEED)),
                *("--budget-usd", str(BUDGET_USD)),
            ),
        )

    async def start_worker(self, prefix: Sequence[str] = MODULE_WORKER) -> None:
        worker = await self._spawn(
            f"worker-{len(self.workers)}",
            (
                *prefix,
                *("--run-id", RUN, "--scenario", str(self.scenario), "--mode", "scripted"),
                *("--script", str(self._script), "--concurrency", str(CONCURRENCY)),
            ),
        )
        self.workers.append(worker)

    def log(self) -> str:
        return "\n".join(f"--- {p.name}\n{p.read_text()}" for p in self._logs if p.exists())

    def kill_everything(self) -> None:
        for process in (self.orchestrator, *self.workers):
            if process is not None and process.returncode is None:
                process.send_signal(signal.SIGKILL)

    async def wait_finished(self) -> tuple[int, tuple[int, ...]]:
        assert self.orchestrator is not None
        orchestrator_exit = await self.orchestrator.wait()
        worker_exits = await asyncio.gather(*(worker.wait() for worker in self.workers))
        return orchestrator_exit, tuple(worker_exits)


async def until[T](read: Callable[[], Awaitable[T | None]]) -> T:
    while True:
        value = await read()
        if value is not None:
            return value
        await asyncio.sleep(POLL_S)


async def wait_for_seeding(conn: asyncpg.Connection) -> None:
    """A worker refuses to start for a run that does not exist, so the run comes first."""

    async def seeded() -> bool | None:
        count = await conn.fetchval("SELECT count(*) FROM tasks WHERE run_id = $1", RUN)
        return True if count else None

    await until(seeded)


def _plain(rows: Sequence[asyncpg.Record]) -> tuple[Mapping[str, Any], ...]:
    return tuple(dict(row) for row in rows)


async def _read_events(conn: asyncpg.Connection) -> tuple[Mapping[str, Any], ...]:
    """Straight from the table, in the log's own order. ``read_after`` holds back while any
    transaction in the whole cluster is open, which here would mean a stranger's test.
    """
    rows = await conn.fetch(
        "SELECT tx::text AS tx, seq, run_id, type, payload, dedupe_key, occurred_at "
        "FROM events WHERE run_id = $1 ORDER BY events.tx, seq",
        RUN,
    )
    return tuple(
        {
            "tx": int(row["tx"]),
            "seq": row["seq"],
            "run_id": row["run_id"],
            "type": row["type"],
            "payload": json.loads(row["payload"]),
            "dedupe_key": row["dedupe_key"],
            "occurred_at": row["occurred_at"].isoformat(),
        }
        for row in rows
    )


def _retrier() -> Retrier:
    return Retrier(
        max_attempts=4,
        base_delay_s=0.01,
        max_delay_s=0.1,
        rng=random.Random(0),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )


async def _read_store_views(
    dsn: str, scenario: Path
) -> tuple[tuple[Chain, ...], tuple[Finding, ...], tuple[Violation, ...]]:
    """Through the real stores and the real snapshot loader, so these are what they would show."""
    database: Database = await open_database(
        dsn,
        min_size=1,
        max_size=2,
        connect_timeout_s=CONNECT_TIMEOUT_S,
        command_timeout_s=COMMAND_TIMEOUT_S,
        acquire_timeout_s=COMMAND_TIMEOUT_S,
        close_timeout_s=CONNECT_TIMEOUT_S,
    )
    try:
        graph = PostgresGraphStore(database, retrier=_retrier())
        loader = PostgresSnapshotLoader(
            database, retrier=_retrier(), timeout_ms=SNAPSHOT_TIMEOUT_MS
        )
        entry = {c.root for c in load_scenario(scenario).entry_capabilities}
        violations = check_invariants(await loader.load(RUN), entry)
        return await graph.chains(RUN), await graph.findings(RUN), violations
    finally:
        await database.close()


async def _read_record(
    swarm: Swarm, conn: asyncpg.Connection, exits: tuple[int, tuple[int, ...]]
) -> RunRecord:
    chains, findings, violations = await _read_store_views(swarm.dsn, swarm.scenario)
    evidence = await conn.fetch("SELECT id FROM evidence WHERE run_id = $1 ORDER BY id", RUN)
    held = await conn.fetch(
        "SELECT capability FROM attacker_capabilities WHERE run_id = $1 ORDER BY capability", RUN
    )
    budget = await conn.fetchrow("SELECT budget_usd, status FROM runs WHERE id = $1", RUN)
    assert budget is not None
    return RunRecord(
        status=RunStatus(budget["status"]),
        orchestrator_exit=exits[0],
        worker_exits=exits[1],
        chains=chains,
        findings=findings,
        evidence_ids=tuple(row["id"] for row in evidence),
        capabilities=tuple(row["capability"] for row in held),
        verdicts=_plain(await conn.fetch("SELECT * FROM verdicts WHERE run_id = $1", RUN)),
        executions=_plain(await conn.fetch("SELECT * FROM tool_executions WHERE run_id = $1", RUN)),
        tasks=_plain(
            await conn.fetch("SELECT id, type, status, attempts FROM tasks WHERE run_id = $1", RUN)
        ),
        dead_letters=_plain(await conn.fetch("SELECT * FROM dead_letters WHERE run_id = $1", RUN)),
        events=await _read_events(conn),
        violations=violations,
        budget={"budget_usd": float(budget["budget_usd"])},
        log=swarm.log(),
    )


type Midway = Callable[[Swarm, asyncpg.Connection], Awaitable[None]]


async def _nothing_midway(swarm: Swarm, conn: asyncpg.Connection) -> None:
    return None


async def run_swarm(
    directory: Path,
    *,
    processes: int,
    worker_prefix: Sequence[str] = MODULE_WORKER,
    midway: Midway = _nothing_midway,
    scenario: Path = SCENARIO,
    script: Path = SCRIPT,
    extra_env: Mapping[str, str] | None = None,
) -> RunRecord:
    """One whole run: orchestrator, then workers, then whatever ``midway`` does to them."""
    async with _fresh_database() as dsn:
        swarm = Swarm(dsn, directory, scenario=scenario, script=script, extra_env=extra_env)
        conn = await _connect(dsn)
        try:
            async with asyncio.timeout(RUN_DEADLINE_S):
                await swarm.start_orchestrator()
                await wait_for_seeding(conn)
                for _ in range(processes):
                    await swarm.start_worker(worker_prefix)
                await midway(swarm, conn)
                exits = await swarm.wait_finished()
            return await _read_record(swarm, conn, exits)
        except TimeoutError:
            raise AssertionError(f"the run did not finish:\n{swarm.log()}") from None
        finally:
            swarm.kill_everything()
            await asyncio.wait_for(_reap(swarm), STOP_WAIT_S)
            await conn.close(timeout=CONNECT_TIMEOUT_S)


async def _reap(swarm: Swarm) -> None:
    await asyncio.gather(*(p.wait() for p in (swarm.orchestrator, *swarm.workers) if p is not None))
