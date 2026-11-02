"""Applies a ``ChaosPlan`` to a running swarm: kills workers, drops connections, logs each fault.

This drives processes that something else launched, through ``SwarmHandle``. The launcher that the
end-to-end tests already use fits it, so a chaos run starts the same CLI, the same way, as any other
run. What runs differently is one flag: workers start through ``phalanx.chaos.worker``.

Faults come due by progress and not by the clock, so a slow machine does not move them past the end
of the run. A kill waits for a task to be in flight, because one that lands on an idle swarm proves
nothing. A drop waits for more: a backend writing an agent's results, since workers spend most of
their time waiting on the model with every connection idle. It then ends every backend in a
statement or an open transaction, and says which and doing what. If no such moment comes by its
deadline it raises. A fault still waiting when the run ends is reported as unfired, and
``chaos.evidence`` fails the run for it.

A drop targets backends observed in a write, which does not prove it cut one off: a sampled backend
may commit before its termination lands. ``chaos.evidence.prove_drops_targeted_in_flight_writes``
says only what is known, and names the deterministic tests that hold the proof of write recovery.

Connection drops are aimed at one database, checked by name before anything else happens: the server
is shared, and other people's backends are not this harness's to terminate.
"""

from __future__ import annotations

import asyncio
import random
import signal
import sys
import time
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Protocol

import asyncpg
import yaml

from phalanx.chaos.model import claimed
from phalanx.chaos.plan import ChaosPlan, FaultKind, ModelFault, Script, TimedFault, faulted_script
from phalanx.core.errors import PermanentError
from phalanx.core.types import EventDraft, EventType, Frozen, RunId
from phalanx.db import Database, Retrier, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.events.schema import ChaosInjected

_LEASED = "SELECT id, lease_owner, lease_version FROM tasks WHERE run_id = $1 AND status = 'leased'"
_COMPLETED = "SELECT count(*) FROM tasks WHERE run_id = $1 AND status = 'completed'"
_FINAL = "SELECT id, status, lease_version, attempts FROM tasks WHERE run_id = $1 ORDER BY id"
# One statement, so what is recorded is what was terminated. CASE fixes the order: nothing dies
# unless a write is among the busy ones. A transaction ID means it has written. What runs all the
# time would prove nothing, so it does not count: the orchestrator's ledger and log writes on every
# poll, and claim polls, leases, and heartbeats. A log write at the end of a commit reads as one
# too, which understates, and the drop waits for a better moment. What this reads is a sample, so a
# backend classed as a write may finish it before its termination lands.
_TERMINATE_BUSY = """
WITH busy AS MATERIALIZED (
    SELECT pid, state, left(regexp_replace(query, '\\s+', ' ', 'g'), $3) AS statement,
           CASE
             WHEN query ~* '\\mbudget_ledger\\M' THEN 'log_write'
             WHEN query ~* '\\minsert into events\\M' THEN 'log_write'
             WHEN query ~* 'skip locked|set\\s+status\\s*=\\s*''leased''|set\\s+lease_expires_at'
               THEN 'lease_write'
             WHEN backend_xid IS NOT NULL THEN 'write'
             WHEN query !~* '\\m(insert|update|delete)\\M' OR query ~* '^\\s*select' THEN 'read'
             ELSE 'write'
           END AS query_class
    FROM pg_stat_activity
    WHERE datname = $1
      AND backend_type = 'client backend'
      AND pid <> pg_backend_pid()
      AND pid <> $2
      AND state IN ('active', 'idle in transaction', 'idle in transaction (aborted)')
)
SELECT pid, state, query_class, statement FROM busy
WHERE CASE WHEN EXISTS (SELECT 1 FROM busy WHERE query_class = 'write')
           THEN pg_terminate_backend(pid)
           ELSE false
      END
ORDER BY pid
"""
_STILL_ALIVE = "SELECT pid FROM pg_stat_activity WHERE datname = $1 AND pid = ANY($2::int[])"
_STATEMENT_CHARS = 60
_OWNER_PID_FROM_END = 2  # a lease owner is host-pid-uuid, and only the host can hold more dashes

type Monitor = asyncpg.Connection[asyncpg.Record]


class ChaosConfigError(PermanentError):
    """The harness was pointed somewhere it refuses to inject faults."""


class ChaosDeadlineError(PermanentError):
    """A fault could not find what it needs to prove anything, within its deadline."""


class SwarmHandle(Protocol):
    """The processes of one run. ``start_worker`` starts and tracks one more."""

    dsn: str
    orchestrator: asyncio.subprocess.Process | None
    workers: list[asyncio.subprocess.Process]

    async def start_worker(self, prefix: Sequence[str]) -> None: ...

    async def wait_finished(self) -> tuple[int, tuple[int, ...]]: ...


@dataclass(frozen=True)
class HarnessConfig:
    poll_s: float = 0.01
    drop_wait_s: float = 30.0
    model_delay_s: float = 0.15
    worker_hard_deadline_s: float = 120.0
    connect_timeout_s: float = 5.0
    command_timeout_s: float = 30.0
    close_timeout_s: float = 5.0
    event_stream_batch: int = 100
    retry_attempts: int = 4
    retry_base_delay_s: float = 0.01
    retry_max_delay_s: float = 0.1


class StrandedTask(Frozen):
    id: str
    lease_version: int


class KillRecord(Frozen):
    pid: int
    exit_code: int
    stranded: tuple[StrandedTask, ...]


class QueryClass(StrEnum):
    """What a terminated backend was doing. ``WRITE`` means an agent's results, mid-change."""

    WRITE = "write"
    LEASE_WRITE = "lease_write"
    LOG_WRITE = "log_write"
    READ = "read"


class TerminatedBackend(Frozen):
    """``statement`` is the start of its text, which holds no parameter values."""

    pid: int
    state: str
    query_class: QueryClass
    statement: str = ""


class DropRecord(Frozen):
    backends: tuple[TerminatedBackend, ...]

    @property
    def terminated_pids(self) -> tuple[int, ...]:
        return tuple(backend.pid for backend in self.backends)


class FinalTask(Frozen):
    id: str
    status: str
    lease_version: int
    attempts: int


class ChaosReport(Frozen):
    """What was done to a run, and the state of its tasks afterward."""

    plan: ChaosPlan
    kills: tuple[KillRecord, ...]
    drops: tuple[DropRecord, ...]
    model_errors: tuple[ModelFault, ...]
    unfired: tuple[TimedFault, ...]
    backends_surviving_termination: tuple[int, ...]
    tasks: tuple[FinalTask, ...]


@dataclass(frozen=True)
class _Fired:
    """What has happened so far in one run."""

    pending: tuple[TimedFault, ...]
    kills: tuple[KillRecord, ...] = ()
    drops: tuple[DropRecord, ...] = ()
    model_errors: tuple[ModelFault, ...] = ()


def _owner_pid(lease_owner: str) -> str:
    return lease_owner.rsplit("-", _OWNER_PID_FROM_END)[-_OWNER_PID_FROM_END]


def _without(faults: tuple[TimedFault, ...], fired: TimedFault) -> tuple[TimedFault, ...]:
    """Only the first match: two faults of one kind can share a trigger and be equal."""
    index = faults.index(fired)
    return (*faults[:index], *faults[index + 1 :])


def _run_over(swarm: SwarmHandle) -> bool:
    return swarm.orchestrator is not None and swarm.orchestrator.returncode is not None


class _Injector:
    """One run's faults. Each ``fire`` returns a record, or None to wait for a later poll."""

    def __init__(
        self,
        swarm: SwarmHandle,
        monitor: Monitor,
        events: PostgresEventLog,
        *,
        run_id: RunId,
        database: str,
        event_backend: int,
        worker_prefix: Sequence[str],
        rng: random.Random,
        seed: int,
        drop_wait_s: float,
    ) -> None:
        self._swarm = swarm
        self._monitor = monitor
        self._events = events
        self._run_id = run_id
        self._database = database
        self._event_backend = event_backend
        self._worker_prefix = worker_prefix
        self._rng = rng
        self._seed = seed
        self._drop_wait_s = drop_wait_s
        self._drop_due_since: float | None = None

    async def announce(self, kind: FaultKind, index: int, target: str) -> None:
        payload = ChaosInjected(kind=kind.value, target=target)
        await self._events.append(
            EventDraft(
                run_id=self._run_id,
                type=EventType.CHAOS_INJECTED,
                payload=payload.model_dump(mode="json"),
                dedupe_key=f"{EventType.CHAOS_INJECTED.value}:{kind.value}:{index}",
            )
        )

    async def _leased(self) -> list[asyncpg.Record]:
        return await self._monitor.fetch(_LEASED, self._run_id)

    async def fire_kill(self, index: int) -> KillRecord | None:
        """SIGKILL a worker holding a lease, read what it stranded, and start its replacement."""
        owners = {_owner_pid(row["lease_owner"]) for row in await self._leased()}
        holders = [
            worker
            for worker in self._swarm.workers
            if worker.returncode is None and str(worker.pid) in owners
        ]
        if not holders:
            return None
        victim = self._rng.choice(holders)
        victim.send_signal(signal.SIGKILL)
        exit_code = await victim.wait()
        stranded = tuple(
            StrandedTask(id=row["id"], lease_version=row["lease_version"])
            for row in await self._leased()
            if _owner_pid(row["lease_owner"]) == str(victim.pid)
        )
        await self._swarm.start_worker(self._worker_prefix)
        await self.announce(FaultKind.KILL_WORKER, index, f"worker pid={victim.pid}")
        return KillRecord(pid=victim.pid, exit_code=exit_code, stranded=stranded)

    async def fire_drop(self, index: int) -> DropRecord | None:
        """Every busy backend of this database but the harness's own, at a moment one is writing.

        An idle connection has nothing to lose, so it is left alone. If no moment like that comes,
        the run would prove nothing about recovery, so this raises rather than waiting forever.
        """
        rows = (
            await self._monitor.fetch(
                _TERMINATE_BUSY, self._database, self._event_backend, _STATEMENT_CHARS
            )
            if await self._leased()
            else ()
        )
        if not rows:
            self._require_drop_in_time()
            return None
        self._drop_due_since = None
        backends = tuple(
            TerminatedBackend(
                pid=int(row["pid"]),
                state=row["state"],
                query_class=QueryClass(row["query_class"]),
                statement=row["statement"],
            )
            for row in rows
        )
        record = DropRecord(backends=backends)
        await self.announce(
            FaultKind.DROP_CONNECTIONS, index, f"{self._database} pids={record.terminated_pids}"
        )
        return record

    def _require_drop_in_time(self) -> None:
        now = time.monotonic()
        if self._drop_due_since is None:
            self._drop_due_since = now
        if now - self._drop_due_since >= self._drop_wait_s:
            raise ChaosDeadlineError(
                f"chaos seed {self._seed}: a connection drop saw no write in flight "
                f"for {self._drop_wait_s}s"
            )

    async def still_alive(self, pids: Sequence[int]) -> tuple[int, ...]:
        rows = await self._monitor.fetch(_STILL_ALIVE, self._database, list(pids))
        return tuple(int(row["pid"]) for row in rows)

    async def fire(self, fault: TimedFault, fired: _Fired) -> _Fired:
        """The same state if this fault must wait, or a new one with it recorded."""
        remaining = _without(fired.pending, fault)
        if fault.kind is FaultKind.KILL_WORKER:
            kill = await self.fire_kill(len(fired.kills))
            if kill is None:
                return fired
            return _Fired(remaining, (*fired.kills, kill), fired.drops, fired.model_errors)
        drop = await self.fire_drop(len(fired.drops))
        if drop is None:
            return fired
        return _Fired(remaining, fired.kills, (*fired.drops, drop), fired.model_errors)


class ChaosHarness:
    def __init__(
        self,
        plan: ChaosPlan,
        script: Script,
        directory: Path,
        *,
        run_id: RunId,
        database_prefix: str,
        config: HarnessConfig | None = None,
    ) -> None:
        """``database_prefix`` names the throwaway databases that faults may be aimed at."""
        if not database_prefix:
            raise ChaosConfigError("database_prefix cannot be empty: it guards a shared server")
        self._plan = plan
        self._run_id = run_id
        self._database_prefix = database_prefix
        self._config = config if config is not None else HarnessConfig()
        self._claims = directory / "claims"
        self._script_path = directory / "chaos_script.yaml"
        self._claims.mkdir(parents=True, exist_ok=True)
        self._script_path.write_text(
            yaml.safe_dump(faulted_script(script, plan.model)), encoding="utf-8"
        )
        self._report: ChaosReport | None = None

    @property
    def report(self) -> ChaosReport:
        if self._report is None:
            raise ChaosConfigError("the harness has not finished driving a run")
        return self._report

    def worker_prefix(self) -> tuple[str, ...]:
        """How to start a worker that can receive this plan's model errors."""
        config = self._config
        return (
            *(sys.executable, "-m", "phalanx.chaos.worker"),
            *("--chaos-script", str(self._script_path)),
            *("--chaos-claims", str(self._claims)),
            *("--chaos-model-delay-s", str(config.model_delay_s)),
            *("--chaos-hard-deadline-s", str(config.worker_hard_deadline_s)),
        )

    async def _database_name(self, monitor: Monitor) -> str:
        name = await monitor.fetchval("SELECT current_database()")
        if not (isinstance(name, str) and name.startswith(self._database_prefix)):
            raise ChaosConfigError(f"refusing to inject faults into database {name!r}")
        return name

    def _event_log(self, database: Database) -> PostgresEventLog:
        config = self._config
        retrier = Retrier(
            max_attempts=config.retry_attempts,
            base_delay_s=config.retry_base_delay_s,
            max_delay_s=config.retry_max_delay_s,
            rng=random.Random(self._plan.seed),  # noqa: S311 - jitter, not security
            sleep=asyncio.sleep,
        )
        return PostgresEventLog(database, retrier=retrier, stream_batch=config.event_stream_batch)

    async def drive(self, swarm: SwarmHandle, monitor: Monitor) -> None:
        """Inject until the run ends, then wait for every process and record what happened.

        The monitor and the event log's one connection stay out of the drops. They are the
        instruments, and a fault that broke them would say nothing about the swarm.
        """
        name = await self._database_name(monitor)
        config = self._config
        database = await open_database(
            swarm.dsn,
            min_size=1,
            max_size=1,
            connect_timeout_s=config.connect_timeout_s,
            command_timeout_s=config.command_timeout_s,
            acquire_timeout_s=config.command_timeout_s,
            close_timeout_s=config.close_timeout_s,
        )
        try:
            async with database.connection() as conn:
                event_backend = await conn.fetchval("SELECT pg_backend_pid()")
            injector = _Injector(
                swarm,
                monitor,
                self._event_log(database),
                run_id=self._run_id,
                database=name,
                event_backend=event_backend,
                worker_prefix=self.worker_prefix(),
                rng=random.Random(self._plan.seed),  # noqa: S311 - reproducibility, not security
                seed=self._plan.seed,
                drop_wait_s=config.drop_wait_s,
            )
            fired = await self._inject_until_over(swarm, monitor, injector)
            await swarm.wait_finished()
            self._report = await self._final_report(
                monitor, injector, await self._announce_model_errors(injector, fired)
            )
        finally:
            await database.close()

    async def _inject_until_over(
        self, swarm: SwarmHandle, monitor: Monitor, injector: _Injector
    ) -> _Fired:
        fired = _Fired(pending=self._plan.timed)
        while not _run_over(swarm):
            completed = await monitor.fetchval(_COMPLETED, self._run_id)
            for fault in fired.pending:
                if fault.after_completed <= completed:
                    fired = await injector.fire(fault, fired)
            fired = await self._announce_model_errors(injector, fired)
            await asyncio.sleep(self._config.poll_s)
        return fired

    async def _announce_model_errors(self, injector: _Injector, fired: _Fired) -> _Fired:
        announced = fired.model_errors
        fresh = tuple(f for f in claimed(self._claims, self._plan.model) if f not in announced)
        for index, fault in enumerate(fresh, start=len(announced)):
            await injector.announce(FaultKind.MODEL_ERROR, index, fault.label)
        return _Fired(fired.pending, fired.kills, fired.drops, (*announced, *fresh))

    async def _final_report(
        self, monitor: Monitor, injector: _Injector, fired: _Fired
    ) -> ChaosReport:
        terminated = [pid for drop in fired.drops for pid in drop.terminated_pids]
        return ChaosReport(
            plan=self._plan,
            kills=fired.kills,
            drops=fired.drops,
            model_errors=fired.model_errors,
            unfired=fired.pending,
            backends_surviving_termination=await injector.still_alive(terminated),
            tasks=tuple(
                FinalTask(
                    id=row["id"],
                    status=row["status"],
                    lease_version=row["lease_version"],
                    attempts=row["attempts"],
                )
                for row in await monitor.fetch(_FINAL, self._run_id)
            ),
        )
