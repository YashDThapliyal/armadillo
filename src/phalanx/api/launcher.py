"""Starts scripted demo runs as real subprocesses, kills their workers on request, and reaps them.

Exists only when the API was started with ``--enable-chaos``. The children get a clean environment
holding no API keys, so a run started here cannot reach a model provider even by mistake.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import sys
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from phalanx.api.catalog import RunCatalog, worker_pid
from phalanx.api.envelope import HTTP_CONFLICT, HTTP_INTERNAL, HTTP_NOT_FOUND, ApiError
from phalanx.api.processes import Child, ChildRegistry, ChildRole
from phalanx.core.errors import NotFoundError
from phalanx.core.types import EventDraft, EventType, RunId, WorkerId
from phalanx.events.interface import EventLog
from phalanx.events.schema import ChaosInjected, WorkerStopped

logger = logging.getLogger("phalanx.api.launcher")

CHAOS_KIND_KILL_WORKER = "kill_worker"
STOP_REASON_KILLED = "killed"
_ORCHESTRATOR_COMMAND = "start"
_INHERITED_ENV = ("PATH", "HOME", "LANG", "LC_ALL", "TMPDIR", "PYTHONPATH")
# Short leases, so a kill is visibly recovered from within seconds rather than half a minute.
_CHILD_SETTINGS: Mapping[str, str] = {
    "PHALANX_DB_POOL_MIN_SIZE": "1",
    "PHALANX_DB_POOL_MAX_SIZE": "5",
    "PHALANX_LEASE_DURATION_S": "3",
    "PHALANX_HEARTBEAT_INTERVAL_S": "1",
    "PHALANX_WORKER_POLL_INTERVAL_S": "0.1",
    "PHALANX_WORKER_POLL_JITTER_S": "0.05",
    "PHALANX_WORKER_RETRY_DELAY_S": "0",
    "PHALANX_WORKER_GRACE_S": "1",
}


@dataclass(frozen=True)
class LaunchSpec:
    """What a demo run is. Fixed by the operator at startup: a client only chooses how many."""

    dsn: str
    scenario: Path
    script: Path
    working_dir: Path
    log_dir: Path
    seed: int = 7
    budget_usd: float = 5.0
    worker_concurrency: int = 2
    pace_s: float = 0.6
    orchestrator_poll_s: float = 0.2
    max_active_runs: int = 3
    seed_poll_s: float = 0.05
    seed_timeout_s: float = 20.0
    run_deadline_s: float = 600.0
    stop_grace_s: float = 5.0
    event_timeout_s: float = 15.0
    settings: Mapping[str, str] = field(default_factory=lambda: _CHILD_SETTINGS)


@dataclass(frozen=True)
class KillReport:
    run_id: RunId
    pid: int
    held_a_task: bool
    workers_left: int


def _child_env(spec: LaunchSpec) -> dict[str, str]:
    inherited = {name: os.environ[name] for name in _INHERITED_ENV if name in os.environ}
    return {**inherited, **spec.settings, "PHALANX_DATABASE_URL": spec.dsn}


def _orchestrator_args(spec: LaunchSpec, run_id: RunId) -> tuple[str, ...]:
    return (
        _ORCHESTRATOR_COMMAND,
        *("--run-id", run_id, "--scenario", str(spec.scenario)),
        *("--poll-interval-s", str(spec.orchestrator_poll_s)),
        *("--seed", str(spec.seed), "--budget-usd", str(spec.budget_usd)),
    )


def _worker_args(spec: LaunchSpec, run_id: RunId) -> tuple[str, ...]:
    return (
        *("--run-id", run_id, "--scenario", str(spec.scenario), "--mode", "scripted"),
        *("--script", str(spec.script), "--concurrency", str(spec.worker_concurrency)),
    )


class RunLauncher:
    def __init__(
        self, spec: LaunchSpec, registry: ChildRegistry, catalog: RunCatalog, events: EventLog
    ) -> None:
        self._spec = spec
        self._registry = registry
        self._catalog = catalog
        self._events = events
        self._lock = asyncio.Lock()
        self._watchers: set[asyncio.Task[None]] = set()

    def live_workers(self, run_id: RunId) -> int:
        return len(self._registry.running_of_run(run_id, ChildRole.WORKER))

    async def _spawn(
        self, run_id: RunId, role: ChildRole, index: int, argv: Sequence[str], pace_s: float
    ) -> Child:
        command = (
            *(sys.executable, "-m", "phalanx.api.child", role.value),
            *("--parent-pid", str(os.getpid()), "--pace-s", str(pace_s)),
            *argv,
        )
        with (self._spec.log_dir / f"{run_id}-{role.value}-{index}.log").open("wb") as sink:
            process = await asyncio.create_subprocess_exec(
                *command,
                env=_child_env(self._spec),
                cwd=self._spec.working_dir,
                stdout=sink,
                stderr=sink,
            )
        return await self._registry.record(run_id, role, process, process.pid)

    async def _until_seeded(self, run_id: RunId, orchestrator: Child) -> None:
        """A worker refuses to start for a run that does not exist yet."""
        async with asyncio.timeout(self._spec.seed_timeout_s):
            while orchestrator.process.returncode is None:
                try:
                    await self._catalog.get_run(run_id)
                except NotFoundError:
                    await asyncio.sleep(self._spec.seed_poll_s)
                else:
                    return
        raise ApiError(HTTP_INTERNAL, "run_start_failed", "The orchestrator exited at startup.")

    async def _start_children(self, run_id: RunId, workers: int) -> None:
        spec = self._spec
        orchestrator = await self._spawn(
            run_id, ChildRole.ORCHESTRATOR, 0, _orchestrator_args(spec, run_id), 0.0
        )
        await self._until_seeded(run_id, orchestrator)
        for index in range(workers):
            await self._spawn(
                run_id, ChildRole.WORKER, index, _worker_args(spec, run_id), spec.pace_s
            )

    async def start_run(self, workers: int) -> RunId:
        """Returns once every child is started. A failure takes back the ones already running."""
        async with self._lock:
            active = {child.run_id for child in self._registry.running()}
            if len(active) >= self._spec.max_active_runs:
                raise ApiError(HTTP_CONFLICT, "too_many_runs", "Too many runs are in progress.")
            run_id = RunId(f"run-{uuid.uuid4().hex}")
            try:
                await self._start_children(run_id, workers)
            except (ApiError, TimeoutError, OSError) as error:
                logger.warning("run %s failed to start: %s", run_id, error)
                await self._stop(self._registry.running_of_any_role(run_id))
                raise ApiError(
                    HTTP_INTERNAL, "run_start_failed", "The run failed to start."
                ) from error
        watcher = asyncio.create_task(self._watch(run_id))
        self._watchers.add(watcher)
        watcher.add_done_callback(self._watchers.discard)
        return run_id

    async def _watch(self, run_id: RunId) -> None:
        """Nothing outlives its run: past the deadline, or after the orchestrator, children stop."""
        orchestrators = self._registry.of_run(run_id, ChildRole.ORCHESTRATOR)
        waits = asyncio.gather(*(child.process.wait() for child in orchestrators))
        try:
            await asyncio.wait_for(waits, self._spec.run_deadline_s)
        except TimeoutError:
            logger.warning("run %s passed its deadline, stopping its processes", run_id)
        await asyncio.sleep(self._spec.stop_grace_s)
        await self._stop(self._registry.running_of_any_role(run_id))

    async def _stop(self, children: Sequence[Child]) -> None:
        """SIGTERM, a grace period, then SIGKILL. Returns only when every child is reaped."""
        for child in children:
            await self._registry.send(child, signal.SIGTERM)
        waits = [asyncio.create_task(child.process.wait()) for child in children]
        if not waits:
            return
        _, pending = await asyncio.wait(waits, timeout=self._spec.stop_grace_s)
        if pending:
            for child in children:
                await self._registry.send(child, signal.SIGKILL)
            _, stuck = await asyncio.wait(pending, timeout=self._spec.stop_grace_s)
            if stuck:
                logger.error("%d children did not stop; they end when they see us gone", len(stuck))

    async def shutdown(self) -> None:
        for watcher in tuple(self._watchers):
            watcher.cancel()
        await asyncio.gather(*self._watchers, return_exceptions=True)
        await self._stop(self._registry.running())

    async def _choose_victim(self, run_id: RunId) -> tuple[Child, bool]:
        """A worker holding a task if there is one, since killing an idle worker shows nothing.

        Refuses the last worker: with none left the orchestrator would wait out its deadline.
        """
        candidates = self._registry.running_of_run(run_id, ChildRole.WORKER)
        live = [child for child in candidates if await self._registry.is_same_process(child)]
        if not live:
            raise ApiError(
                HTTP_NOT_FOUND, "no_worker", "This API has no running worker for that run."
            )
        if len(live) == 1:
            raise ApiError(HTTP_CONFLICT, "last_worker", "Refusing to kill the last worker.")
        async with asyncio.timeout(self._spec.event_timeout_s):
            holders = await self._catalog.lease_holders(run_id)
        victim = next((child for child in live if child.pid in holders), live[0])
        return victim, victim.pid in holders

    async def _announce_kill(self, victim: Child) -> None:
        """SIGKILL gives a worker no chance to log its own stop, so the killer logs it."""
        run_id, key = victim.run_id, f"{victim.pid}:{victim.started}"
        injected = ChaosInjected(kind=CHAOS_KIND_KILL_WORKER, target=f"worker pid={victim.pid}")
        drafts = [_draft(run_id, EventType.CHAOS_INJECTED, injected.model_dump(mode="json"), key)]
        async with asyncio.timeout(self._spec.event_timeout_s):
            known = await self._catalog.worker_ids(run_id)
            for worker_id in _with_pid(known, victim.pid):
                stopped = WorkerStopped(worker_id=worker_id, reason=STOP_REASON_KILLED)
                payload = stopped.model_dump(mode="json")
                drafts.append(_draft(run_id, EventType.WORKER_STOPPED, payload, key))
            for draft in drafts:
                await self._events.append(draft)

    async def kill_worker(self, run_id: RunId) -> KillReport:
        """The kill comes first, so the log never claims one that did not happen."""
        async with self._lock:
            victim, held_a_task = await self._choose_victim(run_id)
            if not await self._registry.send(victim, signal.SIGKILL):
                raise ApiError(HTTP_CONFLICT, "worker_gone", "That worker has already exited.")
            await victim.process.wait()
            await self._announce_kill(victim)
            return KillReport(
                run_id=run_id,
                pid=victim.pid,
                held_a_task=held_a_task,
                workers_left=self.live_workers(run_id),
            )


def _with_pid(worker_ids: Sequence[WorkerId], pid: int) -> tuple[WorkerId, ...]:
    return tuple(worker_id for worker_id in worker_ids if worker_pid(worker_id) == pid)


def _draft(run_id: RunId, kind: EventType, payload: dict[str, object], key: str) -> EventDraft:
    return EventDraft.model_validate(
        {"run_id": run_id, "type": kind, "payload": payload, "dedupe_key": f"{kind.value}:{key}"}
    )
