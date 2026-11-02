"""Starts scripted demo runs as real subprocesses, kills their workers on request, and reaps them.

Exists only when the API was started with ``--enable-chaos``. The children get a clean environment
holding no API keys, so a run started here cannot reach a model provider even by mistake.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import re
import signal
import sys
import uuid
from collections.abc import Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from phalanx.api.catalog import RunCatalog, worker_pid
from phalanx.api.envelope import HTTP_CONFLICT, HTTP_INTERNAL, HTTP_NOT_FOUND, ApiError
from phalanx.api.processes import Child, ChildRegistry, ChildRole
from phalanx.core.errors import NotFoundError, PhalanxError
from phalanx.core.types import EventDraft, EventType, RunId, WorkerId
from phalanx.events.interface import EventLog
from phalanx.events.schema import ChaosInjected, WorkerStopped

logger = logging.getLogger("phalanx.api.launcher")

CHAOS_KIND_KILL_WORKER = "kill_worker"
STOP_REASON_KILLED = "killed"
_KILL_TARGET = "worker pid={}"
_KILL_TARGET_PATTERN = re.compile(r"worker pid=(\d+)")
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
    """``held_a_task`` is ``None`` on a replay, since only the first attempt could see that."""

    run_id: RunId
    pid: int
    held_a_task: bool | None
    workers_left: int
    request_id: str
    replayed: bool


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
        child: Child | None = None
        try:
            child = await self._registry.record(run_id, role, process, process.pid)
        finally:
            if child is None:  # Unrecorded means unreachable by any later stop, so it ends here.
                with contextlib.suppress(ProcessLookupError):
                    process.kill()
        return child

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
        """Returns once every child is started. Any failure takes back the ones already running."""
        async with self._lock:
            active = {child.run_id for child in self._registry.running()}
            if len(active) >= self._spec.max_active_runs:
                raise ApiError(HTTP_CONFLICT, "too_many_runs", "Too many runs are in progress.")
            run_id = RunId(f"run-{uuid.uuid4().hex}")
            await self._start_or_take_back(run_id, workers)
        self._in_background(self._watch(run_id))
        return run_id

    async def _start_or_take_back(self, run_id: RunId, workers: int) -> None:
        """In a ``finally``, because a child left here has no watcher and holds a run's place.

        That covers cancellation and failures nobody predicted, which pass through unchanged.
        """
        started = False
        try:
            await self._start_children(run_id, workers)
            started = True
        except (ApiError, PhalanxError, TimeoutError, OSError) as error:
            logger.warning("run %s failed to start: %s", run_id, error)
            raise ApiError(HTTP_INTERNAL, "run_start_failed", "The run failed to start.") from error
        finally:
            if not started:
                await self._take_back(run_id)

    async def _take_back(self, run_id: RunId) -> None:
        """Its own task, so that a second cancellation cannot stop it halfway."""
        children = self._registry.running_of_any_role(run_id)
        await asyncio.shield(self._in_background(self._stop(children)))

    def _in_background(self, work: Coroutine[Any, Any, None]) -> asyncio.Task[None]:
        task = asyncio.create_task(work)
        self._watchers.add(task)
        task.add_done_callback(self._watchers.discard)
        return task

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

    async def _live_workers_of(self, run_id: RunId) -> list[Child]:
        candidates = self._registry.running_of_run(run_id, ChildRole.WORKER)
        return [child for child in candidates if await self._registry.is_same_process(child)]

    async def _choose_victim(self, run_id: RunId) -> tuple[Child, bool]:
        """A worker holding a task if there is one, since killing an idle worker shows nothing.

        Refuses the last worker: with none left the orchestrator would wait out its deadline.
        """
        live = await self._live_workers_of(run_id)
        if not live:
            raise ApiError(
                HTTP_NOT_FOUND, "no_worker", "This API has no running worker for that run."
            )
        self._refuse_the_last(live)
        async with asyncio.timeout(self._spec.event_timeout_s):
            holders = await self._catalog.lease_holders(run_id)
        victim = next((child for child in live if child.pid in holders), live[0])
        return victim, victim.pid in holders

    @staticmethod
    def _refuse_the_last(live: Sequence[Child]) -> None:
        if len(live) <= 1:
            raise ApiError(HTTP_CONFLICT, "last_worker", "Refusing to kill the last worker.")

    async def kill_worker(self, run_id: RunId, request_id: str) -> KillReport:
        """Log ``CHAOS_INJECTED``, signal, then log ``WORKER_STOPPED``. Safe to retry by request ID.

        The order has a cost, stated plainly: a crash, or a worker exiting by itself, between the
        event and the signal leaves a record of a kill that did not land. So ``CHAOS_INJECTED``
        means a kill was attempted, and only ``WORKER_STOPPED`` means a worker died, which is how
        the UI reads them. That direction is the safer one. The other order can lose a real kill
        with no record, so that a run's recovery has no visible cause, and it gives a retry nothing
        to find, so the retry kills a second worker. A false record costs a line in a log, and a
        retry with the same ID finishes it on the worker it names.
        """
        async with self._lock:
            key = _injected_key(request_id)
            async with asyncio.timeout(self._spec.event_timeout_s):
                recorded = await self._catalog.recorded_chaos_target(run_id, key)
            if recorded is None:
                return await self._first_kill(run_id, request_id)
            return await self._resume_kill(run_id, request_id, recorded)

    async def _first_kill(self, run_id: RunId, request_id: str) -> KillReport:
        victim, held_a_task = await self._choose_victim(run_id)
        injected = ChaosInjected(
            kind=CHAOS_KIND_KILL_WORKER, target=_KILL_TARGET.format(victim.pid)
        )
        payload = injected.model_dump(mode="json")
        draft = _draft(run_id, EventType.CHAOS_INJECTED, payload, _request_key(request_id))
        # If this raises, nothing was signaled. A timeout may still have committed: then the retry
        # finds the record and finishes the kill on the same worker.
        async with asyncio.timeout(self._spec.event_timeout_s):
            await self._events.append(draft)
        await self._land_kill(victim)
        return self._report(run_id, request_id, victim.pid, held_a_task, replayed=False)

    async def _resume_kill(self, run_id: RunId, request_id: str, target: str) -> KillReport:
        """Only ever the worker the record names. An API restarted since then does not know it,
        and says nothing about it: it died with that API, since children watch their parent.
        """
        matched = _KILL_TARGET_PATTERN.fullmatch(target)
        if matched is None:
            raise ApiError(HTTP_INTERNAL, "kill_record_unreadable", "That kill cannot be resumed.")
        pid = int(matched.group(1))
        workers = self._registry.of_run(run_id, ChildRole.WORKER)
        victim = next((child for child in workers if child.pid == pid), None)
        if victim is not None:
            await self._land_kill(victim)
        return self._report(run_id, request_id, pid, None, replayed=True)

    async def _land_kill(self, victim: Child) -> None:
        """Idempotent: a worker already dead by SIGKILL is not signaled, and the event has a key."""
        if victim.process.returncode is None:
            self._signal_unless_last(victim, await self._registry.is_same_process(victim))
        async with asyncio.timeout(self._spec.event_timeout_s):
            code = await victim.process.wait()
        if code != -signal.SIGKILL:
            raise ApiError(HTTP_CONFLICT, "worker_gone", "That worker has already exited.")
        await self._announce_stopped(victim)

    def _signal_unless_last(self, victim: Child, same_process: bool) -> None:
        """Synchronous on purpose: no await separates the final count from the signal.

        The count taken when the kill began is stale after the database round trips, and another
        request or the worker itself may have ended the other worker since. A worker dying on its
        own after this check cannot be prevented, and the run's deadline bounds the stall.
        A refusal leaves ``CHAOS_INJECTED`` without ``WORKER_STOPPED``: an attempt, not a death.
        """
        if not same_process or victim.process.returncode is not None:
            raise ApiError(HTTP_CONFLICT, "worker_gone", "That worker has already exited.")
        if len(self._registry.running_of_run(victim.run_id, ChildRole.WORKER)) <= 1:
            logger.warning(
                "refused to kill pid %d of run %s: it is the last worker; the recorded attempt "
                "was not carried out",
                victim.pid,
                victim.run_id,
            )
            self._refuse_the_last([victim])
        try:
            victim.process.send_signal(signal.SIGKILL)
        except ProcessLookupError as error:  # it exited between the check and the signal
            raise ApiError(
                HTTP_CONFLICT, "worker_gone", "That worker has already exited."
            ) from error

    async def _announce_stopped(self, victim: Child) -> None:
        """SIGKILL gives a worker no chance to log its own stop, so the killer logs it."""
        run_id = victim.run_id
        async with asyncio.timeout(self._spec.event_timeout_s):
            known = await self._catalog.worker_ids(run_id)
            for worker_id in _with_pid(known, victim.pid):
                stopped = WorkerStopped(worker_id=worker_id, reason=STOP_REASON_KILLED)
                await self._events.append(
                    _draft(
                        run_id,
                        EventType.WORKER_STOPPED,
                        stopped.model_dump(mode="json"),
                        _incarnation_key(victim, worker_id),
                    )
                )

    def _report(
        self, run_id: RunId, request_id: str, pid: int, held: bool | None, *, replayed: bool
    ) -> KillReport:
        return KillReport(
            run_id=run_id,
            pid=pid,
            held_a_task=held,
            workers_left=self.live_workers(run_id),
            request_id=request_id,
            replayed=replayed,
        )


def _request_key(request_id: str) -> str:
    return f"kill:{request_id}"


def _incarnation_key(victim: Child, worker_id: WorkerId) -> str:
    """Independent of the request: any retry of any request to kill this process is one death."""
    return f"stopped:{victim.pid}:{victim.started}:{worker_id}"


def _injected_key(request_id: str) -> str:
    return f"{EventType.CHAOS_INJECTED.value}:{_request_key(request_id)}"


def _with_pid(worker_ids: Sequence[WorkerId], pid: int) -> tuple[WorkerId, ...]:
    return tuple(worker_id for worker_id in worker_ids if worker_pid(worker_id) == pid)


def _draft(run_id: RunId, kind: EventType, payload: dict[str, object], key: str) -> EventDraft:
    return EventDraft.model_validate(
        {"run_id": run_id, "type": kind, "payload": payload, "dedupe_key": f"{kind.value}:{key}"}
    )
