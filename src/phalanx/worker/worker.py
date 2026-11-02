"""One worker process's agents: claim, run, report, and stop without losing a task.

Stopping has three grades, and each one leaves every task recoverable:

- ``shutdown()`` once (SIGTERM): stop claiming, and let agents in flight finish within the grace
  period. Whoever is still running after that is cancelled, and ``run_task`` releases its lease.
- ``shutdown()`` again: the grace period becomes zero.
- SIGKILL has no handler by design, since none could run. The lease expires, another worker reclaims
  the task at a higher ``lease_version``, and the fence keeps this worker out if it ever comes back.

An agent's unexpected exception stays in that agent. It is logged, reported to the queue as a
retryable failure, and the others carry on. A task that keeps crashing uses up its attempts and goes
to the dead letters, so a poison task costs a few attempts and not the worker.

Events here fail differently from supervisor decisions, on purpose. A supervisor decision comes
before an action, and the audit trail promises that no action runs without one, so its event failure
blocks the action. Blocking is safe because nothing has happened yet. An event here describes queue
state that is already durable in the tasks table. Failing on it would turn a logging outage into a
queue outage and leave a claimed task unworked, while the record it would have added can still be
read from the table. So this event failure is logged and work continues.

A final budget refusal stops this worker's claiming, since every further task would be refused too,
and the signal it writes is how the orchestrator learns to finish the run. Without the signal nobody
would ever finish it, so the worker stops only once the signal has landed. Until then it keeps
claiming: a refused task costs nothing, and the next refusal tries the signal again.

Every worker also reads that signal, beside the run's status, before each claim and again after it.
The orchestrator writes the signal, waits for live leases to end, and fences expired ones before it
reports, so a claim is either one it sees and waits for, or one that reads the signal here and goes
back without running.

A refusal that is only ``BUDGET_HELD`` signals nothing and stops nothing. The money is held by calls
in flight, which settle, or expire and stay charged. So each such refusal is followed by more room
or by a final refusal, and a run cannot go round this forever. A judge refused for budget is the
same refusal: the supervisor marks its deny with the ledger's answer and the agent loop raises that
answer, so it is handed back unpaid like the task's own calls. Only a deny that decided nothing for
any other reason reaches the agent as an undecided action, charged an attempt.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import random
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterator
from dataclasses import dataclass
from typing import Any

from phalanx.agents.loop import MAX_REASON_CHARS, AgentDeps, LoopConfig, run_task
from phalanx.agents.types import BUDGET_REFUSED_KEY_PREFIX, OutcomeStatus, Role, TaskOutcome
from phalanx.core.errors import LeaseLostError, PermanentError, PhalanxError, TransientError
from phalanx.core.types import (
    ClaimedTask,
    EventDraft,
    EventType,
    Frozen,
    RunId,
    RunStatus,
    Task,
    TaskStatus,
    WorkerId,
)
from phalanx.events.interface import EventLog
from phalanx.events.schema import TaskClaimed, TaskDead, TaskReturned, WorkerStarted, WorkerStopped
from phalanx.orchestrator.interface import RunStore

__all__ = ["AgentCrashError", "RoleResolver", "Worker", "WorkerConfig", "WorkerDeps"]

logger = logging.getLogger(__name__)

type RoleResolver = Callable[[Task], Role]
type Sleep = Callable[[float], Awaitable[None]]
type BudgetStop = Callable[[RunId], Awaitable[bool]]

STOP_SHUTDOWN = "shutdown"
STOP_DRAINED = "queue_drained"
STOP_BUDGET = "budget_exhausted"
STOP_CLAIM_FAILED = "claim_failed"
STOP_ABORTED = "aborted"
STOP_RUN_PREFIX = "run_"
REASON_SHUTDOWN = "worker shutdown"


class AgentCrashError(PermanentError):
    """An agent failed in a way nothing expected. Its ``__cause__`` holds the original error."""


@dataclass(frozen=True)
class WorkerConfig:
    """``settle_timeout_s`` bounds each report to the queue or event log made outside an attempt.

    ``stop_when_drained`` is for a queue nobody else adds to. An orchestrator needs it off: a
    drained queue is when the orchestrator enqueues the final chain search, which needs a worker.
    """

    run_id: RunId
    worker_id: WorkerId
    concurrency: int
    poll_interval_s: float
    poll_jitter_s: float
    grace_s: float
    settle_timeout_s: float
    loop: LoopConfig
    stop_when_drained: bool

    def __post_init__(self) -> None:
        if self.concurrency < 1:
            raise ValueError("concurrency must be at least 1")
        if not (math.isfinite(self.poll_interval_s) and self.poll_interval_s > 0):
            raise ValueError("poll_interval_s must be positive and finite")
        if not (math.isfinite(self.poll_jitter_s) and self.poll_jitter_s >= 0):
            raise ValueError("poll_jitter_s cannot be negative")
        if not (math.isfinite(self.grace_s) and self.grace_s >= 0):
            raise ValueError("grace_s cannot be negative")
        if not (math.isfinite(self.settle_timeout_s) and self.settle_timeout_s > 0):
            raise ValueError("settle_timeout_s must be positive and finite")


@dataclass(frozen=True)
class WorkerDeps:
    """``agents.queue`` is the worker's queue too, so a claim and its commit share one store.

    ``budget_stop`` says whether the run has been told to stop for budget.
    """

    agents: AgentDeps
    runs: RunStore
    budget_stop: BudgetStop
    events: EventLog
    roles: RoleResolver
    rng: random.Random
    sleep: Sleep = asyncio.sleep


@dataclass(frozen=True)
class _Stop:
    """Why claiming ended. ``error`` is raised from ``run`` once the agents have settled."""

    reason: str
    error: PhalanxError | None = None


@contextlib.contextmanager
def _typed_crashes() -> Iterator[None]:
    """The one blind catch, at the boundary between agents. Everything leaving it is typed.

    ``TransientError`` passes through, because ``run_task`` documents it as meaning the lease will
    expire by itself. Cancellation, ``KeyboardInterrupt``, and ``SystemExit`` are not ``Exception``.
    """
    try:
        yield
    except TransientError:
        raise
    except Exception as error:
        raise AgentCrashError(_crash_reason(error)) from error


def _crash_reason(error: BaseException) -> str:
    """The first real failure, since a group's own message says only how many it holds."""
    leaf = error
    while isinstance(leaf, BaseExceptionGroup):
        leaf = leaf.exceptions[0]
    return f"crash: {type(leaf).__name__}: {leaf}"[:MAX_REASON_CHARS]


async def _protected(work: Coroutine[Any, Any, None]) -> None:
    """Finish ``work`` however many times this is cancelled, then let the cancellation through.

    Only for work that bounds its own time and contains its own errors, or this could hang.
    """
    finishing = asyncio.ensure_future(work)
    cancelled: asyncio.CancelledError | None = None
    while not finishing.done():
        try:
            await asyncio.shield(finishing)
        except asyncio.CancelledError as error:
            cancelled = error
    if cancelled is not None:
        raise cancelled
    finishing.result()


def _handback_event(claimed: ClaimedTask, status: TaskStatus, reason: str) -> EventDraft | None:
    """What a task's real state says happened to it after this attempt let go.

    A commit whose acknowledgement was lost looks like a lost lease, and an attempt can run out
    while going back, so this reads the outcome from the task. Completed and superseded tasks need
    nothing: the commit logged the first, and the second is folded into a pending search.
    """
    if status is TaskStatus.DEAD:
        return _dead_event(claimed, reason)
    if status in (TaskStatus.PENDING, TaskStatus.LEASED):
        lease = claimed.lease
        payload = TaskReturned(
            task_id=lease.task_id, reason=reason, previous_worker=lease.worker_id
        )
        return _task_event(claimed, EventType.TASK_RETURNED, payload)
    return None


def _dead_event(claimed: ClaimedTask, reason: str) -> EventDraft:
    """Keyed by task alone, as the orchestrator keys it: a task dies once, whoever reports it."""
    task = claimed.lease.task_id
    payload = TaskDead(task_id=task, reason=reason)
    return _task_event(claimed, EventType.TASK_DEAD, payload).model_copy(
        update={"dedupe_key": f"{EventType.TASK_DEAD.value}:{task}"}
    )


def _budget_refused_event(claimed: ClaimedTask, reason: str) -> EventDraft:
    """The task did go back, so a viewer sees a return. The key is what makes it the signal."""
    lease = claimed.lease
    payload = TaskReturned(task_id=lease.task_id, reason=reason, previous_worker=lease.worker_id)
    return _task_event(claimed, EventType.TASK_RETURNED, payload).model_copy(
        update={"dedupe_key": f"{BUDGET_REFUSED_KEY_PREFIX}{lease.task_id}:{lease.lease_version}"}
    )


def _claimed_event(claimed: ClaimedTask) -> EventDraft:
    lease = claimed.lease
    payload = TaskClaimed(
        task_id=lease.task_id,
        task_type=claimed.task.type,
        worker_id=lease.worker_id,
        lease_version=lease.lease_version,
        attempt=claimed.task.attempts,
    )
    return _task_event(claimed, EventType.TASK_CLAIMED, payload)


def _task_event(claimed: ClaimedTask, kind: EventType, payload: Frozen) -> EventDraft:
    """Keyed by task and lease version: one attempt logs once, and a new attempt logs again."""
    lease = claimed.lease
    return EventDraft(
        run_id=lease.run_id,
        type=kind,
        payload=payload.model_dump(mode="json"),
        dedupe_key=f"{kind.value}:{lease.task_id}:{lease.lease_version}",
    )


class Worker:
    """Runs one run's tasks with up to ``concurrency`` agents. Knows nothing about signals."""

    def __init__(self, deps: WorkerDeps, config: WorkerConfig) -> None:
        self._deps = deps
        self._config = config
        self._agents: set[asyncio.Task[None]] = set()
        self._stop = asyncio.Event()
        self._force = asyncio.Event()
        self._slot_changed = asyncio.Event()
        self._budget_refused = asyncio.Event()

    def shutdown(self) -> None:
        """Begin stopping, or if already stopping, end the grace period. Safe from a signal."""
        if self._stop.is_set():
            logger.warning("worker %s: second shutdown, no more grace", self._me())
            self._force.set()
            return
        logger.info(
            "worker %s: shutdown requested, %d agents have %ss",
            self._me(),
            len(self._agents),
            self._config.grace_s,
        )
        self._stop.set()
        self._slot_changed.set()

    async def run(self) -> str:
        """Work until the queue drains, the run ends, or shutdown. Returns why it stopped.

        Raises the typed error if claiming failed permanently, after the agents have settled. Leaves
        no task behind, and every lease it held is finished, released, or expiring.
        """
        await self._emit_worker(EventType.WORKER_STARTED, WorkerStarted(worker_id=self._me()))
        reason = STOP_ABORTED
        try:
            stop = await self._supervise()
            reason = stop.reason
        finally:
            stopped = WorkerStopped(worker_id=self._me(), reason=reason)
            await _protected(self._emit_worker(EventType.WORKER_STOPPED, stopped))
        if stop.error is not None:
            raise stop.error
        return stop.reason

    def _me(self) -> WorkerId:
        return self._config.worker_id

    async def _supervise(self) -> _Stop:
        """``asyncio.wait``, not ``await``, because a cancelled child must not read as our own."""
        async with asyncio.TaskGroup() as group:
            claiming = group.create_task(self._claim_loop(group))
            guard = group.create_task(self._enforce_grace(claiming))
            await asyncio.wait((claiming,))
            while self._agents:
                await asyncio.wait(tuple(self._agents))
            guard.cancel()
        return _Stop(STOP_SHUTDOWN) if claiming.cancelled() else claiming.result()

    async def _enforce_grace(self, claiming: asyncio.Task[_Stop]) -> None:
        """After the grace period, cancel what is left. A claim in flight goes too: it can only be
        waiting on a slow database, and if it lands anyway its lease expires like a killed worker's.
        """
        await self._stop.wait()
        await self._sleep_unless(self._config.grace_s, self._force)
        claiming.cancel()
        for agent in tuple(self._agents):
            agent.cancel()

    # Claiming
    async def _claim_loop(self, group: asyncio.TaskGroup) -> _Stop:
        """One claim at a time, only with a slot free, so the concurrency limit cannot be passed."""
        while True:
            await self._slot_free()
            if self._stop.is_set():
                return _Stop(STOP_SHUTDOWN)
            try:
                step = await self._claim_once()
            except TransientError as error:
                logger.warning("worker %s: claiming failed, will retry: %s", self._me(), error)
                await self._pause()
                continue
            except PhalanxError as error:
                logger.exception("worker %s: cannot claim, stopping", self._me())
                self.shutdown()
                return _Stop(STOP_CLAIM_FAILED, error)
            if isinstance(step, _Stop):
                return step
            if step is None:
                await self._pause()
            elif self._stop.is_set():
                await _protected(self._hand_back(step))
                return _Stop(STOP_SHUTDOWN)
            else:
                self._start_agent(group, step)

    async def _claim_once(self) -> ClaimedTask | _Stop | None:
        """A claim, a reason to stop, or None to poll again.

        None from ``claim`` does not mean no work: every eligible row may be locked by another
        claimer, or a lease may not have expired yet. Only ``drained`` means no agent can add more,
        since a commit writes follow-ups with the completion that would have made the queue drained.
        """
        if self._budget_refused.is_set():
            return _Stop(STOP_BUDGET)
        told = await self._told_to_stop()
        if told is not None:
            return told
        queue = self._deps.agents.queue
        claimed = await queue.claim(
            self._config.run_id, self._me(), lease_duration_s=self._config.loop.lease_duration_s
        )
        if claimed is not None:
            return await self._confirmed(claimed)
        stats = await queue.stats(self._config.run_id)
        return _Stop(STOP_DRAINED) if stats.drained and self._config.stop_when_drained else None

    async def _told_to_stop(self) -> _Stop | None:
        run = await self._deps.runs.get(self._config.run_id)
        if run.status is not RunStatus.RUNNING:
            return _Stop(f"{STOP_RUN_PREFIX}{run.status.value}")
        return _Stop(STOP_BUDGET) if await self._deps.budget_stop(self._config.run_id) else None

    async def _confirmed(self, claimed: ClaimedTask) -> ClaimedTask | _Stop:
        """The second half of the stop handshake: see the module docstring. A claim that cannot be
        confirmed goes back too, so it costs no attempt and does not wait out its lease. The same
        goes for cancellation: nothing ran, and a last attempt must not die for waiting it out.
        """
        try:
            told = await self._told_to_stop()
        except (PhalanxError, asyncio.CancelledError):
            await _protected(self._hand_back(claimed))
            raise
        if told is None:
            return claimed
        await _protected(self._hand_back(claimed))
        return told

    async def _slot_free(self) -> None:
        while len(self._agents) >= self._config.concurrency and not self._stop.is_set():
            self._slot_changed.clear()
            await self._slot_changed.wait()

    async def _pause(self) -> None:
        """Jitter keeps idle workers from polling in step."""
        jitter = self._deps.rng.uniform(0.0, self._config.poll_jitter_s)
        await self._sleep_unless(self._config.poll_interval_s + jitter, self._stop)

    async def _sleep_unless(self, delay_s: float, event: asyncio.Event) -> None:
        sleeping = asyncio.ensure_future(self._deps.sleep(delay_s))
        waiting = asyncio.ensure_future(event.wait())
        try:
            await asyncio.wait((sleeping, waiting), return_when=asyncio.FIRST_COMPLETED)
        finally:
            sleeping.cancel()
            waiting.cancel()
            await asyncio.gather(sleeping, waiting, return_exceptions=True)

    def _start_agent(self, group: asyncio.TaskGroup, claimed: ClaimedTask) -> None:
        """Called with no await since checking for shutdown, so ``_enforce_grace`` cannot run first.

        A task cancelled before its first step never enters its coroutine and could not release. Its
        first step is already queued when any later shutdown could wake the guard, so it runs first.
        """
        agent = group.create_task(self._agent(claimed))
        self._agents.add(agent)
        agent.add_done_callback(self._agent_done)

    def _agent_done(self, agent: asyncio.Task[None]) -> None:
        self._agents.discard(agent)
        self._slot_changed.set()

    # One agent
    async def _agent(self, claimed: ClaimedTask) -> None:
        """The wall around one task. Only cancellation or a process-ending exception leaves it."""
        try:
            await self._attempt(claimed)
        except asyncio.CancelledError:
            await _protected(self._hand_back(claimed))
            raise
        except TransientError as error:
            logger.warning("task %s: result not recorded: %s", claimed.lease.task_id, error)
        except AgentCrashError as crash:
            self._log_crash(claimed)
            await _protected(self._record_crash(claimed, crash))

    async def _attempt(self, claimed: ClaimedTask) -> None:
        await self._emit(_claimed_event(claimed))
        with _typed_crashes():
            role = self._deps.roles(claimed.task)
            outcome = await run_task(self._deps.agents, claimed, role, config=self._config.loop)
            await self._publish(claimed, outcome)

    async def _publish(self, claimed: ClaimedTask, outcome: TaskOutcome) -> None:
        """A commit logged its own events in its own transaction, so it adds nothing here."""
        reason = outcome.reason or outcome.status.value
        match outcome.status:
            case OutcomeStatus.COMMITTED:
                return
            case OutcomeStatus.DEAD_LETTERED | OutcomeStatus.REFUSED:
                await self._emit(_dead_event(claimed, reason))
            case OutcomeStatus.RETRY | OutcomeStatus.LEASE_LOST | OutcomeStatus.BUDGET_HELD:
                await self._report_handback(claimed, reason)
            case OutcomeStatus.BUDGET_EXHAUSTED:
                await self._signal_budget_refused(claimed, reason)

    async def _signal_budget_refused(self, claimed: ClaimedTask, reason: str) -> None:
        async with self._contained(f"signalling budget refusal on {claimed.lease.task_id}"):
            await self._deps.events.append(_budget_refused_event(claimed, reason))
            self._budget_refused.set()

    def _log_crash(self, claimed: ClaimedTask) -> None:
        lease = claimed.lease
        logger.exception(
            "agent crashed: run=%s task=%s type=%s worker=%s lease_version=%d attempt=%d/%d",
            lease.run_id,
            lease.task_id,
            claimed.task.type.value,
            lease.worker_id,
            lease.lease_version,
            claimed.task.attempts,
            claimed.task.max_attempts,
        )

    async def _record_crash(self, claimed: ClaimedTask, crash: AgentCrashError) -> None:
        """Retryable, so the attempt limit decides: a repeat offender reaches the dead letters."""
        reason = str(crash)
        async with self._contained(f"recording crash of {claimed.lease.task_id}"):
            try:
                await self._deps.agents.queue.fail(
                    claimed.lease,
                    error=reason,
                    retry_delay_s=self._config.loop.retry_delay_s,
                    retryable=True,
                )
            except LeaseLostError:
                logger.info("task %s moved on before its crash was recorded", claimed.lease.task_id)
                return
            await self._append_handback(claimed, reason)

    async def _hand_back(self, claimed: ClaimedTask) -> None:
        """Give an unfinished task back. ``run_task`` may have released it: then this is fenced."""
        async with self._contained(f"handing back {claimed.lease.task_id}"):
            with contextlib.suppress(LeaseLostError):
                await self._deps.agents.queue.release(claimed.lease)
            await self._append_handback(claimed, REASON_SHUTDOWN)

    async def _report_handback(self, claimed: ClaimedTask, reason: str) -> None:
        async with self._contained(f"reporting {claimed.lease.task_id}"):
            await self._append_handback(claimed, reason)

    async def _append_handback(self, claimed: ClaimedTask, reason: str) -> None:
        task = await self._deps.agents.queue.get(claimed.lease.task_id)
        draft = _handback_event(claimed, task.status, reason)
        if draft is not None:
            await self._deps.events.append(draft)

    # Events and containment
    async def _emit(self, draft: EventDraft) -> None:
        async with self._contained(f"appending {draft.type.value}"):
            await self._deps.events.append(draft)

    async def _emit_worker(self, kind: EventType, payload: Frozen) -> None:
        """One start and one stop per worker ID, however many times an append is retried."""
        draft = EventDraft(
            run_id=self._config.run_id,
            type=kind,
            payload=payload.model_dump(mode="json"),
            dedupe_key=f"{kind.value}:{self._me()}",
        )
        await self._emit(draft)

    @contextlib.asynccontextmanager
    async def _contained(self, what: str) -> AsyncIterator[None]:
        """Bound a report and keep its failure here. The queue's state does not depend on it, and
        anything it leaves undone is settled by the lease expiring. See the module docstring.
        """
        try:
            async with asyncio.timeout(self._config.settle_timeout_s):
                with _typed_crashes():
                    yield
        except (PhalanxError, TimeoutError) as error:
            logger.error("worker %s: failed %s: %r", self._me(), what, error)  # noqa: TRY400 - typed
