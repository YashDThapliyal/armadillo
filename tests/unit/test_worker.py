"""The worker on in-memory stores, the real ``run_task``, and a model tests hold at a gate.

No test sleeps to synchronize. Agents report arrival through events, and the only sleep the worker
sees is one the test controls.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic import BaseModel

from phalanx.agents.loop import AgentDeps, LoopConfig
from phalanx.agents.roles import ChainerRole, ReconRole, SpecialistRole, ValidatorRole
from phalanx.agents.types import (
    BUDGET_REFUSED_KEY_PREFIX,
    CommitContext,
    CommitPlan,
    TaskContext,
)
from phalanx.config import Settings
from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    MalformedModelOutputError,
    ModelServerError,
    PermanentError,
    PhalanxError,
)
from phalanx.core.ids import task_id
from phalanx.core.types import (
    Capability,
    ChainId,
    ChainSearchPayload,
    ClaimedTask,
    Event,
    EventDraft,
    EventType,
    ProbePayload,
    ReconPayload,
    Run,
    RunId,
    RunStatus,
    Task,
    TaskDraft,
    TaskStatus,
    TaskType,
    ValidatePayload,
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.evidence.memory import MemoryEvidenceStore
from phalanx.graph.memory import MemoryGraphStore
from phalanx.llm.budget import BudgetHeldError
from phalanx.llm.client import ModelRefusedError
from phalanx.llm.interface import ModelRequest, ModelResponse, ModelRole, Provider, Usage
from phalanx.llm.router import RoutingConfig, load_routing_config
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.supervisor.memory import MemoryExecutionLog
from phalanx.uow.memory import MemoryState, MemoryUnitOfWork
from phalanx.worker import __main__ as cli
from phalanx.worker.wiring import (
    WiringError,
    WorkerMode,
    build_role_resolver,
    check_run,
    new_worker_id,
    require_chains_fit,
    require_real_mode,
)
from phalanx.worker.worker import (
    STOP_ABORTED,
    STOP_BUDGET,
    STOP_CLAIM_FAILED,
    STOP_DRAINED,
    STOP_SHUTDOWN,
    Worker,
    WorkerConfig,
    WorkerDeps,
    _protected,
)

RUN = RunId("run-a")
ME = WorkerId("worker-1")
OTHER = WorkerId("worker-2")
DEADLINE_S = 5.0
MAX_ATTEMPTS = 3
POLL_S = 0.5
JITTER_S = 0.25
GRACE_S = 777.0
LEASE_S = 60.0
ROUTING = Path(__file__).resolve().parents[2] / "config" / "routing.yaml"
GLM_ONLY_ROUTING = Path(__file__).resolve().parents[2] / "config" / "eval" / "glm_only.yaml"
LOOP = LoopConfig(
    max_steps=2,
    max_finding_reprompts=0,
    lease_duration_s=LEASE_S,
    heartbeat_interval_s=20.0,
    retry_delay_s=0.0,
    release_timeout_s=5.0,
    step_event_timeout_s=5.0,
    max_attempts=MAX_ATTEMPTS,
)


class ManualClock:
    def __init__(self) -> None:
        self._now = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


@dataclass
class GatedModel:
    """Answers "nothing found", holding any zone in ``held`` until the test lets it through."""

    held: set[str] = field(default_factory=set)
    errors: dict[str, Exception] = field(default_factory=dict)
    in_flight: int = 0
    peak: int = 0
    calls: list[str] = field(default_factory=list)
    _arrived: dict[str, asyncio.Event] = field(default_factory=dict)
    _open: dict[str, asyncio.Event] = field(default_factory=dict)

    def _event(self, table: dict[str, asyncio.Event], zone: str) -> asyncio.Event:
        return table.setdefault(zone, asyncio.Event())

    async def arrived(self, zone: str) -> None:
        await self._event(self._arrived, zone).wait()

    def let_through(self, zone: str) -> None:
        self._event(self._open, zone).set()

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        zone = request.script_key
        self.calls.append(zone)
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        try:
            self._event(self._arrived, zone).set()
            if zone in self.held:
                await self._event(self._open, zone).wait()
            if zone in self.errors:
                raise self.errors[zone]
            return ModelResponse(
                output=schema.model_validate({"findings": []}),
                usage=Usage(),
                provider=Provider.SCRIPTED,
                model="gated",
            )
        finally:
            self.in_flight -= 1


@dataclass(frozen=True)
class ZoneRole:
    """Crashes in its pure hook for any zone in ``crash_on``, as a bug in a role would."""

    crash_on: frozenset[str] = frozenset()
    model_role: ModelRole = ModelRole.RECON
    system_prompt: str = "test"
    max_output_tokens: int = 16

    def script_key(self, task: Task) -> str:
        assert isinstance(task.payload, ReconPayload)
        return task.payload.zone

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        return ()

    def render_first_message(self, context: TaskContext) -> str:
        return "go"

    def build_commit(self, context: CommitContext) -> CommitPlan:
        if self.script_key(context.context.task) in self.crash_on:
            raise RuntimeError("bug in role")
        return CommitPlan()


class ScriptedQueue(MemoryTaskQueue):
    """The real fake, plus failures a test queues up and a hook that runs during a claim."""

    def __init__(self, state: MemoryState) -> None:
        super().__init__(state)
        self.claim_errors: list[PhalanxError] = []
        self.fail_error: PhalanxError | None = None
        self.during_claim: Callable[[], None] = lambda: None

    async def claim(self, run_id: RunId, worker_id: WorkerId, *, lease_duration_s: float) -> Any:
        if self.claim_errors:
            raise self.claim_errors.pop(0)
        claimed = await super().claim(run_id, worker_id, lease_duration_s=lease_duration_s)
        self.during_claim()
        return claimed

    async def fail(self, lease: Any, *, error: str, retry_delay_s: float, retryable: bool) -> None:
        if self.fail_error is not None:
            raise self.fail_error
        await super().fail(lease, error=error, retry_delay_s=retry_delay_s, retryable=retryable)


class ControlledSleep:
    """Polls return at once, heartbeats wait to be cancelled, and grace ends when a test says."""

    def __init__(self) -> None:
        self.polls: list[float] = []
        self.on_poll: Callable[[], None] = lambda: None
        self.grace_over = asyncio.Event()

    async def __call__(self, delay_s: float) -> None:
        if delay_s == GRACE_S:
            await self.grace_over.wait()
            return
        self.polls.append(delay_s)
        self.on_poll()
        await asyncio.sleep(0)


async def heartbeats_wait(delay_s: float) -> None:
    """A heartbeat waits to be cancelled. Anything else an agent waits for ends at once."""
    if delay_s == LOOP.heartbeat_interval_s:
        await asyncio.Event().wait()
    await asyncio.sleep(0)


class Rig:
    def __init__(
        self,
        *,
        concurrency: int = 4,
        crash_on: frozenset[str] = frozenset(),
        events: Any = None,
        roles: Callable[[Task], Any] | None = None,
        stop_when_drained: bool = True,
        settle_timeout_s: float = DEADLINE_S,
    ) -> None:
        self.clock = ManualClock()
        self.state = MemoryState(clock=self.clock)
        self.queue = ScriptedQueue(self.state)
        self.runs = MemoryRunStore(self.state)
        self.model = GatedModel()
        self.sleep = ControlledSleep()
        self.log = events(self.state) if events else MemoryEventLog(self.state)
        self.stop_answers: list[bool | Exception] = []
        self.hold_budget_read: int | None = None
        self.budget_read_held = asyncio.Event()
        self._budget_reads = 0
        role = ZoneRole(crash_on=crash_on)
        self.worker = Worker(
            WorkerDeps(
                agents=AgentDeps(
                    model=self.model,
                    gate=SimpleNamespace(),  # type: ignore[arg-type]
                    graph=MemoryGraphStore(self.state),
                    evidence=MemoryEvidenceStore(self.state),
                    queue=self.queue,
                    uow=MemoryUnitOfWork(self.state),
                    executions=MemoryExecutionLog(self.state),
                    events=self.log,
                    sleep=heartbeats_wait,
                ),
                runs=self.runs,
                budget_stop=self.budget_stop,
                events=self.log,
                roles=roles or (lambda _: role),
                rng=random.Random(0),  # noqa: S311 - jitter, not security
                sleep=self.sleep,
            ),
            WorkerConfig(
                run_id=RUN,
                worker_id=ME,
                concurrency=concurrency,
                poll_interval_s=POLL_S,
                poll_jitter_s=JITTER_S,
                grace_s=GRACE_S,
                settle_timeout_s=settle_timeout_s,
                loop=LOOP,
                stop_when_drained=stop_when_drained,
            ),
        )

    async def seed(self, *zones: str) -> None:
        await self.runs.create(Run(id=RUN, scenario="acme", seed=7, budget_usd=1.0))
        for zone in zones:
            await self.queue.enqueue(_recon(zone), max_attempts=MAX_ATTEMPTS)

    def task(self, zone: str) -> Task:
        return self.state.tasks[_recon(zone).id]

    def events(self, kind: EventType) -> list[Event]:
        return [event for event in self.state.events if event.type is kind]

    def start(self) -> asyncio.Task[str]:
        return asyncio.create_task(self.worker.run())

    async def budget_stop(self, run_id: RunId) -> bool:
        """Answers from a list, one per read, and then says no signal has landed."""
        self._budget_reads += 1
        if self._budget_reads == self.hold_budget_read:
            self.budget_read_held.set()
            await asyncio.Event().wait()
        answer = self.stop_answers.pop(0) if self.stop_answers else False
        if isinstance(answer, Exception):
            raise answer
        return answer


def _recon(zone: str) -> TaskDraft:
    return TaskDraft(
        id=task_id(RUN, TaskType.RECON, zone),
        run_id=RUN,
        type=TaskType.RECON,
        payload=ReconPayload(zone=zone),
    )


async def within[T](work: Awaitable[T]) -> T:
    async with asyncio.timeout(DEADLINE_S):
        return await work


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(DEADLINE_S):
        while not condition():  # noqa: ASYNC110 - polling state a test does not own
            await asyncio.sleep(0)


class TestRunningTasks:
    async def test_works_every_task_then_stops_when_drained(self) -> None:
        rig = Rig()
        await rig.seed("a", "b", "c")
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert {rig.task(z).status for z in "abc"} == {TaskStatus.COMPLETED}
        assert not asyncio.all_tasks() - {asyncio.current_task()}

    async def test_logs_start_claim_and_stop(self) -> None:
        rig = Rig()
        await rig.seed("a")
        await within(rig.worker.run())
        (claimed,) = rig.events(EventType.TASK_CLAIMED)
        assert claimed.payload["worker_id"] == ME
        assert claimed.payload["lease_version"] == 1
        assert claimed.payload["attempt"] == 1
        assert [e.payload["worker_id"] for e in rig.events(EventType.WORKER_STARTED)] == [ME]
        (stopped,) = rig.events(EventType.WORKER_STOPPED)
        assert stopped.payload["reason"] == STOP_DRAINED

    @pytest.mark.parametrize(("limit", "tasks"), [(1, 4), (3, 9)])
    async def test_never_passes_the_concurrency_limit(self, limit: int, tasks: int) -> None:
        rig = Rig(concurrency=limit)
        zones = [f"z{i}" for i in range(tasks)]
        rig.model.held = set(zones)
        await rig.seed(*zones)
        running = rig.start()
        await until(lambda: rig.model.in_flight == limit)
        for _ in range(100):  # a worker able to pass the limit gets every chance to here
            await asyncio.sleep(0)
        assert rig.model.in_flight == limit
        for zone in zones:
            rig.model.let_through(zone)
        assert await within(running) == STOP_DRAINED
        assert rig.model.peak == limit
        assert len(rig.events(EventType.TASK_CLAIMED)) == tasks


class TestPolling:
    async def test_none_with_a_row_held_elsewhere_is_not_the_end(self) -> None:
        """The other worker's lease hides the only task until it expires, then this one takes it."""
        rig = Rig()
        await rig.seed("a")
        assert await rig.queue.claim(RUN, OTHER, lease_duration_s=LEASE_S) is not None

        def expire_after_some_polls() -> None:
            if len(rig.sleep.polls) == 3:
                rig.clock.advance(LEASE_S + 1)

        rig.sleep.on_poll = expire_after_some_polls
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("a").status is TaskStatus.COMPLETED
        assert rig.task("a").lease_version == 2

    async def test_polls_are_jittered_within_their_bounds(self) -> None:
        rig = Rig()
        await rig.seed("a")
        await rig.queue.claim(RUN, OTHER, lease_duration_s=LEASE_S)

        def stop_after_some_polls() -> None:
            if len(rig.sleep.polls) == 5:
                rig.worker.shutdown()

        rig.sleep.on_poll = stop_after_some_polls
        await within(rig.worker.run())
        assert all(POLL_S <= delay <= POLL_S + JITTER_S for delay in rig.sleep.polls)
        assert len(set(rig.sleep.polls)) > 1

    async def test_a_transient_claim_failure_is_retried(self) -> None:
        rig = Rig()
        await rig.seed("a")
        rig.queue.claim_errors = [
            DatabaseUnavailableError("blip"),
            DatabaseUnavailableError("blip"),
        ]
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("a").status is TaskStatus.COMPLETED
        assert len(rig.sleep.polls) >= 2  # one per failure, then any while the task was in flight

    async def test_a_permanent_claim_failure_settles_agents_then_raises(self) -> None:
        rig = Rig()
        rig.model.held = {"a"}
        await rig.seed("a")
        running = rig.start()
        await within(rig.model.arrived("a"))
        rig.queue.claim_errors = [PermanentError("schema is wrong")]
        await until(lambda: not rig.queue.claim_errors)
        assert not running.done()
        rig.model.let_through("a")
        with pytest.raises(PermanentError, match="schema is wrong"):
            await within(running)
        assert rig.task("a").status is TaskStatus.COMPLETED
        (stopped,) = rig.events(EventType.WORKER_STOPPED)
        assert stopped.payload["reason"] == STOP_CLAIM_FAILED


class TestStopsWithTheRun:
    async def test_stops_claiming_once_the_run_is_over(self) -> None:
        rig = Rig(concurrency=1)
        rig.model.held = {"a"}
        await rig.seed("a", "b")
        running = rig.start()
        await within(rig.model.arrived("a"))
        await rig.runs.finish(RUN, RunStatus.BUDGET_EXHAUSTED)
        rig.model.let_through("a")
        assert await within(running) == "run_budget_exhausted"
        assert rig.task("a").status is TaskStatus.COMPLETED
        assert rig.task("b").status is TaskStatus.PENDING
        assert rig.task("b").attempts == 0


class TestBudgetStopSignal:
    """The orchestrator's half of the handshake is that it reads leases after writing the signal.

    This half is reading the signal after claiming. So either the orchestrator sees the lease and
    waits, or the worker sees the signal and never starts the agent.
    """

    async def test_a_signal_that_has_landed_stops_claiming(self) -> None:
        rig = Rig()
        await rig.seed("a")
        rig.stop_answers = [True]
        assert await within(rig.worker.run()) == STOP_BUDGET
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0

    async def test_a_signal_landing_during_the_claim_hands_the_task_back_unrun(self) -> None:
        rig = Rig()
        await rig.seed("a")
        rig.stop_answers = [False, True]
        assert await within(rig.worker.run()) == STOP_BUDGET
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0
        assert rig.model.calls == []

    async def test_the_run_finishing_during_the_claim_hands_the_task_back_unrun(self) -> None:
        rig = Rig()
        await rig.seed("a")
        real_claim = rig.queue.claim

        async def claim_then_finish(*args: Any, **kwargs: Any) -> ClaimedTask | None:
            claimed = await real_claim(*args, **kwargs)
            await rig.runs.finish(RUN, RunStatus.BUDGET_EXHAUSTED)
            return claimed

        rig.queue.claim = claim_then_finish  # type: ignore[method-assign]
        assert await within(rig.worker.run()) == "run_budget_exhausted"
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0
        assert rig.model.calls == []

    async def test_a_claim_it_cannot_confirm_goes_back_rather_than_waiting_out_its_lease(
        self,
    ) -> None:
        rig = Rig()
        await rig.seed("a")
        rig.stop_answers = [False, DatabaseUnavailableError("down"), True]
        assert await within(rig.worker.run()) == STOP_BUDGET
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0
        assert rig.model.calls == []


class TestProtected:
    async def test_work_finishes_through_repeated_cancellation_and_then_it_arrives(self) -> None:
        may_end = asyncio.Event()
        finished: list[bool] = []

        async def work() -> None:
            await may_end.wait()
            finished.append(True)

        guarding = asyncio.create_task(_protected(work()))
        for _ in range(3):
            await asyncio.sleep(0)
            guarding.cancel()
        await asyncio.sleep(0)
        assert not guarding.done()
        may_end.set()
        with pytest.raises(asyncio.CancelledError):
            await within(guarding)
        assert finished == [True]

    async def test_uncancelled_work_just_finishes(self) -> None:
        async def work() -> None:
            return None

        await within(_protected(work()))


class TestCancelledWhileConfirming:
    """A claim lands, then shutdown cancels the worker while it reads the run back."""

    @staticmethod
    def confirming(rig: Rig) -> tuple[asyncio.Task[str], asyncio.Event]:
        """Holds the second budget read, the one after the claim, until it is cancelled."""
        rig.hold_budget_read = 2
        return rig.start(), rig.budget_read_held

    async def test_a_task_on_its_last_attempt_goes_back_unspent_and_never_dies(self) -> None:
        rig = Rig()
        await rig.runs.create(Run(id=RUN, scenario="acme", seed=7, budget_usd=1.0))
        await rig.queue.enqueue(_recon("last"), max_attempts=1)
        running, reached = self.confirming(rig)
        await within(reached.wait())

        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await within(running)

        assert rig.task("last").status is TaskStatus.PENDING
        assert rig.task("last").attempts == 0
        assert rig.task("last").lease_owner is None
        assert rig.model.calls == []
        rig.clock.advance(LEASE_S * 2)
        assert (await rig.queue.claim(RUN, OTHER, lease_duration_s=LEASE_S)) is not None
        assert await rig.queue.dead_letters(RUN) == ()

    async def test_shutdown_after_grace_hands_the_claim_back_too(self) -> None:
        rig = Rig()
        await rig.seed("a")
        running, reached = self.confirming(rig)
        await within(reached.wait())

        rig.worker.shutdown()
        rig.worker.shutdown()

        assert await within(running) == STOP_SHUTDOWN
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0
        assert rig.model.calls == []

    async def test_a_second_cancellation_cannot_interrupt_the_release(self) -> None:
        """The release is shielded, and the wait for it must be too: both cancels can arrive."""
        rig = Rig()
        await rig.seed("a")
        release_started = asyncio.Event()
        release_may_end = asyncio.Event()
        release = rig.queue.release

        async def slow_release(lease: Any) -> None:
            release_started.set()
            await release_may_end.wait()
            await release(lease)

        rig.queue.release = slow_release  # type: ignore[method-assign]
        running, reached = self.confirming(rig)
        await within(reached.wait())

        running.cancel()
        await within(release_started.wait())
        await asyncio.sleep(0)
        running.cancel()
        await asyncio.sleep(0)
        release_may_end.set()
        with pytest.raises(asyncio.CancelledError):
            await within(running)

        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0

    async def test_a_release_that_hangs_is_bounded_and_the_cancellation_still_arrives(self) -> None:
        rig = Rig(settle_timeout_s=0.01)
        await rig.seed("a")

        async def hung_release(lease: Any) -> None:
            await asyncio.Event().wait()

        rig.queue.release = hung_release  # type: ignore[method-assign]
        running, reached = self.confirming(rig)
        await within(reached.wait())

        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await within(running)


class TestServingUntilTheRunEnds:
    async def test_a_drained_queue_does_not_end_the_worker(self) -> None:
        """The orchestrator's final search comes after the drain, and needs someone to run it."""
        rig = Rig(stop_when_drained=False)
        await rig.seed("a")
        running = rig.start()
        await until(lambda: rig.task("a").status is TaskStatus.COMPLETED)
        await until(lambda: len(rig.sleep.polls) > 2)
        assert not running.done()
        await rig.queue.enqueue(_recon("late"), max_attempts=MAX_ATTEMPTS)
        await until(lambda: rig.task("late").status is TaskStatus.COMPLETED)
        await rig.runs.finish(RUN, RunStatus.COMPLETED)
        assert await within(running) == "run_completed"

    def test_settings_default_to_serving_until_the_run_ends(self) -> None:
        assert Settings().worker_stop_when_drained is False


class TestCrashIsolation:
    async def test_one_crash_does_not_stop_the_others(self) -> None:
        rig = Rig(crash_on=frozenset({"bad"}))
        rig.model.held = {"good"}
        await rig.seed("bad", "good")
        running = rig.start()
        await until(lambda: rig.task("bad").status is TaskStatus.DEAD)
        await within(rig.model.arrived("good"))
        assert rig.model.in_flight == 1
        rig.model.let_through("good")
        assert await within(running) == STOP_DRAINED
        assert rig.task("good").status is TaskStatus.COMPLETED

    async def test_a_repeated_crash_reaches_the_dead_letters(self) -> None:
        rig = Rig(crash_on=frozenset({"bad"}))
        await rig.seed("bad")
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("bad").status is TaskStatus.DEAD
        assert rig.model.calls == ["bad"] * MAX_ATTEMPTS
        letter = rig.state.dead_letters[_recon("bad").id]
        assert letter.reason == "crash: RuntimeError: bug in role"
        assert len(rig.events(EventType.TASK_RETURNED)) == MAX_ATTEMPTS - 1
        (dead,) = rig.events(EventType.TASK_DEAD)
        assert dead.payload["reason"] == letter.reason

    async def test_a_crash_is_logged_with_its_context_and_cause(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        rig = Rig(crash_on=frozenset({"bad"}))
        await rig.seed("bad")
        with caplog.at_level(logging.ERROR):
            await within(rig.worker.run())
        record = next(r for r in caplog.records if r.getMessage().startswith("agent crashed"))
        assert _recon("bad").id in record.getMessage()
        assert "lease_version=1 attempt=1/3" in record.getMessage()
        assert "bug in role" in caplog.text
        assert "Traceback" in caplog.text

    async def test_a_resolver_that_raises_is_a_crash_too(self) -> None:
        def no_role(_: Task) -> Any:
            raise KeyError("no role for this")

        rig = Rig(roles=no_role)
        await rig.seed("a")
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("a").status is TaskStatus.DEAD

    async def test_a_typed_resolver_failure_still_reaches_the_queue(self) -> None:
        def no_role(_: Task) -> Any:
            raise PermanentError("no such role")

        rig = Rig(roles=no_role)
        await rig.seed("a")
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("a").status is TaskStatus.DEAD

    async def test_survives_when_recording_the_crash_fails_as_well(self) -> None:
        """The lease still holds the task, so only time can return it: the worker lives on."""
        rig = Rig(crash_on=frozenset({"bad"}))
        rig.model.held = {"good"}
        rig.queue.fail_error = DatabaseUnavailableError("down")
        await rig.seed("bad", "good")
        running = rig.start()
        await within(rig.model.arrived("good"))
        await until(lambda: rig.model.calls.count("bad") == 1 and rig.model.in_flight == 1)
        rig.model.let_through("good")
        await until(lambda: rig.task("good").status is TaskStatus.COMPLETED)
        assert not running.done()
        rig.clock.advance(LEASE_S + 1)
        rig.queue.fail_error = None
        assert await within(running) == STOP_DRAINED
        assert rig.task("bad").status is TaskStatus.DEAD

    async def test_an_untyped_error_from_the_queue_does_not_spread(self) -> None:
        rig = Rig(crash_on=frozenset({"bad"}))
        rig.queue.fail_error = ValueError("bug in the store")  # type: ignore[assignment]
        rig.model.held = {"good"}
        await rig.seed("bad", "good")
        running = rig.start()
        await until(lambda: "bad" in rig.model.calls and rig.model.in_flight == 1)
        await within(rig.model.arrived("good"))
        for _ in range(50):
            await asyncio.sleep(0)
        assert not running.done()
        assert rig.model.in_flight == 1
        rig.worker.shutdown()
        rig.model.let_through("good")
        assert await within(running) == STOP_SHUTDOWN


class TestBudgetExhausted:
    async def test_stops_claiming_and_leaves_the_queue_for_the_orchestrator(self) -> None:
        rig = Rig(concurrency=1)
        rig.model.errors = {"a": BudgetExhaustedError("cannot cover $1")}
        await rig.seed("a", "b", "c")
        assert await within(rig.worker.run()) == STOP_BUDGET
        assert rig.model.calls == ["a"], "one refusal must not burn the rest of the queue"
        assert {rig.task(zone).status for zone in ("a", "b", "c")} == {TaskStatus.PENDING}
        assert rig.task("a").attempts == 0
        assert rig.state.dead_letters == {}

    async def test_the_signal_is_durable_and_names_the_attempt(self) -> None:
        rig = Rig(concurrency=1)
        rig.model.errors = {"a": BudgetExhaustedError("cannot cover $1")}
        await rig.seed("a")
        await within(rig.worker.run())
        (signal,) = rig.events(EventType.TASK_RETURNED)
        assert signal.dedupe_key == f"{BUDGET_REFUSED_KEY_PREFIX}{_recon('a').id}:1"
        assert "cannot cover" in str(signal.payload["reason"])
        assert signal.payload["previous_worker"] == ME
        (stopped,) = rig.events(EventType.WORKER_STOPPED)
        assert stopped.payload["reason"] == STOP_BUDGET

    async def test_keeps_going_until_the_signal_lands(self) -> None:
        """A worker that stopped with no signal could leave a run nobody will ever finish."""
        failures = [DatabaseUnavailableError("down")]

        def flaky(state: MemoryState) -> MemoryEventLog:
            class Flaky(MemoryEventLog):
                async def append(self, draft: EventDraft) -> None:
                    key = draft.dedupe_key or ""
                    if key.startswith(BUDGET_REFUSED_KEY_PREFIX) and failures:
                        raise failures.pop()
                    await super().append(draft)

            return Flaky(state)

        rig = Rig(concurrency=1, events=flaky)
        rig.model.errors = {"a": BudgetExhaustedError("cannot cover $1")}
        await rig.seed("a")
        assert await within(rig.worker.run()) == STOP_BUDGET
        assert rig.model.calls == ["a", "a"]
        assert len(rig.events(EventType.TASK_RETURNED)) == 1


class TestBudgetHeld:
    async def test_the_worker_keeps_working_and_sends_no_stop_signal(self) -> None:
        """Money held by calls in flight says nothing about the run, so nothing may end it."""
        rig = Rig(concurrency=1)
        rig.model.errors = {"a": BudgetHeldError("held by other calls")}
        claims = [0]

        def settle_on_second_claim() -> None:
            claims[0] += 1
            if claims[0] == 2:
                rig.model.errors = {}

        rig.queue.during_claim = settle_on_second_claim
        await rig.seed("a", "b")
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("a").status is TaskStatus.COMPLETED
        assert rig.task("b").status is TaskStatus.COMPLETED
        assert rig.task("a").attempts == 1, "the refused attempt was refunded"
        assert rig.state.dead_letters == {}
        keys = [event.dedupe_key or "" for event in rig.state.events]
        assert not [key for key in keys if key.startswith(BUDGET_REFUSED_KEY_PREFIX)]
        (returned,) = rig.events(EventType.TASK_RETURNED)
        assert returned.dedupe_key == f"task_returned:{_recon('a').id}:1"
        assert "held by other calls" in str(returned.payload["reason"])


class TestOutcomeEvents:
    async def test_retries_return_the_task_and_the_last_buries_it(self) -> None:
        rig = Rig()
        rig.model.errors = {"a": ModelServerError("503")}
        await rig.seed("a")
        await within(rig.worker.run())
        returned = rig.events(EventType.TASK_RETURNED)
        assert [e.dedupe_key for e in returned] == [
            f"task_returned:{_recon('a').id}:{version}" for version in (1, 2)
        ]
        assert returned[0].payload["previous_worker"] == ME
        (dead,) = rig.events(EventType.TASK_DEAD)
        assert dead.dedupe_key == f"task_dead:{_recon('a').id}", "a task dies once"
        assert "503" in str(dead.payload["reason"])

    @pytest.mark.parametrize(
        "error",
        [
            MalformedModelOutputError("garbage"),
            ModelRefusedError("no", usage=Usage(), provider=Provider.SCRIPTED, model="gated"),
        ],
    )
    async def test_a_permanent_outcome_is_dead_at_once(self, error: Exception) -> None:
        rig = Rig()
        rig.model.errors = {"a": error}
        await rig.seed("a")
        await within(rig.worker.run())
        (dead,) = rig.events(EventType.TASK_DEAD)
        assert dead.payload["task_id"] == _recon("a").id
        assert rig.events(EventType.TASK_RETURNED) == []

    async def test_a_commit_adds_no_outcome_event(self) -> None:
        rig = Rig()
        await rig.seed("a")
        await within(rig.worker.run())
        assert rig.events(EventType.TASK_RETURNED) == []
        assert rig.events(EventType.TASK_DEAD) == []
        assert len(rig.events(EventType.TASK_COMPLETED)) == 1

    async def test_a_lost_lease_says_who_lost_it(self) -> None:
        rig = Rig()
        rig.model.held = {"a"}
        await rig.seed("a")
        running = rig.start()
        await within(rig.model.arrived("a"))
        rig.clock.advance(LEASE_S + 1)
        assert await rig.queue.claim(RUN, OTHER, lease_duration_s=LEASE_S) is not None
        rig.model.let_through("a")
        await until(lambda: bool(rig.events(EventType.TASK_RETURNED)))
        (returned,) = rig.events(EventType.TASK_RETURNED)
        assert returned.payload["previous_worker"] == ME
        assert "LeaseLostError" in str(returned.payload["reason"])
        rig.worker.shutdown()
        assert await within(running) == STOP_SHUTDOWN


class DoubleDelivery(MemoryEventLog):
    """Delivers every event twice, as a retry after a lost acknowledgement would."""

    async def append(self, draft: EventDraft) -> None:
        await super().append(draft)
        await super().append(draft)


class DownEventLog(MemoryEventLog):
    async def append(self, draft: EventDraft) -> None:
        raise DatabaseUnavailableError("event log down")


class BuggyEventLog(MemoryEventLog):
    async def append(self, draft: EventDraft) -> None:
        raise ValueError("bug in the event log")


class HungEventLog(MemoryEventLog):
    """Hangs on one kind of event, so a test can act while an agent is stuck appending it."""

    async def append(self, draft: EventDraft) -> None:
        if draft.type is EventType.TASK_CLAIMED:
            await asyncio.Event().wait()
        await super().append(draft)


class TestEvents:
    async def test_retried_appends_do_not_double_log(self) -> None:
        rig = Rig(events=DoubleDelivery, crash_on=frozenset({"bad"}))
        await rig.seed("bad", "good")
        await within(rig.worker.run())
        for kind, count in (
            (EventType.WORKER_STARTED, 1),
            (EventType.WORKER_STOPPED, 1),
            (EventType.TASK_CLAIMED, MAX_ATTEMPTS + 1),
            (EventType.TASK_RETURNED, MAX_ATTEMPTS - 1),
            (EventType.TASK_DEAD, 1),
        ):
            assert len(rig.events(kind)) == count, kind

    @pytest.mark.parametrize("log", [DownEventLog, BuggyEventLog])
    async def test_a_broken_event_log_does_not_stop_the_queue(self, log: Any) -> None:
        rig = Rig(events=log, crash_on=frozenset({"bad"}))
        await rig.seed("good", "bad")
        assert await within(rig.worker.run()) == STOP_DRAINED
        assert rig.task("good").status is TaskStatus.COMPLETED
        assert rig.task("bad").status is TaskStatus.DEAD


class TestShutdown:
    async def test_agents_finish_within_grace_and_nothing_new_is_claimed(self) -> None:
        rig = Rig(concurrency=1)
        rig.model.held = {"a"}
        await rig.seed("a", "b")
        running = rig.start()
        await within(rig.model.arrived("a"))
        rig.worker.shutdown()
        rig.model.let_through("a")
        assert await within(running) == STOP_SHUTDOWN
        assert rig.task("a").status is TaskStatus.COMPLETED
        assert rig.task("a").lease_version == 1
        assert rig.task("b").status is TaskStatus.PENDING
        assert rig.task("b").lease_version == 0
        assert rig.events(EventType.TASK_RETURNED) == []

    async def test_a_slot_wait_ends_at_shutdown(self) -> None:
        rig = Rig(concurrency=1)
        rig.model.held = {"a"}
        await rig.seed("a", "b")
        running = rig.start()
        await within(rig.model.arrived("a"))
        rig.worker.shutdown()
        rig.sleep.grace_over.set()
        assert await within(running) == STOP_SHUTDOWN

    async def test_after_grace_agents_are_cancelled_and_leases_released(self) -> None:
        rig = Rig()
        rig.model.held = {"a", "b"}
        await rig.seed("a", "b")
        running = rig.start()
        await within(rig.model.arrived("a"))
        await within(rig.model.arrived("b"))
        rig.worker.shutdown()
        for _ in range(50):  # still inside the grace period, so nobody may be cancelled yet
            await asyncio.sleep(0)
        assert rig.model.in_flight == 2
        rig.sleep.grace_over.set()
        assert await within(running) == STOP_SHUTDOWN
        for zone in "ab":
            assert rig.task(zone).status is TaskStatus.PENDING
            assert rig.task(zone).attempts == 0
            assert rig.task(zone).lease_owner is None
        assert len(rig.events(EventType.TASK_RETURNED)) == 2
        assert not asyncio.all_tasks() - {asyncio.current_task()}

    async def test_a_second_shutdown_ends_the_grace_period(self) -> None:
        rig = Rig()
        rig.model.held = {"a"}
        await rig.seed("a")
        running = rig.start()
        await within(rig.model.arrived("a"))
        rig.worker.shutdown()
        rig.worker.shutdown()
        assert await within(running) == STOP_SHUTDOWN
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0

    async def test_a_claim_that_lands_during_shutdown_goes_straight_back(self) -> None:
        rig = Rig()
        await rig.seed("a")
        rig.queue.during_claim = rig.worker.shutdown
        assert await within(rig.worker.run()) == STOP_SHUTDOWN
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0
        assert rig.model.calls == []
        assert rig.events(EventType.TASK_CLAIMED) == []

    async def test_cancelled_before_reaching_the_loop_still_releases(self) -> None:
        rig = Rig(events=HungEventLog)
        await rig.seed("a")
        running = rig.start()
        await until(lambda: rig.task("a").status is TaskStatus.LEASED)
        await asyncio.sleep(0)
        rig.worker.shutdown()
        rig.worker.shutdown()
        assert await within(running) == STOP_SHUTDOWN
        assert rig.task("a").status is TaskStatus.PENDING
        assert rig.task("a").attempts == 0
        assert rig.model.calls == []

    async def test_shutdown_before_run_claims_nothing(self) -> None:
        rig = Rig()
        await rig.seed("a")
        rig.worker.shutdown()
        assert await within(rig.worker.run()) == STOP_SHUTDOWN
        assert rig.task("a").lease_version == 0

    async def test_cancelling_the_worker_releases_and_logs_the_stop(self) -> None:
        rig = Rig()
        rig.model.held = {"a"}
        await rig.seed("a")
        running = rig.start()
        await within(rig.model.arrived("a"))
        running.cancel()
        with pytest.raises(asyncio.CancelledError):
            await within(running)
        assert rig.task("a").status is TaskStatus.PENDING
        (stopped,) = rig.events(EventType.WORKER_STOPPED)
        assert stopped.payload["reason"] == STOP_ABORTED


class TestWorkerConfig:
    @pytest.mark.parametrize(
        "change",
        [
            {"concurrency": 0},
            {"poll_interval_s": 0.0},
            {"poll_jitter_s": -1.0},
            {"grace_s": -1.0},
            {"grace_s": float("inf")},
            {"settle_timeout_s": 0.0},
        ],
    )
    def test_rejects_nonsense(self, change: dict[str, Any]) -> None:
        fields: dict[str, Any] = {
            "run_id": RUN,
            "worker_id": ME,
            "concurrency": 1,
            "poll_interval_s": 1.0,
            "poll_jitter_s": 0.0,
            "grace_s": 0.0,
            "settle_timeout_s": 1.0,
            "loop": LOOP,
            "stop_when_drained": True,
        }
        with pytest.raises(ValueError):  # noqa: PT011 - each message is its own field's
            WorkerConfig(**(fields | change))


def _settings(**fields: Any) -> Settings:
    defaults = {
        "ANTHROPIC_API_KEY": "a-key",
        "OPENAI_API_KEY": "o-key",
        "OPENROUTER_API_KEY": "r-key",
        "run_budget_usd": 1.0,
    }
    return Settings.model_validate(defaults | fields)


@pytest.fixture
def routing() -> RoutingConfig:
    return load_routing_config(ROUTING)


class TestRealModeRefusals:
    def test_a_configured_real_mode_passes(self, routing: RoutingConfig) -> None:
        require_real_mode(_settings(), routing)

    def test_refuses_without_a_budget(self, routing: RoutingConfig) -> None:
        with pytest.raises(WiringError, match="PHALANX_RUN_BUDGET_USD"):
            require_real_mode(_settings(run_budget_usd=0.0), routing)

    @pytest.mark.parametrize("name", ["OPENAI_API_KEY", "OPENROUTER_API_KEY"])
    def test_refuses_without_each_key_and_names_it(
        self, routing: RoutingConfig, name: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv(name, raising=False)
        with pytest.raises(WiringError, match=name) as refused:
            require_real_mode(_settings(**{name: None}), routing)
        assert "key" not in str(refused.value).replace("KEY", "")

    def test_a_zai_route_requires_and_names_the_zai_key(self) -> None:
        # Regression: a routing with a Z.ai route must check (and, if missing, name) Z_AI_API_KEY,
        # not KeyError on Provider.ZAI. A direct-Z.ai GLM config routes every role to zai.
        glm = load_routing_config(GLM_ONLY_ROUTING)
        require_real_mode(_settings(Z_AI_API_KEY="z-key"), glm)  # present -> passes, no KeyError
        with pytest.raises(WiringError, match="Z_AI_API_KEY"):
            require_real_mode(_settings(Z_AI_API_KEY=None), glm)


def _run(*, scenario: str = "acme", budget: float = 1.0) -> Run:
    return Run(id=RUN, scenario=scenario, seed=1, budget_usd=budget)


class TestRoleResolver:
    ENTRY = frozenset({Capability("network:internet")})
    TARGET = Capability("access:customer-db")

    def _resolve(self, payload: Any, kind: TaskType) -> Any:
        resolver = build_role_resolver(
            entry=self.ENTRY, target=self.TARGET, settings=_settings(worker_chain_max_hops=4)
        )
        draft = TaskDraft(id=task_id(RUN, kind, "x"), run_id=RUN, type=kind, payload=payload)
        return resolver(Task(**dict(draft), max_attempts=1))

    def test_each_payload_gets_its_role(self) -> None:
        recon = self._resolve(ReconPayload(zone="dmz"), TaskType.RECON)
        assert isinstance(recon, ReconRole)
        validator = self._resolve(ValidatePayload(chain_id=ChainId("c")), TaskType.VALIDATE)
        assert isinstance(validator, ValidatorRole)

    def test_a_probe_gets_the_specialist_for_its_service(self) -> None:
        probe = ProbePayload(host="web-01", service_kind="web", port=80)
        role = self._resolve(probe, TaskType.PROBE)
        assert isinstance(role, SpecialistRole)
        assert role.service_kind == "web"

    def test_the_chainer_starts_from_the_given_entry_and_aims_at_the_target(self) -> None:
        role = self._resolve(ChainSearchPayload(), TaskType.CHAIN_SEARCH)
        assert isinstance(role, ChainerRole)
        assert role.entry == self.ENTRY
        assert role.target == self.TARGET
        assert role.max_hops == 4

    def test_recon_gets_a_dedicated_larger_output_budget_than_the_other_workers(self) -> None:
        # A large zone (the internal zone has 24 hosts) overflows the shared 4096-token worker
        # output budget: recon maps a whole zone in one structured response, so it truncates and
        # dead-letters, and the zone is never mapped. Recon -- the only role that enumerates an
        # entire zone -- gets a dedicated, larger budget; every other worker keeps the generic one.
        settings = _settings()
        resolver = build_role_resolver(entry=self.ENTRY, target=self.TARGET, settings=settings)

        def role(payload: Any, kind: TaskType) -> Any:
            draft = TaskDraft(id=task_id(RUN, kind, "x"), run_id=RUN, type=kind, payload=payload)
            return resolver(Task(**dict(draft), max_attempts=1))

        recon = role(ReconPayload(zone="internal"), TaskType.RECON)
        specialist = role(ProbePayload(host="h", service_kind="web", port=80), TaskType.PROBE)
        validator = role(ValidatePayload(chain_id=ChainId("c")), TaskType.VALIDATE)
        chainer = role(ChainSearchPayload(), TaskType.CHAIN_SEARCH)

        assert recon.max_output_tokens == settings.worker_recon_max_output_tokens
        assert recon.max_output_tokens > settings.worker_agent_max_output_tokens
        for other in (specialist, validator, chainer):
            assert other.max_output_tokens == settings.worker_agent_max_output_tokens


class TestChainsFit:
    """Every chain the search can return must fit a validator's step budget."""

    SCENARIO: Any = SimpleNamespace(name="s", planted_chains=(("a", "b", "c"),))

    def test_a_chain_that_fits_passes(self) -> None:
        settings = _settings(
            agent_step_limit=6, worker_chain_max_hops=3, worker_max_replay_calls_per_finding=2
        )
        require_chains_fit(settings, self.SCENARIO)

    def test_refuses_a_step_budget_shorter_than_the_longest_replay(self) -> None:
        settings = _settings(
            agent_step_limit=5, worker_chain_max_hops=3, worker_max_replay_calls_per_finding=2
        )
        with pytest.raises(WiringError, match="PHALANX_AGENT_STEP_LIMIT=5"):
            require_chains_fit(settings, self.SCENARIO)

    def test_refuses_a_search_that_cannot_reach_a_planted_chain(self) -> None:
        settings = _settings(worker_chain_max_hops=2, worker_max_replay_calls_per_finding=1)
        with pytest.raises(WiringError, match="plants a chain of 3"):
            require_chains_fit(settings, self.SCENARIO)

    def test_the_defaults_fit(self) -> None:
        require_chains_fit(_settings(), self.SCENARIO)

    def test_a_scenario_with_no_planted_chain_is_fine(self) -> None:
        empty: Any = SimpleNamespace(name="s", planted_chains=())
        require_chains_fit(_settings(), empty)


class TestCheckRun:
    def test_refuses_another_scenario(self) -> None:
        loaded: Any = SimpleNamespace(name="other")
        with pytest.raises(WiringError, match="other"):
            check_run(_run(), loaded, WorkerMode.SCRIPTED)

    def test_real_mode_refuses_a_run_with_no_budget(self) -> None:
        loaded: Any = SimpleNamespace(name="acme")
        check_run(_run(budget=0.0), loaded, WorkerMode.SCRIPTED)
        with pytest.raises(WiringError, match="budget"):
            check_run(_run(budget=0.0), loaded, WorkerMode.REAL)


class TestCli:
    ARGS = ("--run-id", "r", "--scenario", "s.yaml", "--mode", "scripted", "--script", "x.yaml")

    def test_a_child_is_told_how_many_share_and_cannot_recurse(self) -> None:
        args = cli.build_parser().parse_args([*self.ARGS, "--processes", "3", "--concurrency", "7"])
        child = cli.child_argv(args, 3)
        assert "--processes" not in child
        assert child[child.index("--process-share") + 1] == "3"
        assert child[child.index("--concurrency") + 1] == "7"
        parsed = cli.build_parser().parse_args(child)
        assert parsed.mode is WorkerMode.SCRIPTED
        assert parsed.script == Path("x.yaml")
        assert parsed.processes is None

    def test_concurrency_comes_from_settings_unless_given(self) -> None:
        settings = _settings(max_concurrent_agents=11)
        unset = cli.options_from(cli.build_parser().parse_args(self.ARGS), settings)
        assert unset.concurrency == 11
        chosen = cli.build_parser().parse_args([*self.ARGS, "--concurrency", "2"])
        assert cli.options_from(chosen, settings).concurrency == 2

    def test_scripted_mode_needs_a_script(self) -> None:
        args = argparse.Namespace(
            run_id="r",
            scenario=Path("s"),
            mode=WorkerMode.SCRIPTED,
            script=None,
            concurrency=None,
            process_share=1,
        )
        with pytest.raises(WiringError, match="--script"):
            cli.options_from(args, _settings())

    @pytest.mark.parametrize("flag", ["--concurrency", "--processes", "--process-share"])
    def test_counts_must_be_positive(self, flag: str) -> None:
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args([*self.ARGS, flag, "0"])

    def test_keys_have_no_flag(self) -> None:
        help_text = cli.build_parser().format_help().lower()
        assert "api-key" not in help_text
        assert "api_key" not in help_text


class TestWorkerSettings:
    def test_keeps_its_environment_names(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("PHALANX_WORKER_GRACE_S", "12.5")
        assert Settings().worker_grace_s == 12.5

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            ("PHALANX_WORKER_GRACE_S", "inf"),
            ("PHALANX_WORKER_GRACE_S", "-1"),
            ("PHALANX_WORKER_POLL_INTERVAL_S", "0"),
            ("PHALANX_WORKER_POLL_JITTER_S", "-0.1"),
            ("PHALANX_WORKER_SETTLE_TIMEOUT_S", "nan"),
            ("PHALANX_WORKER_RETRY_DELAY_S", "-1"),
            ("PHALANX_WORKER_MAX_FINDING_REPROMPTS", "-1"),
            ("PHALANX_WORKER_MAX_COALESCE_ATTEMPTS", "0"),
            ("PHALANX_WORKER_EVENT_STREAM_BATCH", "0"),
            ("PHALANX_WORKER_AGENT_MAX_OUTPUT_TOKENS", "0"),
            ("PHALANX_WORKER_JUDGE_MAX_OUTPUT_TOKENS", "0"),
            ("PHALANX_WORKER_CHAIN_MAX_HOPS", "0"),
            ("PHALANX_WORKER_MAX_REPLAY_CALLS_PER_FINDING", "0"),
        ],
    )
    def test_refuses_nonsense(self, monkeypatch: pytest.MonkeyPatch, name: str, value: str) -> None:
        monkeypatch.setenv(name, value)
        with pytest.raises(ValueError, match=name.removeprefix("PHALANX_").lower()):
            Settings()


def test_worker_ids_differ_between_starts() -> None:
    assert new_worker_id() != new_worker_id()
