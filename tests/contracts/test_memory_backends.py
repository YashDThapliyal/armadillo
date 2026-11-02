"""The in-memory fakes against every contract suite, plus what only an injected clock can show."""

from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest

from contracts.events_contract import EventLogContract, InFlightAppend
from contracts.evidence_contract import EvidenceStoreContract
from contracts.execution_log_contract import ExecutionLogContract
from contracts.graph_contract import GraphStoreContract
from contracts.helpers import (
    LEASE_S,
    MAX_ATTEMPTS,
    RETRY_DELAY_S,
    RUN_A,
    WORKER_2,
    ExpireLease,
    MakeDue,
    ManualClock,
    claim_draft,
    make_run,
    recon,
)
from contracts.queue_contract import TaskQueueContract
from contracts.run_store_contract import RunStoreContract
from contracts.uow_contract import UnitOfWorkContract
from contracts.verdict_log_contract import VerdictLogContract
from phalanx.core.errors import NotFoundError
from phalanx.core.types import Lease, TaskId
from phalanx.events.memory import MemoryEventLog
from phalanx.evidence.memory import MemoryEvidenceStore
from phalanx.graph.memory import MemoryGraphStore
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.supervisor.memory import MemoryExecutionLog, MemoryVerdictLog
from phalanx.uow.memory import MemoryState, MemoryUnitOfWork


class MemoryBackend:
    """Every memory store over one shared state, as the contract suites' fixtures."""

    @pytest.fixture
    def clock(self) -> ManualClock:
        return ManualClock()

    @pytest.fixture
    def state(self, clock: ManualClock) -> MemoryState:
        return MemoryState(clock=clock)

    @pytest.fixture
    def run_store(self, state: MemoryState) -> MemoryRunStore:
        return MemoryRunStore(state)

    @pytest.fixture
    def queue(self, state: MemoryState) -> MemoryTaskQueue:
        return MemoryTaskQueue(state)

    @pytest.fixture
    def graph(self, state: MemoryState) -> MemoryGraphStore:
        return MemoryGraphStore(state)

    @pytest.fixture
    def evidence(self, state: MemoryState) -> MemoryEvidenceStore:
        return MemoryEvidenceStore(state)

    @pytest.fixture
    def events(self, state: MemoryState) -> MemoryEventLog:
        return MemoryEventLog(state)

    @pytest.fixture
    def uow(self, state: MemoryState) -> MemoryUnitOfWork:
        return MemoryUnitOfWork(state)

    @pytest.fixture
    def verdict_log(self, state: MemoryState) -> MemoryVerdictLog:
        return MemoryVerdictLog(state)

    @pytest.fixture
    def execution_log(self, state: MemoryState) -> MemoryExecutionLog:
        return MemoryExecutionLog(state)

    @pytest.fixture
    def expire_lease(self, state: MemoryState, clock: ManualClock) -> ExpireLease:
        async def expire(lease: Lease) -> None:
            task = state.tasks[lease.task_id]
            past = clock() - timedelta(seconds=1)
            state.tasks[lease.task_id] = task.model_copy(update={"lease_expires_at": past})

        return expire

    @pytest.fixture
    def make_due(self, state: MemoryState, clock: ManualClock) -> MakeDue:
        async def due(task: TaskId) -> None:
            state.tasks[task] = state.tasks[task].model_copy(update={"not_before": clock()})

        return due

    @pytest.fixture
    def in_flight_append(self, events: MemoryEventLog) -> InFlightAppend:
        return events.in_flight_append


class TestMemoryTaskQueue(MemoryBackend, TaskQueueContract):
    pass


class TestMemoryUnitOfWork(MemoryBackend, UnitOfWorkContract):
    pass


class TestMemoryGraphStore(MemoryBackend, GraphStoreContract):
    pass


class TestMemoryEvidenceStore(MemoryBackend, EvidenceStoreContract):
    pass


class TestMemoryEventLog(MemoryBackend, EventLogContract):
    pass


class TestMemoryRunStore(MemoryBackend, RunStoreContract):
    pass


class TestMemoryVerdictLog(MemoryBackend, VerdictLogContract):
    pass


class TestMemoryExecutionLog(MemoryBackend, ExecutionLogContract):
    pass


class TestInjectedClock(MemoryBackend):
    """The fake takes all its time from the clock it was handed, which is what makes tests fast."""

    async def test_a_lease_expires_when_the_clock_says_so(
        self, state: MemoryState, clock: ManualClock
    ) -> None:
        queue = MemoryTaskQueue(state)
        await MemoryRunStore(state).create(make_run())
        claimed = await claim_draft(queue, recon(RUN_A))
        assert claimed.lease.expires_at == clock() + timedelta(seconds=LEASE_S)
        clock.advance(LEASE_S - 1)
        assert await queue.claim(RUN_A, WORKER_2, lease_duration_s=LEASE_S) is None
        clock.advance(1)
        assert await queue.claim(RUN_A, WORKER_2, lease_duration_s=LEASE_S) is not None

    async def test_heartbeat_extends_from_the_clock(
        self, state: MemoryState, clock: ManualClock
    ) -> None:
        queue = MemoryTaskQueue(state)
        await MemoryRunStore(state).create(make_run())
        claimed = await claim_draft(queue, recon(RUN_A))
        clock.advance(LEASE_S / 2)
        extended = await queue.heartbeat(claimed.lease, lease_duration_s=LEASE_S)
        assert extended.expires_at == clock() + timedelta(seconds=LEASE_S)

    async def test_a_retry_delay_passes_when_the_clock_says_so(
        self, state: MemoryState, clock: ManualClock
    ) -> None:
        queue = MemoryTaskQueue(state)
        await MemoryRunStore(state).create(make_run())
        claimed = await claim_draft(queue, recon(RUN_A))
        await queue.fail(claimed.lease, error="x", retry_delay_s=RETRY_DELAY_S, retryable=True)
        clock.advance(RETRY_DELAY_S - 1)
        assert await queue.claim(RUN_A, WORKER_2, lease_duration_s=LEASE_S) is None
        clock.advance(1)
        assert await queue.claim(RUN_A, WORKER_2, lease_duration_s=LEASE_S) is not None


class TestSharedState:
    async def test_every_operation_suspends_like_a_database_round_trip(self) -> None:
        state = MemoryState(clock=ManualClock())
        pending = asyncio.create_task(MemoryRunStore(state).create(make_run()))
        await asyncio.sleep(0)  # Lets the task start, up to its first suspension.
        assert not pending.done()
        assert await pending is True

    async def test_separate_states_share_nothing(self) -> None:
        clock = ManualClock()
        first, second = MemoryState(clock=clock), MemoryState(clock=clock)
        await MemoryRunStore(first).create(make_run())
        await MemoryTaskQueue(first).enqueue(recon(RUN_A), max_attempts=MAX_ATTEMPTS)
        with pytest.raises(NotFoundError):
            await MemoryRunStore(second).get(RUN_A)
        with pytest.raises(NotFoundError):
            await MemoryTaskQueue(second).get(recon(RUN_A).id)
