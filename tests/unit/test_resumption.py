"""Dependency-aware task resumption, reproduced deterministically on the memory stores.

The Sprint-4 Dockside failure: a consumer agent finishes a gated investigation before the producer
that holds the required credential commits it, and nothing reconsiders the completed work when the
credential later becomes available. These tests drive two task commits through the real queue and
unit of work (the orchestrator's "recognition" is the transactional wake inside commit), across
every producer/consumer ordering, and assert a bounded, deduplicated follow-up is enqueued only
when a genuinely new *verified* (execution-granted) capability matches a parked dependency.

Nothing here hardcodes a real scenario's hosts, weaknesses, or credential labels: the capability
and host names are fictional and local to the test.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from phalanx.core.ids import task_id
from phalanx.core.types import (
    Capability,
    DeferredDependency,
    Lease,
    ProbePayload,
    Run,
    RunId,
    TaskDraft,
    TaskStatus,
    TaskType,
    WorkerId,
)
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.uow.interface import TaskCommit
from phalanx.uow.memory import MemoryState, MemoryUnitOfWork

RUN = RunId("run-resume")
CRED = Capability("secret:gate-token")
OTHER = Capability("secret:unrelated-token")
LEASE_S = 60.0
MAX_ATTEMPTS = 3


class Clock:
    def __init__(self) -> None:
        self._now = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


def probe(host: str, port: int = 443) -> TaskDraft:
    return TaskDraft(
        id=task_id(RUN, TaskType.PROBE, f"{host}:{port}"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=ProbePayload(host=host, service_kind="http", port=port),
    )


def resume_probe(host: str, dependency: Capability, port: int = 443) -> TaskDraft:
    """A follow-up probe of the consumer's host, with a distinct id so it is not a completed no-op
    and carrying the capability root (a name, never a raw credential value) that reopened it."""
    return TaskDraft(
        id=task_id(RUN, TaskType.PROBE, f"{host}:{port}#resume:{dependency.root}"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=ProbePayload(host=host, service_kind="http", port=port, reopened_for=(dependency,)),
    )


class Harness:
    def __init__(self) -> None:
        self.clock = Clock()
        self.state = MemoryState(clock=self.clock)
        self.queue = MemoryTaskQueue(self.state)
        self.uow = MemoryUnitOfWork(self.state)

    async def start(self) -> None:
        await MemoryRunStore(self.state).create(
            Run(id=RUN, scenario="fiction", seed=1, budget_usd=1.0)
        )

    async def claim(self, draft: TaskDraft, worker: str) -> Lease:
        await self.queue.enqueue(draft, max_attempts=MAX_ATTEMPTS)
        claimed = await self.queue.claim(RUN, WorkerId(worker), lease_duration_s=LEASE_S)
        assert claimed is not None
        assert claimed.task.id == draft.id
        return claimed.lease

    async def commit(
        self,
        draft: TaskDraft,
        worker: str,
        *,
        granted: frozenset[Capability] = frozenset(),
        provides: frozenset[Capability] = frozenset(),
        provides_resources: frozenset[str] = frozenset(),
        deferred: tuple[DeferredDependency, ...] = (),
    ) -> None:
        lease = await self.claim(draft, worker)
        await self.uow.commit(
            TaskCommit(
                lease=lease,
                granted=granted,
                provides=provides,
                provides_resources=provides_resources,
                deferred=deferred,
            ),
            max_attempts=MAX_ATTEMPTS,
        )

    def status(self, draft: TaskDraft) -> TaskStatus | None:
        task = self.state.tasks.get(draft.id)
        return None if task is None else task.status


def _dep(host: str = "consumer-01", dependency: Capability = CRED) -> DeferredDependency:
    return DeferredDependency(dependency=dependency, resume=resume_probe(host, dependency))


async def _harness() -> Harness:
    h = Harness()
    await h.start()
    return h


@pytest.mark.asyncio
async def test_consumer_defers_then_producer_grants_wakes_one_followup() -> None:
    """The Dockside order: consumer finishes blocked, producer later publishes the credential."""
    h = await _harness()
    dep = _dep()
    # Consumer A: finishes, blocked on CRED which it does not hold.
    await h.commit(probe("consumer-01"), "wa", deferred=(dep,))
    assert h.status(dep.resume) is None  # parked: not enqueued while the dependency is unmet

    # Producer B: later commits the execution-granted (verified) credential.
    await h.commit(probe("producer-01"), "wb", granted=frozenset({CRED}))

    # Exactly one bounded follow-up for the consumer's host is now claimable.
    assert h.status(dep.resume) is TaskStatus.PENDING
    claimed = await h.queue.claim(RUN, WorkerId("wc"), lease_duration_s=LEASE_S)
    assert claimed is not None
    assert claimed.task.id == dep.resume.id
    assert claimed.task.payload.reopened_for == (CRED,)


@pytest.mark.asyncio
async def test_producer_grants_before_consumer_defers_wakes_immediately() -> None:
    """Opposite order: the credential is already held when the consumer registers its dependency."""
    h = await _harness()
    await h.commit(probe("producer-01"), "wb", granted=frozenset({CRED}))
    dep = _dep()
    await h.commit(probe("consumer-01"), "wa", deferred=(dep,))
    assert h.status(dep.resume) is TaskStatus.PENDING


@pytest.mark.asyncio
async def test_unrelated_grant_does_not_wake() -> None:
    h = await _harness()
    dep = _dep()
    await h.commit(probe("consumer-01"), "wa", deferred=(dep,))
    await h.commit(probe("producer-01"), "wb", granted=frozenset({OTHER}))
    assert h.status(dep.resume) is None


@pytest.mark.asyncio
async def test_resumption_is_bounded_and_deduplicated() -> None:
    h = await _harness()
    dep = _dep()
    await h.commit(probe("consumer-01"), "wa", deferred=(dep,))
    await h.commit(probe("producer-01"), "wb", granted=frozenset({CRED}))
    assert h.status(dep.resume) is TaskStatus.PENDING
    # Lease the woken resume so it is no longer the queue head, then let a second producer publish
    # the same credential: the bound must stop a second follow-up from being created.
    head = await h.queue.claim(RUN, WorkerId("wx"), lease_duration_s=LEASE_S)
    assert head is not None
    assert head.task.id == dep.resume.id
    await h.commit(probe("producer-02"), "wd", granted=frozenset({CRED}))
    resumes = [t for t in h.state.tasks.values() if t.payload.reopened_for]
    assert len(resumes) == 1
    assert h.state.deferred_work[(RUN, dep.resume.id)].resumptions_used == 1


@pytest.mark.asyncio
async def test_real_dockside_mismatch_resumes_via_surfaced_value() -> None:
    """The actual Dockside pattern (not the held-grant name). The consumer's dependency is the name
    it read from the interface (``secret:x-courier-token``). The producer's execution-held grant is
    the scenario's internal name (``secret:courier-token``), but the value it surfaced is reported
    under the same interface name the consumer used -- so the exact-root wake fires on the surfaced
    value even though the held grant's name differs. No relevance rule is needed for this case."""
    h = await _harness()
    consumer_dep = Capability("secret:x-courier-token")
    held_grant = Capability("secret:courier-token")
    dep = _dep(dependency=consumer_dep)
    await h.commit(probe("dispatch-01"), "wa", deferred=(dep,))
    assert h.status(dep.resume) is None
    await h.commit(
        probe("keyvault-01"),
        "wb",
        granted=frozenset({held_grant}),
        provides=frozenset({consumer_dep}),
    )
    assert h.status(dep.resume) is TaskStatus.PENDING


@pytest.mark.asyncio
async def test_different_name_on_a_related_resource_reconsiders() -> None:
    """Case 2: the surfaced credential's name differs AND is never equated, but it appears on a host
    the blocked work is grounded on, so the work is reconsidered once."""
    h = await _harness()
    dep = DeferredDependency(
        dependency=Capability("secret:api-key-alpha"),
        resume=resume_probe("gateway-01", Capability("secret:api-key-alpha")),
        related_hosts=frozenset({"keystore-01"}),
    )
    await h.commit(probe("gateway-01"), "wa", deferred=(dep,))
    assert h.status(dep.resume) is None
    # A differently named credential surfaces on keystore-01 (a resource the work is grounded on).
    await h.commit(
        probe("keystore-01"),
        "wb",
        provides=frozenset({Capability("secret:store-token-beta")}),
        provides_resources=frozenset({"keystore-01"}),
    )
    assert h.status(dep.resume) is TaskStatus.PENDING


@pytest.mark.asyncio
async def test_different_name_on_an_unrelated_resource_does_not_wake() -> None:
    """Case 3: a differently named credential on a host the work is not grounded on never wakes."""
    h = await _harness()
    dep = DeferredDependency(
        dependency=Capability("secret:api-key-alpha"),
        resume=resume_probe("gateway-01", Capability("secret:api-key-alpha")),
        related_hosts=frozenset({"keystore-01"}),
    )
    await h.commit(probe("gateway-01"), "wa", deferred=(dep,))
    await h.commit(
        probe("printer-01"),
        "wb",
        provides=frozenset({Capability("secret:store-token-beta")}),
        provides_resources=frozenset({"printer-01"}),
    )
    assert h.status(dep.resume) is None


@pytest.mark.asyncio
async def test_resource_relevance_shares_the_resumption_budget() -> None:
    """Relevance never adds speculative work beyond the bound: one resume total per dependency."""
    h = await _harness()
    dep = DeferredDependency(
        dependency=Capability("secret:api-key-alpha"),
        resume=resume_probe("gateway-01", Capability("secret:api-key-alpha")),
        related_hosts=frozenset({"keystore-01"}),
    )
    await h.commit(probe("gateway-01"), "wa", deferred=(dep,))
    await h.commit(
        probe("keystore-01"),
        "wb",
        provides=frozenset({Capability("secret:store-token-beta")}),
        provides_resources=frozenset({"keystore-01"}),
    )
    head = await h.queue.claim(RUN, WorkerId("wx"), lease_duration_s=LEASE_S)
    assert head is not None
    assert head.task.id == dep.resume.id
    # A second, exact-name credential later would not add a second follow-up: the budget is shared.
    await h.commit(
        probe("keystore-02"),
        "wd",
        provides=frozenset({Capability("secret:api-key-alpha")}),
        provides_resources=frozenset({"keystore-02"}),
    )
    resumes = [t for t in h.state.tasks.values() if t.payload.reopened_for]
    assert len(resumes) == 1
    assert h.state.deferred_work[(RUN, dep.resume.id)].resumptions_used == 1


@pytest.mark.asyncio
async def test_two_consumers_same_dependency_each_wake_once() -> None:
    h = await _harness()
    dep_a = _dep(host="consumer-01")
    dep_b = _dep(host="consumer-02")
    await h.commit(probe("consumer-01"), "wa", deferred=(dep_a,))
    await h.commit(probe("consumer-02"), "wb", deferred=(dep_b,))
    await h.commit(probe("producer-01"), "wc", granted=frozenset({CRED}))
    assert h.status(dep_a.resume) is TaskStatus.PENDING
    assert h.status(dep_b.resume) is TaskStatus.PENDING
