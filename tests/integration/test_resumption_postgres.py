"""Dependency-aware resumption on Postgres: the orderings, the race, and the safety edges.

The memory store proves the logic; these pin the properties that only the database can guarantee --
that a producer and a consumer racing on one capability never lose the notification (the advisory
lock), that a lost lease writes nothing, and that a parked dependency does not hold the run open
while a woken one does.
"""

from __future__ import annotations

import asyncio

import pytest

from contracts.helpers import claim_draft
from integration.test_uow_postgres import MAX_ATTEMPTS, PostgresBackend
from phalanx.core.errors import LeaseLostError, NotFoundError
from phalanx.core.ids import task_id
from phalanx.core.types import (
    Capability,
    DeferredDependency,
    ProbePayload,
    RunId,
    TaskDraft,
    TaskStatus,
    TaskType,
)
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.uow.interface import TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

pytestmark = pytest.mark.asyncio

CRED = Capability("secret:gate-token")
OTHER = Capability("secret:unrelated-token")


def probe(run: RunId, host: str, suffix: str = "") -> TaskDraft:
    key = f"{host}:443{suffix}"
    return TaskDraft(
        id=task_id(run, TaskType.PROBE, key),
        run_id=run,
        type=TaskType.PROBE,
        payload=ProbePayload(host=host, service_kind="http", port=443),
    )


def dependency(
    run: RunId,
    host: str = "consumer-01",
    cap: Capability = CRED,
    *,
    related_hosts: frozenset[str] = frozenset(),
) -> DeferredDependency:
    resume = TaskDraft(
        id=task_id(run, TaskType.PROBE, f"{host}:443#resume:{cap.root}"),
        run_id=run,
        type=TaskType.PROBE,
        payload=ProbePayload(host=host, service_kind="http", port=443, reopened_for=(cap,)),
    )
    return DeferredDependency(dependency=cap, resume=resume, related_hosts=related_hosts)


async def _commit(
    queue: PostgresTaskQueue,
    uow: PostgresUnitOfWork,
    draft: TaskDraft,
    worker: str,
    **commit_fields: object,
) -> None:
    claimed = await claim_draft(queue, draft, worker=worker)  # type: ignore[arg-type]
    await uow.commit(
        TaskCommit(lease=claimed.lease, **commit_fields),  # type: ignore[arg-type]
        max_attempts=MAX_ATTEMPTS,
    )


async def _get(queue: PostgresTaskQueue, draft: TaskDraft) -> object:
    try:
        return await queue.get(draft.id)
    except NotFoundError:
        return None


class TestResumptionPostgres(PostgresBackend):
    async def test_defer_then_provide_wakes_one(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        dep = dependency(run_id)
        await _commit(queue, uow, probe(run_id, "consumer-01"), "wa", deferred=(dep,))
        task = await _get(queue, dep.resume)
        assert task is None  # parked, not enqueued
        await _commit(queue, uow, probe(run_id, "producer-01"), "wb", granted=frozenset({CRED}))
        task = await _get(queue, dep.resume)
        assert task is not None
        assert task.status is TaskStatus.PENDING

    async def test_provide_then_defer_wakes_immediately(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        await _commit(queue, uow, probe(run_id, "producer-01"), "wb", granted=frozenset({CRED}))
        dep = dependency(run_id)
        await _commit(queue, uow, probe(run_id, "consumer-01"), "wa", deferred=(dep,))
        assert (await _get(queue, dep.resume)) is not None

    async def test_unrelated_grant_does_not_wake(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        dep = dependency(run_id)
        await _commit(queue, uow, probe(run_id, "consumer-01"), "wa", deferred=(dep,))
        await _commit(queue, uow, probe(run_id, "producer-01"), "wb", granted=frozenset({OTHER}))
        assert (await _get(queue, dep.resume)) is None

    async def test_value_without_a_held_grant_wakes(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        """The Dockside case: the credential becomes available as a surfaced value, not a grant."""
        dep = dependency(run_id)
        await _commit(queue, uow, probe(run_id, "consumer-01"), "wa", deferred=(dep,))
        await _commit(queue, uow, probe(run_id, "producer-01"), "wb", provides=frozenset({CRED}))
        assert (await _get(queue, dep.resume)) is not None

    async def test_different_name_on_a_related_resource_reconsiders(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        dep = dependency(run_id, "gateway-01", related_hosts=frozenset({"keystore-01"}))
        await _commit(queue, uow, probe(run_id, "gateway-01"), "wa", deferred=(dep,))
        assert (await _get(queue, dep.resume)) is None
        # A differently named credential surfaces on a host the work is grounded on.
        await _commit(
            queue,
            uow,
            probe(run_id, "keystore-01"),
            "wb",
            provides=frozenset({Capability("secret:store-token-beta")}),
            provides_resources=frozenset({"keystore-01"}),
        )
        assert (await _get(queue, dep.resume)) is not None

    async def test_different_name_on_an_unrelated_resource_does_not_wake(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        dep = dependency(run_id, "gateway-01", related_hosts=frozenset({"keystore-01"}))
        await _commit(queue, uow, probe(run_id, "gateway-01"), "wa", deferred=(dep,))
        await _commit(
            queue,
            uow,
            probe(run_id, "printer-01"),
            "wb",
            provides=frozenset({Capability("secret:store-token-beta")}),
            provides_resources=frozenset({"printer-01"}),
        )
        assert (await _get(queue, dep.resume)) is None

    async def test_resource_relevance_wakes_immediately_when_already_provided(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        await _commit(
            queue,
            uow,
            probe(run_id, "keystore-01"),
            "wb",
            provides=frozenset({Capability("secret:store-token-beta")}),
            provides_resources=frozenset({"keystore-01"}),
        )
        dep = dependency(run_id, "gateway-01", related_hosts=frozenset({"keystore-01"}))
        await _commit(queue, uow, probe(run_id, "gateway-01"), "wa", deferred=(dep,))
        assert (await _get(queue, dep.resume)) is not None

    async def test_concurrent_producer_and_consumer_never_lose_the_wake(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        """Either interleaving must leave exactly one claimable resume -- the advisory lock closes
        the register/provide window."""
        dep = dependency(run_id)
        consumer = await claim_draft(queue, probe(run_id, "consumer-01"), worker="wa")
        producer = await claim_draft(queue, probe(run_id, "producer-01"), worker="wb")
        await asyncio.gather(
            uow.commit(
                TaskCommit(lease=consumer.lease, deferred=(dep,)), max_attempts=MAX_ATTEMPTS
            ),
            uow.commit(
                TaskCommit(lease=producer.lease, granted=frozenset({CRED})),
                max_attempts=MAX_ATTEMPTS,
            ),
        )
        task = await _get(queue, dep.resume)
        assert task is not None
        assert task.status is TaskStatus.PENDING

    async def test_lost_lease_while_registering_writes_nothing(
        self,
        queue: PostgresTaskQueue,
        uow: PostgresUnitOfWork,
        run_id: RunId,
        expire_lease: object,
    ) -> None:
        dep = dependency(run_id)
        consumer = await claim_draft(queue, probe(run_id, "consumer-01"), worker="wa")
        # A reclaim fences the lease the commit holds.
        await expire_lease(consumer.lease)  # type: ignore[operator]
        reclaimed = await queue.claim(run_id, "wz", lease_duration_s=60.0)  # type: ignore[arg-type]
        assert reclaimed is not None
        assert reclaimed.task.id == consumer.task.id
        with pytest.raises(LeaseLostError):
            await uow.commit(
                TaskCommit(lease=consumer.lease, deferred=(dep,)), max_attempts=MAX_ATTEMPTS
            )
        # Nothing registered: a later provider cannot wake work that was never recorded.
        await _commit(queue, uow, probe(run_id, "producer-01"), "wb", granted=frozenset({CRED}))
        assert (await _get(queue, dep.resume)) is None

    async def test_parked_dependency_does_not_block_quiescence(
        self, queue: PostgresTaskQueue, uow: PostgresUnitOfWork, run_id: RunId
    ) -> None:
        dep = dependency(run_id)
        await _commit(queue, uow, probe(run_id, "consumer-01"), "wa", deferred=(dep,))
        # The consumer's task is completed and the dependency is only parked, so the queue drains.
        assert (await queue.stats(run_id)).drained
        # When the credential arrives, the woken resume is pending work again: not drained.
        await _commit(queue, uow, probe(run_id, "producer-01"), "wb", granted=frozenset({CRED}))
        assert not (await queue.stats(run_id)).drained
