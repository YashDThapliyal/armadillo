"""A budget stop on real Postgres: work in flight counts, and nothing lands after the report."""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from contracts.helpers import EVIDENCE_TEXT, ExpireLease, cite, make_chain, make_finding
from integration.test_orchestrator_postgres import (
    BUDGET_USD,
    CONNECT_TIMEOUT_S,
    FAST_POLL_S,
    LEASE_S,
    MAX_ATTEMPTS,
    RUN,
    TEST_DEADLINE_S,
    WORKER,
    OrchestratorBackend,
    _claim_and_complete,
    _count,
    _finished,
    _run_finished_count,
    _run_status,
    _until,
)
from phalanx.agents.roles import recon_draft
from phalanx.core.errors import LeaseLostError
from phalanx.core.ids import task_id
from phalanx.core.types import (
    ChainSearchPayload,
    ChainStatus,
    Reservation,
    RunStatus,
    TaskDraft,
    TaskStatus,
    TaskType,
    WeaknessId,
)
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.llm.interface import Usage
from phalanx.orchestrator.orchestrator import Orchestrator, OrchestratorStores
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.uow.interface import TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork


async def _spend_everything(ledger: PostgresBudgetLedger) -> None:
    spend = Reservation(id="spend", run_id=RUN, amount_usd=BUDGET_USD)
    await ledger.reserve(spend, expires_in_s=LEASE_S)
    await ledger.settle("spend", usage=Usage(cost_usd=BUDGET_USD))


def _search(key: str) -> TaskDraft:
    return TaskDraft(
        id=task_id(RUN, TaskType.CHAIN_SEARCH, key),
        run_id=RUN,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
    )


class TestBudgetStopSequence(OrchestratorBackend):
    async def test_a_commit_in_flight_when_the_budget_ends_lands_before_the_report_and_counts(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        ledger: PostgresBudgetLedger,
        stores: OrchestratorStores,
        conn: asyncpg.Connection,
    ) -> None:
        claimed = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert claimed is not None
        spend = Reservation(id="spend", run_id=RUN, amount_usd=BUDGET_USD)
        await ledger.reserve(spend, expires_in_s=LEASE_S)
        await ledger.settle("spend", usage=Usage(cost_usd=BUDGET_USD))

        async with asyncio.timeout(TEST_DEADLINE_S):
            supervising = asyncio.create_task(seeded.supervise(RUN))
            await _until(lambda: stores.facts.budget_refused(RUN))
            await asyncio.sleep(FAST_POLL_S * 20)
            assert not supervising.done()
            assert await _run_finished_count(conn) == 0
            assert await _run_status(conn) == "running"

            stored = await evidence.put(RUN, EVIDENCE_TEXT)
            found = make_finding(RUN, claimed.task.id, (cite(stored),))
            chain = make_chain(
                RUN,
                (found.id,),
                status=ChainStatus.VALIDATED,
                weaknesses=(WeaknessId("leak-token"),),
                evidence=(stored,),
            )
            commit = TaskCommit(lease=claimed.lease, findings=(found,), chains=(chain,))
            await uow.commit(commit, max_attempts=MAX_ATTEMPTS)

            assert await supervising is RunStatus.BUDGET_EXHAUSTED

        finished = await _finished(conn)
        assert finished.status is RunStatus.BUDGET_EXHAUSTED
        assert finished.chains_found == 1
        assert await _run_status(conn) == "budget_exhausted"

    async def test_a_worker_paused_before_commit_is_fenced_and_the_report_stands(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        ledger: PostgresBudgetLedger,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
    ) -> None:
        held = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None
        await expire_lease(held.lease)
        await _spend_everything(ledger)

        async with asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        reported = await _finished(conn)

        stored = await evidence.put(RUN, EVIDENCE_TEXT)
        found = make_finding(RUN, held.task.id, (cite(stored),))
        with pytest.raises(LeaseLostError):
            await uow.commit(TaskCommit(lease=held.lease, findings=(found,)), max_attempts=2)

        assert await _finished(conn) == reported
        assert await _count(conn, "SELECT count(*) FROM findings") == 0
        task = await queue.get(held.task.id)
        assert task.status is TaskStatus.PENDING
        assert task.lease_version > held.lease.lease_version
        assert task.attempts == held.task.attempts, "the fence itself cost no attempt"

    async def test_a_commit_in_flight_under_an_expired_lease_lands_first_and_counts(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        ledger: PostgresBudgetLedger,
        expire_lease: ExpireLease,
        stores: OrchestratorStores,
        conn: asyncpg.Connection,
        migrated_dsn: str,
    ) -> None:
        """Holding its task's row, the commit is invisible to SKIP LOCKED, and nothing is claimable.

        A rival's uncommitted insert of the same finding parks it there, with the lock held.
        """
        held = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None
        await expire_lease(held.lease)
        stored = await evidence.put(RUN, EVIDENCE_TEXT)
        found = make_finding(RUN, held.task.id, (cite(stored),))
        chain = make_chain(
            RUN,
            (found.id,),
            status=ChainStatus.VALIDATED,
            weaknesses=(WeaknessId("leak-token"),),
            evidence=(stored,),
        )
        rival = await asyncpg.connect(migrated_dsn, timeout=CONNECT_TIMEOUT_S)
        hold = rival.transaction()
        await hold.start()
        await rival.execute(
            "INSERT INTO findings (id, run_id, kind, subject, key, title, reported_by) "
            "VALUES ($1, $2, $3, $4, $5, $6, $7)",
            found.id,
            RUN,
            found.kind.value,
            found.subject,
            found.key,
            found.title,
            held.task.id,
        )
        try:
            async with asyncio.timeout(TEST_DEADLINE_S):
                committing = asyncio.create_task(
                    uow.commit(
                        TaskCommit(lease=held.lease, findings=(found,), chains=(chain,)),
                        max_attempts=MAX_ATTEMPTS,
                    )
                )

                async def commit_is_parked() -> bool:
                    waiting = "SELECT count(*) FROM pg_locks WHERE NOT granted"
                    return await _count(conn, waiting) > 0

                await _until(commit_is_parked)
                await _spend_everything(ledger)
                supervising = asyncio.create_task(seeded.supervise(RUN))
                await _until(lambda: stores.facts.budget_refused(RUN))
                await asyncio.sleep(FAST_POLL_S * 20)
                assert not supervising.done(), "reported with a commit still in flight"
                assert await _run_finished_count(conn) == 0

                await hold.rollback()
                await committing
                assert await supervising is RunStatus.BUDGET_EXHAUSTED
        finally:
            await rival.close(timeout=CONNECT_TIMEOUT_S)

        assert (await _finished(conn)).chains_found == 1
        assert (await queue.get(held.task.id)).status is TaskStatus.COMPLETED

    async def test_every_held_task_goes_back_with_no_attempt_spent(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        ledger: PostgresBudgetLedger,
        conn: asyncpg.Connection,
    ) -> None:
        for zone in ("second", "third", "fourth"):
            await queue.enqueue(recon_draft(RUN, zone), max_attempts=MAX_ATTEMPTS)
        await _spend_everything(ledger)

        async with asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

        rows = await conn.fetch("SELECT status, attempts, lease_version FROM tasks")
        assert {row["status"] for row in rows} == {"pending"}
        assert {row["attempts"] for row in rows} == {0}
        assert {row["lease_version"] for row in rows} == {1}

    async def test_an_exhausted_task_is_buried_by_the_fence_and_appears_in_the_report(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        uow: PostgresUnitOfWork,
        ledger: PostgresBudgetLedger,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
    ) -> None:
        last = None
        for _ in range(MAX_ATTEMPTS):
            last = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
            assert last is not None
            await expire_lease(last.lease)
        assert last is not None
        await _spend_everything(ledger)

        async with asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

        assert (await queue.get(last.task.id)).status is TaskStatus.DEAD
        dead = "SELECT count(*) FROM events WHERE type = 'task_dead'"
        assert await _count(conn, dead) == 1
        with pytest.raises(LeaseLostError):
            await uow.commit(TaskCommit(lease=last.lease), max_attempts=MAX_ATTEMPTS)

    async def test_two_open_searches_end_as_one_pending_and_one_superseded(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        uow: PostgresUnitOfWork,
        ledger: PostgresBudgetLedger,
        expire_lease: ExpireLease,
        conn: asyncpg.Connection,
    ) -> None:
        """Handing the first one back takes the only pending slot, so the second must supersede."""
        await _claim_and_complete(queue)
        await queue.enqueue(_search("one"), max_attempts=MAX_ATTEMPTS)
        zombie = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert zombie is not None
        await expire_lease(zombie.lease)
        await queue.enqueue(_search("two"), max_attempts=MAX_ATTEMPTS)
        await _spend_everything(ledger)

        async with asyncio.timeout(TEST_DEADLINE_S):
            assert await seeded.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

        rows = await conn.fetch("SELECT status FROM tasks WHERE type = 'chain_search'")
        assert sorted(row["status"] for row in rows) == ["pending", "superseded"]
        with pytest.raises(LeaseLostError):
            await uow.commit(TaskCommit(lease=zombie.lease), max_attempts=MAX_ATTEMPTS)

    async def test_a_live_lease_still_holds_the_report_back(
        self,
        seeded: Orchestrator,
        queue: PostgresTaskQueue,
        ledger: PostgresBudgetLedger,
        stores: OrchestratorStores,
        conn: asyncpg.Connection,
    ) -> None:
        """A live holder is not fenced out: its work counts, so the report waits for it."""
        held = await queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None
        await _spend_everything(ledger)

        async with asyncio.timeout(TEST_DEADLINE_S):
            supervising = asyncio.create_task(seeded.supervise(RUN))
            await _until(lambda: stores.facts.budget_refused(RUN))
            await asyncio.sleep(FAST_POLL_S * 20)
            assert not supervising.done()
            await queue.complete(held.lease)
            assert await supervising is RunStatus.BUDGET_EXHAUSTED
        assert await _run_finished_count(conn) == 1
