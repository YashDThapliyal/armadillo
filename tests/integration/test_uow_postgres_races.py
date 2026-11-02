"""A commit racing a claim, every interleaving forced with real locks and no sleeps.

The gate is a test trigger that makes each UPDATE of ``tasks`` wait on an advisory lock the test
holds, so an operation can be frozen mid-flight with its row locks still held. ``until_blocked``
then watches ``pg_stat_activity`` until the expected backends really are waiting. Whatever a test
asserts next is a fact of that interleaving, never a matter of timing.
"""

from __future__ import annotations

import asyncio
from typing import Any

import asyncpg
import pytest

from contracts.helpers import (
    LEASE_S,
    MAX_ATTEMPTS,
    WORKER_1,
    WORKER_2,
    chain_search,
    claim_draft,
    make_node,
    recon,
)
from integration.conftest import connect
from integration.test_uow_postgres import (
    BLOCK_DEADLINE_S,
    INSTALL_GATE,
    Gate,
    Pg,
    PostgresTests,
    make_retrier,
    table_dump,
    until_blocked,
)
from phalanx.core.errors import LeaseLostError, NotFoundError, SerializationConflictError
from phalanx.core.types import Capability, ClaimedTask, TaskStatus
from phalanx.db import Database
from phalanx.uow.interface import CommitResult, TaskCommit
from phalanx.uow.postgres import PostgresUnitOfWork

CLOSE_TIMEOUT_S = 5.0
DMZ = Capability("network:dmz")
INSERT_RAW_CHAIN_SEARCH = """
INSERT INTO tasks (id, run_id, type, payload, max_attempts)
VALUES ($1, $2, 'chain_search', '{"kind": "chain_search"}', 3)
"""


@pytest.fixture
async def gate(conn: asyncpg.Connection) -> Gate:
    await conn.execute(INSTALL_GATE)
    return Gate(conn)


async def _expire(pg: Pg, claimed: ClaimedTask) -> None:
    await pg.conn.execute(
        "UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1",
        claimed.task.id,
    )


async def _row(pg: Pg, task_id: str) -> tuple[Any, ...]:
    row = await pg.conn.fetchrow(
        "SELECT status, lease_version, lease_owner, attempts FROM tasks WHERE id = $1", task_id
    )
    assert row is not None
    return tuple(row)


async def _claim(pg: Pg) -> Any:
    """Bounded, so a claim wrongly stuck behind the gate fails the test instead of stalling it."""
    return await asyncio.wait_for(
        pg.queue.claim(pg.run, WORKER_2, lease_duration_s=LEASE_S), BLOCK_DEADLINE_S
    )


class TestLeaseExpiresMidCommit(PostgresTests):
    """A worker's lease runs out as it commits, and another worker reclaims the task.

    Both orders of that race, with the same starting point: worker 1 holds an expired lease, and
    nobody has reclaimed yet. Exactly one side wins, and the task row says which.
    """

    async def test_reclaim_first_the_zombie_commit_waits_then_loses_and_writes_nothing(
        self, pg: Pg, gate: Gate
    ) -> None:
        zombie = await claim_draft(pg.queue, recon(pg.run), worker=WORKER_1)
        commit = TaskCommit(
            lease=zombie.lease, nodes=(make_node(pg.run),), granted=frozenset({DMZ})
        )
        await _expire(pg, zombie)
        await gate.close()

        # The reclaim holds the task row, uncommitted, version already bumped.
        reclaim = asyncio.create_task(_claim(pg))
        await until_blocked(pg.conn, 1)

        # The zombie's FOR UPDATE now queues behind that row lock.
        committing = asyncio.create_task(pg.commit(commit))
        await until_blocked(pg.conn, 2)

        # The reclaim commits first, so the zombie wakes to find version 2 where it held version 1.
        await gate.open()
        winner = await reclaim
        assert winner is not None
        assert winner.lease.lease_version == 2
        with pytest.raises(LeaseLostError):
            await committing

        assert await _row(pg, zombie.task.id) == ("leased", 2, WORKER_2, 2)
        assert (await pg.graph.read_slice(pg.run)).nodes == ()
        assert (await pg.graph.attacker_state(pg.run)).capabilities == frozenset()

    async def test_commit_first_the_reclaim_skips_the_row_and_the_commit_wins(
        self, pg: Pg, gate: Gate
    ) -> None:
        holder = await claim_draft(pg.queue, recon(pg.run), worker=WORKER_1)
        commit = TaskCommit(
            lease=holder.lease, nodes=(make_node(pg.run),), granted=frozenset({DMZ})
        )
        await _expire(pg, holder)
        await gate.close()

        # The commit holds the task row, frozen at its last statement with everything else written.
        committing = asyncio.create_task(pg.commit(commit))
        await until_blocked(pg.conn, 1)

        # The expired task looks claimable, but SKIP LOCKED passes over it, without waiting.
        assert await _claim(pg) is None

        # An expired lease that nobody reclaimed can still commit: a claim fences, expiry does not.
        await gate.open()
        assert await committing == CommitResult()

        assert await _row(pg, holder.task.id) == ("completed", 1, None, 1)
        assert len((await pg.graph.read_slice(pg.run)).nodes) == 1
        assert (await pg.graph.attacker_state(pg.run)).capabilities == {DMZ}

        # And nobody can claim it afterwards.
        assert await _claim(pg) is None
        assert await _row(pg, holder.task.id) == ("completed", 1, None, 1)

    async def test_a_commit_queued_behind_its_own_retry_reports_the_first_as_landed(
        self, pg: Pg, gate: Gate
    ) -> None:
        """Two tries of one commit: the second waits on the lock, then sees the first's result."""
        holder = await claim_draft(pg.queue, recon(pg.run))
        commit = TaskCommit(lease=holder.lease, nodes=(make_node(pg.run),))
        await gate.close()
        first = asyncio.create_task(pg.commit(commit))
        await until_blocked(pg.conn, 1)
        second = asyncio.create_task(pg.commit(commit))
        await until_blocked(pg.conn, 2)
        await gate.open()
        assert await first == CommitResult()
        assert await second == CommitResult(already_committed=True)

    @pytest.mark.parametrize("outcome", ["release", "fail"])
    async def test_a_commit_waiting_on_its_own_workers_return_is_fenced(
        self, pg: Pg, gate: Gate, outcome: str
    ) -> None:
        holder = await claim_draft(pg.queue, recon(pg.run))
        await gate.close()
        if outcome == "release":
            returning = asyncio.create_task(pg.queue.release(holder.lease))
        else:
            returning = asyncio.create_task(
                pg.queue.fail(holder.lease, error="x", retry_delay_s=0.0, retryable=True)
            )
        await until_blocked(pg.conn, 1)
        committing = asyncio.create_task(pg.commit(TaskCommit(lease=holder.lease)))
        await until_blocked(pg.conn, 2)
        await gate.open()
        await returning
        with pytest.raises(LeaseLostError):
            await committing
        assert (await pg.queue.get(holder.task.id)).status is TaskStatus.PENDING


class TestCoalescedChainSearch(PostgresTests):
    """A trigger's results must reach a search that starts after them. Every way that could fail."""

    async def _prepare(self, pg: Pg) -> tuple[ClaimedTask, TaskCommit, str]:
        """A worker about to commit a coalescing trigger, with one chain search already pending."""
        pending = chain_search(pg.run, "pending")
        trigger = chain_search(pg.run, "trigger")
        # Claim first, so the pending search is the only thing a later claim can find.
        holder = await claim_draft(pg.queue, recon(pg.run))
        await pg.queue.enqueue(pending, max_attempts=MAX_ATTEMPTS)
        found = await pg.finding(holder)
        commit = TaskCommit(lease=holder.lease, findings=(found,), follow_ups=(trigger,))
        return holder, commit, pending.id

    async def test_while_the_commit_is_open_no_claimer_can_take_the_search(
        self, pg: Pg, gate: Gate
    ) -> None:
        """The heart of it: the search cannot start, and read the graph, before these results land.

        Without the lock, this claim would succeed here, and the search would read a graph with
        no finding in it, while the trigger that was meant to wake it had been coalesced away.
        """
        _, commit, pending_id = await self._prepare(pg)
        await gate.close()
        committing = asyncio.create_task(pg.commit(commit))
        await until_blocked(pg.conn, 1)
        assert await _claim(pg) is None
        await gate.open()
        result = await committing
        assert result.new_tasks == 0

        search = await _claim(pg)
        assert search is not None
        assert search.task.id == pending_id
        assert len(await pg.graph.findings(pg.run)) == 1

    async def test_a_claim_holding_the_search_makes_the_trigger_try_again_and_add_its_own(
        self, pg: Pg, gate: Gate
    ) -> None:
        """The loop. The claim has the row and has not committed, so the insert still conflicts.

        Waiting on the row, the lock wakes to find it no longer pending. That running search may
        have read the graph already, so this trigger must add a search of its own.
        """
        _, commit, pending_id = await self._prepare(pg)
        await gate.close()
        claiming = asyncio.create_task(_claim(pg))
        await until_blocked(pg.conn, 1)
        committing = asyncio.create_task(pg.commit(commit))
        await until_blocked(pg.conn, 2)
        await gate.open()
        claimed = await claiming
        assert claimed is not None
        assert claimed.task.id == pending_id
        assert (await committing).new_tasks == 1
        trigger = chain_search(pg.run, "trigger")
        assert (await pg.queue.get(trigger.id)).status is TaskStatus.PENDING
        assert (await pg.queue.stats(pg.run)).pending == 1

    @pytest.mark.parametrize(
        ("outcome", "new_tasks"),
        [("commit", 0), ("rollback", 1)],
    )
    async def test_an_uncommitted_rival_search_decides_the_insert(
        self, pg: Pg, migrated_dsn: str, outcome: str, new_tasks: int
    ) -> None:
        """A rival insert is invisible to any query, yet the index makes this commit wait for it."""
        holder = await claim_draft(pg.queue, recon(pg.run))
        rival = await connect(migrated_dsn)
        try:
            transaction = rival.transaction()
            await transaction.start()
            await rival.execute(INSERT_RAW_CHAIN_SEARCH, "rival", pg.run)
            committing = asyncio.create_task(
                pg.commit(TaskCommit(lease=holder.lease, follow_ups=(chain_search(pg.run),)))
            )
            await until_blocked(pg.conn, 1)
            await getattr(transaction, outcome)()
            assert (await committing).new_tasks == new_tasks
        finally:
            await rival.close(timeout=CLOSE_TIMEOUT_S)
        assert (await pg.queue.stats(pg.run)).pending == 1

    async def test_after_joining_a_rival_the_lock_is_held_on_the_rival(
        self, pg: Pg, gate: Gate, migrated_dsn: str
    ) -> None:
        holder = await claim_draft(pg.queue, recon(pg.run))
        rival = await connect(migrated_dsn)
        try:
            transaction = rival.transaction()
            await transaction.start()
            await rival.execute(INSERT_RAW_CHAIN_SEARCH, "rival", pg.run)
            await gate.close()
            committing = asyncio.create_task(
                pg.commit(TaskCommit(lease=holder.lease, follow_ups=(chain_search(pg.run),)))
            )
            await until_blocked(pg.conn, 1)
            await transaction.commit()
            # Wait for the commit to reach its completion, where the gate freezes it, lock held.
            await _until_row_locked(pg, "rival")
            assert await _claim(pg) is None
            await gate.open()
            assert (await committing).new_tasks == 0
        finally:
            await rival.close(timeout=CLOSE_TIMEOUT_S)
        search = await _claim(pg)
        assert search is not None
        assert search.task.id == "rival"

    async def test_a_trigger_with_the_pending_searchs_own_id_still_locks_it(
        self, pg: Pg, gate: Gate
    ) -> None:
        """The ID existing is not reason enough to skip the lock when that row is what's pending."""
        trigger = chain_search(pg.run, "same")
        holder = await claim_draft(pg.queue, recon(pg.run))
        await pg.queue.enqueue(trigger, max_attempts=MAX_ATTEMPTS)
        await gate.close()
        committing = asyncio.create_task(
            pg.commit(TaskCommit(lease=holder.lease, follow_ups=(trigger,)))
        )
        await until_blocked(pg.conn, 1)
        assert await _claim(pg) is None
        await gate.open()
        assert (await committing).new_tasks == 0

    async def test_an_id_that_exists_with_none_pending_is_a_plain_duplicate(self, pg: Pg) -> None:
        trigger = chain_search(pg.run, "same")
        finished = await claim_draft(pg.queue, trigger)
        await pg.queue.complete(finished.lease)
        holder = await claim_draft(pg.queue, recon(pg.run))
        result = await pg.commit(TaskCommit(lease=holder.lease, follow_ups=(trigger,)))
        assert result.new_tasks == 0
        assert (await pg.queue.stats(pg.run)).pending == 0

    async def test_running_out_of_attempts_rolls_back_as_a_conflict(
        self, pg: Pg, gate: Gate, database: Database
    ) -> None:
        """The bound. Lost once with one attempt allowed: a conflict, retryable, nothing written."""
        holder, commit, _ = await self._prepare(pg)
        strict = PostgresUnitOfWork(
            database, retrier=make_retrier(max_attempts=1), max_coalesce_attempts=1
        )
        await gate.close()
        claiming = asyncio.create_task(_claim(pg))
        await until_blocked(pg.conn, 1)
        committing = asyncio.create_task(strict.commit(commit, max_attempts=MAX_ATTEMPTS))
        await until_blocked(pg.conn, 2)
        await gate.open()
        assert await claiming is not None
        with pytest.raises(SerializationConflictError):
            await committing
        assert await pg.graph.findings(pg.run) == ()
        assert (await pg.queue.get(holder.task.id)).status is TaskStatus.LEASED
        with pytest.raises(NotFoundError):
            await pg.queue.get(chain_search(pg.run, "trigger").id)
        assert (await pg.commit(commit)).new_tasks == 1

    async def test_a_chain_search_can_coalesce_its_own_follow_up(self, pg: Pg) -> None:
        """A search that emits a search: its own row is leased, so the new one is added."""
        search = await claim_draft(pg.queue, chain_search(pg.run, "running"))
        result = await pg.commit(
            TaskCommit(lease=search.lease, follow_ups=(chain_search(pg.run, "next"),))
        )
        assert result.new_tasks == 1
        assert (await pg.queue.stats(pg.run)).pending == 1
        assert (await pg.queue.get(search.task.id)).status is TaskStatus.COMPLETED

    async def test_no_interleaving_leaves_tables_half_written_when_refused(
        self, pg: Pg, gate: Gate
    ) -> None:
        """A zombie's coalescing commit is refused before it locks anything else."""
        zombie, commit, pending_id = await self._prepare(pg)
        await _expire(pg, zombie)
        reclaimed = await _claim(pg)
        assert reclaimed is not None
        assert reclaimed.task.id == zombie.task.id
        before = await table_dump(pg.conn)
        with pytest.raises(LeaseLostError):
            await pg.commit(commit)
        assert await table_dump(pg.conn) == before
        assert (await pg.queue.get(pending_id)).status is TaskStatus.PENDING


async def _until_row_locked(pg: Pg, task_id: str) -> None:
    """Poll by round trip until another transaction holds this row, as a claim would see it."""
    async with asyncio.timeout(BLOCK_DEADLINE_S):
        while True:
            free = await pg.conn.fetchval(
                "SELECT id FROM tasks WHERE id = $1 FOR UPDATE SKIP LOCKED", task_id
            )
            if free is None:
                return
