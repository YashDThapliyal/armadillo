"""Recovery cases for PostgresTaskQueue, kept apart from test_queue_postgres.py's line budget."""

from __future__ import annotations

import pytest

from contracts.helpers import MAX_ATTEMPTS, claim_draft, recon
from integration.test_queue_postgres import FaultyDatabase, Pg, PostgresTests, _queue, _retrier
from phalanx.core.errors import DatabaseUnavailableError, LeaseLostError
from phalanx.core.types import TaskStatus
from phalanx.db import Database
from phalanx.queue.postgres import EXHAUSTED_PENDING_REASON

RETRY_ATTEMPTS = 3


class TestRetriesRunOut(PostgresTests):
    @pytest.fixture
    def faulty(self, database: Database) -> FaultyDatabase:
        return FaultyDatabase(database)

    async def test_complete_that_never_lands_surfaces_unavailable_and_keeps_the_lease(
        self, pg: Pg, faulty: FaultyDatabase
    ) -> None:
        claimed = await claim_draft(pg.queue, recon(pg.run_id))
        limited = _queue(faulty, retrier=_retrier(max_attempts=RETRY_ATTEMPTS))
        faulty.drop_before = RETRY_ATTEMPTS
        with pytest.raises(DatabaseUnavailableError):
            await limited.complete(claimed.lease)
        assert faulty.drop_before == 0  # every attempt was really made
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.LEASED
        await pg.queue.complete(claimed.lease)  # the lease is still good once the database is back
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED

    async def test_complete_that_landed_but_never_confirmed_surfaces_unavailable(
        self, pg: Pg, faulty: FaultyDatabase
    ) -> None:
        """Retries running out must not claim success or failure the queue cannot know."""
        claimed = await claim_draft(pg.queue, recon(pg.run_id))
        limited = _queue(faulty, retrier=_retrier(max_attempts=RETRY_ATTEMPTS))
        faulty.lose_ack = RETRY_ATTEMPTS
        with pytest.raises(DatabaseUnavailableError):
            await limited.complete(claimed.lease)
        assert (await pg.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED


class TestSecondCompleteAfterLostAcknowledgement(PostgresTests):
    async def test_a_separate_second_complete_is_lease_lost(
        self, pg: Pg, database: Database
    ) -> None:
        """Reconciliation covers one call's own retries only. A later call is strictly fenced."""
        faulty = FaultyDatabase(database)
        claimed = await claim_draft(faulty.queue, recon(pg.run_id))
        faulty.lose_ack = 1
        await faulty.queue.complete(claimed.lease)
        with pytest.raises(LeaseLostError):
            await faulty.queue.complete(claimed.lease)
        task = await pg.queue.get(claimed.task.id)
        assert (task.status, task.attempts) == (TaskStatus.COMPLETED, 1)


class TestDelayedExhaustedTask(PostgresTests):
    async def test_buried_only_once_due_and_never_leased(self, pg: Pg) -> None:
        stuck, live = recon(pg.run_id, "stuck"), recon(pg.run_id, "live")
        await pg.queue.enqueue(stuck, max_attempts=2)
        await pg.conn.execute(
            "UPDATE tasks SET attempts = 2, not_before = now() + interval '1 hour' WHERE id = $1",
            stuck.id,
        )
        assert await pg.claim() is None
        waiting = await pg.queue.get(stuck.id)
        assert (waiting.status, waiting.attempts) == (TaskStatus.PENDING, 2)
        assert await pg.queue.dead_letters(pg.run_id) == ()

        await pg.conn.execute(
            "UPDATE tasks SET not_before = now() - interval '1 second' WHERE id = $1", stuck.id
        )
        await pg.queue.enqueue(live, max_attempts=MAX_ATTEMPTS)
        claimed = await pg.claim()
        assert claimed is not None
        assert claimed.task.id == live.id
        assert (await pg.queue.get(stuck.id)).status is TaskStatus.DEAD
        dead = await pg.queue.dead_letters(pg.run_id)
        assert [(d.task_id, d.attempts, d.reason) for d in dead] == [
            (stuck.id, 2, EXHAUSTED_PENDING_REASON)
        ]
