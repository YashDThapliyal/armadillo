"""Run records: the durable row every other table's foreign key points at."""

from __future__ import annotations

import asyncpg

from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import Run, RunId, RunStatus
from phalanx.db import Database, Retrier
from phalanx.orchestrator.interface import RunStore

# The schema ties finished_at to status, so a run created already finished needs one too.
_CREATE = """
INSERT INTO runs (id, scenario, seed, status, budget_usd, finished_at)
VALUES ($1, $2, $3, $4::text, $5, CASE WHEN $4::text = 'running' THEN NULL ELSE now() END)
ON CONFLICT DO NOTHING
RETURNING id
"""

_GET = "SELECT id, scenario, seed, status, budget_usd FROM runs WHERE id = $1"

# The outer SELECT reads the statement's snapshot, from before the update, so it answers "does this
# run exist" whether or not the update matched.
_FINISH = """
WITH finished AS (
    UPDATE runs
    SET status = $2, finished_at = now()
    WHERE id = $1 AND status = 'running'
)
SELECT EXISTS (SELECT 1 FROM runs WHERE id = $1)
"""


class PostgresRunStore(RunStore):
    """Everything here is idempotent, so all of it retries.

    If ``create`` loses the acknowledgement of a commit that landed, the retry reports False for the
    run it created. That matches what a resume sees, and no state depends on the difference.
    """

    def __init__(self, database: Database, *, retrier: Retrier) -> None:
        self._db = database
        self._retrier = retrier

    async def create(self, run: Run) -> bool:
        async def insert() -> bool:
            async with self._db.connection() as conn:
                created = await conn.fetchval(
                    _CREATE, run.id, run.scenario, run.seed, run.status.value, run.budget_usd
                )
            return created is not None

        return await self._retrier.run(insert)

    async def get(self, run_id: RunId) -> Run:
        async def read() -> asyncpg.Record | None:
            async with self._db.connection() as conn:
                return await conn.fetchrow(_GET, run_id)

        row = await self._retrier.run(read)
        if row is None:
            raise NotFoundError(f"run {run_id} does not exist")
        return Run.model_validate(dict(row))

    async def finish(self, run_id: RunId, status: RunStatus) -> None:
        if status is RunStatus.RUNNING:
            raise PermanentError("finish needs a terminal status, not running")

        async def write() -> bool:
            async with self._db.connection() as conn:
                return bool(await conn.fetchval(_FINISH, run_id, status.value))

        if not await self._retrier.run(write):
            raise NotFoundError(f"run {run_id} does not exist")
