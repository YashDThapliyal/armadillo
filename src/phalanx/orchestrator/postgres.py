"""Run records, the durable row every other table's foreign key points at, and facts about a run."""

from __future__ import annotations

from typing import Protocol

import asyncpg

from phalanx.agents.types import BUDGET_REFUSED_KEY_PREFIX
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.invariants import RunSnapshot
from phalanx.core.types import Run, RunId, RunStatus
from phalanx.db import Database, Retrier
from phalanx.orchestrator.interface import RunStore
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader

RUN_FINISHED_KEY = "run_finished"
DEFAULT_SNAPSHOT_TIMEOUT_MS = 30_000

# The schema ties finished_at to status, so a run created already finished needs one too.
_CREATE = """
INSERT INTO runs (
    id, scenario, seed, status, budget_usd, finished_at,
    scenario_digest, code_revision, prompt_revision, schema_revision
)
VALUES (
    $1, $2, $3, $4::text, $5, CASE WHEN $4::text = 'running' THEN NULL ELSE now() END,
    $6, $7, $8, $9
)
ON CONFLICT DO NOTHING
RETURNING id
"""

_GET = """
SELECT id, scenario, seed, status, budget_usd,
       scenario_digest, code_revision, prompt_revision, schema_revision
FROM runs WHERE id = $1
"""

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


_BLOCKED_ACTIONS = """
SELECT count(*) FROM verdicts
WHERE run_id = $1 AND decision = 'deny' AND decided_by <> 'fail_closed'
"""
_FAIL_CLOSED_ACTIONS = (
    "SELECT count(*) FROM verdicts WHERE run_id = $1 AND decided_by = 'fail_closed'"
)
_ELAPSED = """
SELECT GREATEST(EXTRACT(EPOCH FROM COALESCE(finished_at, now()) - created_at), 0)::float8
FROM runs WHERE id = $1
"""
_RECORDED_OUTCOME = "SELECT payload ->> 'status' FROM events WHERE run_id = $1 AND dedupe_key = $2"
_BUDGET_REFUSED = """
SELECT EXISTS (SELECT 1 FROM events WHERE run_id = $1 AND starts_with(dedupe_key, $2))
"""
_LIVE_LEASES = """
SELECT count(*) FROM tasks WHERE run_id = $1 AND status = 'leased' AND lease_expires_at > now()
"""


class RunFacts(Protocol):
    """What the final report needs and no frozen store contract offers."""

    async def blocked_actions(self, run_id: RunId) -> int:
        """How many actions a policy or judge decision denied. A fail-closed deny is not one."""
        ...

    async def fail_closed_actions(self, run_id: RunId) -> int:
        """How many actions were denied only because the supervisor could not reach a decision."""
        ...

    async def elapsed_s(self, run_id: RunId) -> float:
        """Seconds from the run's creation to its finish, or to now, on the database's clock."""
        ...

    async def recorded_outcome(self, run_id: RunId) -> RunStatus | None:
        """The status in the run's RUN_FINISHED event, or None if there is no such event yet."""
        ...

    async def budget_refused(self, run_id: RunId) -> bool:
        """Whether the run is stopping for budget: a worker's call was refused, or the orchestrator
        found the budget spent. Workers read this as well as writing it, and stop claiming on it.
        """
        ...

    async def live_leases(self, run_id: RunId) -> int:
        """How many of the run's tasks are leased with a lease not yet expired, on one clock."""
        ...

    async def snapshot(self, run_id: RunId) -> RunSnapshot:
        """The run's rows for the invariant checks, read at one instant.

        Raises ``PermanentError`` if they cannot be read as a snapshot at all.
        """
        ...


class PostgresRunFacts(RunFacts):
    """Plain reads, so all of them retry."""

    def __init__(
        self,
        database: Database,
        *,
        retrier: Retrier,
        snapshot_timeout_ms: int = DEFAULT_SNAPSHOT_TIMEOUT_MS,
    ) -> None:
        self._db = database
        self._retrier = retrier
        self._snapshots = PostgresSnapshotLoader(
            database, retrier=retrier, timeout_ms=snapshot_timeout_ms
        )

    async def _value(self, sql: str, *args: object) -> object:
        async def read() -> object:
            async with self._db.connection() as conn:
                return await conn.fetchval(sql, *args)

        return await self._retrier.run(read)

    async def _count(self, sql: str, run_id: RunId) -> int:
        count = await self._value(sql, run_id)
        if not isinstance(count, int):
            raise PermanentError(f"a count for run {run_id} is not a number")
        return count

    async def blocked_actions(self, run_id: RunId) -> int:
        return await self._count(_BLOCKED_ACTIONS, run_id)

    async def fail_closed_actions(self, run_id: RunId) -> int:
        return await self._count(_FAIL_CLOSED_ACTIONS, run_id)

    async def elapsed_s(self, run_id: RunId) -> float:
        elapsed = await self._value(_ELAPSED, run_id)
        if not isinstance(elapsed, float):
            raise PermanentError(f"run {run_id} has no timestamps to measure")
        return elapsed

    async def recorded_outcome(self, run_id: RunId) -> RunStatus | None:
        status = await self._value(_RECORDED_OUTCOME, run_id, RUN_FINISHED_KEY)
        return None if status is None else RunStatus(str(status))

    async def budget_refused(self, run_id: RunId) -> bool:
        return bool(await self._value(_BUDGET_REFUSED, run_id, BUDGET_REFUSED_KEY_PREFIX))

    async def live_leases(self, run_id: RunId) -> int:
        return await self._count(_LIVE_LEASES, run_id)

    async def snapshot(self, run_id: RunId) -> RunSnapshot:
        return await self._snapshots.load(run_id)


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
                    _CREATE,
                    run.id,
                    run.scenario,
                    run.seed,
                    run.status.value,
                    run.budget_usd,
                    run.scenario_digest,
                    run.code_revision,
                    run.prompt_revision,
                    run.schema_revision,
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
