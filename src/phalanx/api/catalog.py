"""Read-only questions about runs that the event log's interface does not answer.

Listing runs, and knowing where a run's log ends, so a stream or a replay can tell "caught up" from
"held back behind someone else's open transaction". The kill endpoint also reads who holds leases.
"""

from __future__ import annotations

from datetime import datetime
from typing import Protocol

import asyncpg

from phalanx.core.errors import NotFoundError
from phalanx.core.types import EventCursor, EventType, Frozen, RunId, RunStatus, WorkerId
from phalanx.db import Database, Retrier

_COLUMNS = """
id, scenario, seed, status, budget_usd::float8 AS budget_usd, spent_usd::float8 AS spent_usd,
created_at, finished_at
"""
_LIST = f"SELECT {_COLUMNS} FROM runs ORDER BY created_at DESC, id LIMIT $1"  # noqa: S608 - constant
_GET = f"SELECT {_COLUMNS} FROM runs WHERE id = $1"  # noqa: S608 - constant
# Straight from the table on purpose: this is the position a horizon-bound read will reach.
_TAIL = """
SELECT tx::text AS tx_text, seq FROM events WHERE run_id = $1 ORDER BY tx DESC, seq DESC LIMIT 1
"""
_LEASE_OWNERS = "SELECT DISTINCT lease_owner FROM tasks WHERE run_id = $1 AND status = 'leased'"
_WORKER_IDS = """
SELECT DISTINCT payload ->> 'worker_id' AS worker_id FROM events WHERE run_id = $1 AND type = $2
"""
_CHAOS_TARGET = """
SELECT payload ->> 'target' AS target FROM events WHERE run_id = $1 AND dedupe_key = $2
"""
# A worker ID is ``host-pid-uuid``, and the host may hold dashes of its own.
_PID_FROM_END = 2


class RunSummary(Frozen):
    id: RunId
    scenario: str
    seed: int
    status: RunStatus
    budget_usd: float
    spent_usd: float
    created_at: datetime
    finished_at: datetime | None = None


def worker_pid(worker_id: str) -> int | None:
    """The PID inside a worker ID, or ``None`` if it was not written by ``new_worker_id``."""
    parts = worker_id.rsplit("-", _PID_FROM_END)
    if len(parts) != _PID_FROM_END + 1 or not parts[-_PID_FROM_END].isdecimal():
        return None
    return int(parts[-_PID_FROM_END])


class RunCatalog(Protocol):
    async def list_runs(self, limit: int) -> tuple[RunSummary, ...]: ...

    async def get_run(self, run_id: RunId) -> RunSummary:
        """Raises ``NotFoundError`` if there is no such run."""
        ...

    async def tail(self, run_id: RunId) -> EventCursor | None:
        """The last committed event's position, or ``None`` for an empty log."""
        ...

    async def lease_holders(self, run_id: RunId) -> frozenset[int]:
        """The PIDs of the workers holding a task right now."""
        ...

    async def worker_ids(self, run_id: RunId) -> tuple[WorkerId, ...]:
        """Every worker that has announced itself in this run's log."""
        ...

    async def recorded_chaos_target(self, run_id: RunId, dedupe_key: str) -> str | None:
        """What the injection logged under this key was aimed at, or ``None`` if there is none."""
        ...


def _summary(row: asyncpg.Record) -> RunSummary:
    return RunSummary.model_validate(dict(row))


class PostgresRunCatalog(RunCatalog):
    def __init__(self, database: Database, *, retrier: Retrier) -> None:
        self._db = database
        self._retrier = retrier

    async def _fetch(self, sql: str, *args: object) -> list[asyncpg.Record]:
        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(sql, *args)

        return await self._retrier.run(read)

    async def list_runs(self, limit: int) -> tuple[RunSummary, ...]:
        return tuple(_summary(row) for row in await self._fetch(_LIST, limit))

    async def get_run(self, run_id: RunId) -> RunSummary:
        rows = await self._fetch(_GET, run_id)
        if not rows:
            raise NotFoundError(f"no run {run_id}")
        return _summary(rows[0])

    async def tail(self, run_id: RunId) -> EventCursor | None:
        rows = await self._fetch(_TAIL, run_id)
        return EventCursor(tx=int(rows[0]["tx_text"]), seq=rows[0]["seq"]) if rows else None

    async def lease_holders(self, run_id: RunId) -> frozenset[int]:
        owners = (row["lease_owner"] for row in await self._fetch(_LEASE_OWNERS, run_id))
        return frozenset(pid for pid in map(worker_pid, owners) if pid is not None)

    async def worker_ids(self, run_id: RunId) -> tuple[WorkerId, ...]:
        rows = await self._fetch(_WORKER_IDS, run_id, EventType.WORKER_STARTED.value)
        return tuple(WorkerId(row["worker_id"]) for row in rows)

    async def recorded_chaos_target(self, run_id: RunId, dedupe_key: str) -> str | None:
        rows = await self._fetch(_CHAOS_TARGET, run_id, dedupe_key)
        return rows[0]["target"] if rows else None
