"""The append-only event log. A reader following the cursor sees every committed event exactly once.

Sequence numbers are handed out before commit, so a reader that advanced past seq 6 could never see
a seq 5 that committed later. The position is therefore ``(tx, seq)``, where ``tx`` is the writing
transaction's ID, and a read returns only ``tx < pg_snapshot_xmin(pg_current_snapshot())``: below
the oldest transaction still running. Everything below that horizon has finished, and anything that
commits later has a ``tx`` at or above it, so it sorts after any cursor a reader can hold.

The horizon is cluster-wide: a transaction left open anywhere on the server, even in another
database, holds back delivery here until it ends. That delays events and never loses them. Only
transactions holding a transaction ID count, so plain readers, snapshots included, do not.

``xid8`` crosses the wire as text, since it is an unsigned 64-bit value with no asyncpg codec to
rely on.
"""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import AsyncIterator

import asyncpg

from phalanx.core.errors import PermanentError
from phalanx.core.types import Event, EventCursor, EventDraft, RunId
from phalanx.db import Database, DbConnection, Retrier
from phalanx.events.interface import EventLog

_INSERT = """
INSERT INTO events (run_id, type, payload, dedupe_key)
VALUES ($1, $2, $3::jsonb, $4)
ON CONFLICT DO NOTHING
"""

# The text form has its own name on purpose. Called ``tx``, it is what ORDER BY tx means, and
# transaction IDs sort as strings, with 10 before 9. A test pins the plan to the index order.
READ_AFTER_SQL = """
SELECT tx::text AS tx_text, seq, run_id, type, payload, dedupe_key, occurred_at
FROM events
WHERE run_id = $1
  AND (tx, seq) > ($2::text::xid8, $3::bigint)
  AND tx < pg_snapshot_xmin(pg_current_snapshot())
ORDER BY tx, seq
LIMIT $4
"""


async def write_event(conn: DbConnection, draft: EventDraft) -> None:
    """Append on the caller's connection, so the event shares the caller's transaction.

    No conflict target: the only way to conflict is the dedupe index, which means "no-op".
    """
    await conn.execute(
        _INSERT, draft.run_id, draft.type.value, json.dumps(draft.payload), draft.dedupe_key
    )


def _event_from_row(row: asyncpg.Record) -> Event:
    return Event(
        tx=int(row["tx_text"]),
        seq=row["seq"],
        run_id=row["run_id"],
        type=row["type"],
        payload=json.loads(row["payload"]),
        dedupe_key=row["dedupe_key"],
        occurred_at=row["occurred_at"],
    )


class PostgresEventLog(EventLog):
    """Safe across processes. Readers poll: enough for a demo UI, and no moving parts."""

    def __init__(self, database: Database, *, retrier: Retrier, stream_batch: int) -> None:
        if stream_batch < 1:
            raise ValueError("stream_batch must be at least 1")
        self._db = database
        self._retrier = retrier
        self._stream_batch = stream_batch

    async def append(self, draft: EventDraft) -> None:
        """Only a keyed event is retried. An unkeyed one may have landed before a connection was
        lost, and a retry would log it twice, so that failure goes to the caller, who can decide.
        """

        async def insert() -> None:
            async with self._db.connection() as conn:
                await write_event(conn, draft)

        if draft.dedupe_key is None:
            await insert()
        else:
            await self._retrier.run(insert)

    async def read_after(
        self, run_id: RunId, cursor: EventCursor, *, limit: int
    ) -> tuple[Event, ...]:
        if limit < 0:
            raise PermanentError(f"limit must not be negative, got {limit}")

        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(READ_AFTER_SQL, run_id, str(cursor.tx), cursor.seq, limit)

        return tuple(_event_from_row(row) for row in await self._retrier.run(read))

    async def stream(
        self, run_id: RunId, cursor: EventCursor, *, poll_interval_s: float
    ) -> AsyncIterator[Event]:
        """Polls only when caught up. Cancelling the consumer cancels the read or the sleep."""
        if not (math.isfinite(poll_interval_s) and poll_interval_s > 0):
            raise PermanentError(f"poll_interval_s out of range: {poll_interval_s}")
        position = cursor
        while True:
            batch = await self.read_after(run_id, position, limit=self._stream_batch)
            for event in batch:
                yield event
                position = event.cursor
            if not batch:
                await asyncio.sleep(poll_interval_s)
