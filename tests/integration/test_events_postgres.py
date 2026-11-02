"""PostgresEventLog: the contract suite, then the guarantee the ``tx`` column exists for.

Two connections with their transactions held open by hand, so each overtaking is forced.

The read horizon is cluster-wide, so an unrelated transaction on a shared test server can delay
delivery. Tests that wait for an event therefore poll by round trip with a deadline, and tests
that assert an event is held back still hold, since a lower horizon only holds back more.
"""

from __future__ import annotations

import asyncio
import json
from collections import Counter
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from itertools import pairwise
from typing import Any

import asyncpg
import pytest

from contracts.events_contract import EventLogContract, _visible
from contracts.helpers import READ_ALL, make_event
from integration.conftest import connect
from integration.test_uow_postgres import PostgresBackend, make_retrier
from phalanx.core.errors import DatabaseUnavailableError, PermanentError
from phalanx.core.types import Event, EventCursor, EventDraft, RunId
from phalanx.db import Database
from phalanx.events.postgres import READ_AFTER_SQL, PostgresEventLog, write_event

CLOSE_TIMEOUT_S = 5.0
WAIT_S = 20.0
POLL_S = 0.001
WRITERS = 16
TRANSACTIONS_PER_WRITER = 10
EVENTS_PER_TRANSACTION = 3
READER_PAGE = 7
BULK_EVENTS = 20_000


class EventBackend(PostgresBackend):
    @pytest.fixture
    def in_flight_append(
        self, migrated_dsn: str
    ) -> Callable[[EventDraft], AbstractAsyncContextManager[None]]:
        @asynccontextmanager
        async def append(draft: EventDraft) -> AsyncIterator[None]:
            writer = await connect(migrated_dsn)
            try:
                async with writer.transaction():
                    await write_event(writer, draft)
                    yield
            finally:
                await writer.close(timeout=CLOSE_TIMEOUT_S)

        return append

    @pytest.fixture
    async def writers(self, migrated_dsn: str) -> AsyncIterator[tuple[Any, Any]]:
        one, two = await connect(migrated_dsn), await connect(migrated_dsn)
        try:
            yield one, two
        finally:
            await one.close(timeout=CLOSE_TIMEOUT_S)
            await two.close(timeout=CLOSE_TIMEOUT_S)


class TestPostgresEventLog(EventBackend, EventLogContract):
    """Every sentence of the interface, against the real thing."""


async def _read_until(
    events: PostgresEventLog, run: RunId, cursor: EventCursor, count: int
) -> tuple[Event, ...]:
    """Follow the log by round trip until ``count`` events have arrived."""
    async with asyncio.timeout(WAIT_S):
        while True:
            read = await events.read_after(run, cursor, limit=READ_ALL)
            if len(read) >= count:
                return read


async def _hold_xid(conn: Any) -> Any:
    """Open a transaction and force its transaction ID, fixing its place in the ``tx`` order."""
    transaction = conn.transaction()
    await transaction.start()
    await conn.fetchval("SELECT pg_current_xact_id()::text")
    return transaction


class TestLateCommitIsNeverSkipped(EventBackend):
    async def test_a_lower_seq_committing_after_the_reader_advanced_arrives_exactly_once(
        self, events: PostgresEventLog, run_id: RunId, writers: tuple[Any, Any]
    ) -> None:
        """Why the cursor is not just ``seq``.

        A holds a lower sequence number than B and stays open. B commits. The reader advances to
        B, past A's number, while A is still open. A commits. A cursor of ``seq`` alone has moved
        past A for good, and A is lost. Ordering by ``(tx, seq)`` delivers it, exactly once.
        """
        conn_b, conn_a = writers
        # The transaction IDs are taken in this order, so B sorts first and A cannot hold B back.
        tx_b = await _hold_xid(conn_b)
        tx_a = await _hold_xid(conn_a)
        await write_event(conn_a, make_event(run_id, note="A"))
        await write_event(conn_b, make_event(run_id, note="B"))
        await tx_b.commit()

        first = await _read_until(events, run_id, EventCursor(), 1)
        assert [e.payload["note"] for e in first] == ["B"]
        cursor = first[-1].cursor

        assert await events.read_after(run_id, cursor, limit=READ_ALL) == ()
        await tx_a.commit()

        second = await _read_until(events, run_id, cursor, 1)
        assert [e.payload["note"] for e in second] == ["A"]
        assert second[0].seq < first[0].seq  # A seq-only reader would have skipped this event.
        assert await events.read_after(run_id, second[-1].cursor, limit=READ_ALL) == ()
        everything = await events.read_after(run_id, EventCursor(), limit=READ_ALL)
        assert [e.payload["note"] for e in everything] == ["B", "A"]

    async def test_a_transaction_in_flight_holds_back_everyone_behind_it(
        self, events: PostgresEventLog, run_id: RunId, writers: tuple[Any, Any]
    ) -> None:
        """The opposite case: A's ID is lower, so B must wait, or the reader would pass A's slot."""
        conn_a, conn_b = writers
        tx_a = await _hold_xid(conn_a)
        await write_event(conn_a, make_event(run_id, note="A"))
        async with conn_b.transaction():
            await write_event(conn_b, make_event(run_id, note="B"))
        assert await events.read_after(run_id, EventCursor(), limit=READ_ALL) == ()
        await tx_a.commit()
        read = await _read_until(events, run_id, EventCursor(), 2)
        assert [e.payload["note"] for e in read] == ["A", "B"]

    async def test_an_id_held_with_no_events_yet_still_holds_the_horizon(
        self, events: PostgresEventLog, run_id: RunId, writers: tuple[Any, Any]
    ) -> None:
        """Seq order is the reverse of tx order here, and a reader still cannot miss the slow."""
        conn_slow, conn_fast = writers
        slow = await _hold_xid(conn_slow)
        async with conn_fast.transaction():
            await write_event(conn_fast, make_event(run_id, note="fast"))
        assert await events.read_after(run_id, EventCursor(), limit=READ_ALL) == ()
        await write_event(conn_slow, make_event(run_id, note="slow"))
        await slow.commit()
        read = await _read_until(events, run_id, EventCursor(), 2)
        assert [e.payload["note"] for e in read] == ["slow", "fast"]
        assert read[0].seq > read[1].seq

    async def test_a_rolled_back_transaction_leaves_no_event_and_no_stall(
        self, events: PostgresEventLog, run_id: RunId, writers: tuple[Any, Any]
    ) -> None:
        conn_a, conn_b = writers
        tx_a = await _hold_xid(conn_a)
        await write_event(conn_a, make_event(run_id, note="A"))
        async with conn_b.transaction():
            await write_event(conn_b, make_event(run_id, note="B"))
        await tx_a.rollback()
        read = await _read_until(events, run_id, EventCursor(), 1)
        assert [e.payload["note"] for e in read] == ["B"]

    async def test_a_stream_delivers_a_late_commit_exactly_once(
        self, events: PostgresEventLog, run_id: RunId, writers: tuple[Any, Any]
    ) -> None:
        conn_b, conn_a = writers
        tx_b = await _hold_xid(conn_b)
        tx_a = await _hold_xid(conn_a)
        await write_event(conn_a, make_event(run_id, note="A"))
        await write_event(conn_b, make_event(run_id, note="B"))
        stream = events.stream(run_id, EventCursor(), poll_interval_s=POLL_S)
        await tx_b.commit()
        assert (await asyncio.wait_for(anext(stream), WAIT_S)).payload["note"] == "B"
        await tx_a.commit()
        assert (await asyncio.wait_for(anext(stream), WAIT_S)).payload["note"] == "A"
        await stream.aclose()


class TestOrder(EventBackend):
    async def test_transaction_ids_sort_as_numbers_not_as_strings(
        self, events: PostgresEventLog, conn: asyncpg.Connection, run_id: RunId
    ) -> None:
        """Across a change in digit count, where text order and numeric order disagree."""
        await conn.execute(
            "INSERT INTO events (tx, run_id, type) VALUES"
            " ('9'::xid8, $1, 'agent_step'), ('10'::xid8, $1, 'agent_step')",
            run_id,
        )
        read = await _read_until(events, run_id, EventCursor(), 2)
        assert [event.tx for event in read] == [9, 10]


class TestManyWriters(EventBackend):
    async def test_a_reader_following_many_writers_sees_every_event_exactly_once(
        self, events: PostgresEventLog, database: Database, run_id: RunId
    ) -> None:
        """Overlapping transactions of several events each, with the reader keeping up by pages."""
        total = WRITERS * TRANSACTIONS_PER_WRITER * EVENTS_PER_TRANSACTION
        seen: Counter[str] = Counter()
        positions: list[tuple[int, int]] = []

        async def write(writer: int) -> None:
            for transaction in range(TRANSACTIONS_PER_WRITER):
                async with database.transaction() as conn:
                    for n in range(EVENTS_PER_TRANSACTION):
                        note = f"{writer}.{transaction}.{n}"
                        await write_event(conn, make_event(run_id, note=note))
                        await asyncio.sleep(0)

        async def follow() -> None:
            cursor = EventCursor()
            while len(positions) < total:
                for event in await events.read_after(run_id, cursor, limit=READER_PAGE):
                    seen[str(event.payload["note"])] += 1
                    positions.append((event.tx, event.seq))
                    cursor = event.cursor

        reader = asyncio.create_task(follow())
        await asyncio.gather(*(write(n) for n in range(WRITERS)))
        await asyncio.wait_for(reader, WAIT_S)

        assert len(seen) == total
        assert set(seen.values()) == {1}
        assert positions == sorted(positions)
        assert len(set(positions)) == total

    async def test_one_transactions_events_are_contiguous_for_a_reader(
        self, events: PostgresEventLog, database: Database, run_id: RunId
    ) -> None:
        async def write(name: str) -> None:
            async with database.transaction() as conn:
                for n in range(EVENTS_PER_TRANSACTION):
                    await write_event(conn, make_event(run_id, note=f"{name}.{n}"))
                    await asyncio.sleep(0)

        await asyncio.gather(*(write(str(n)) for n in range(WRITERS)))
        read = await _read_until(events, run_id, EventCursor(), WRITERS * EVENTS_PER_TRANSACTION)
        groups = [str(event.payload["note"]).split(".")[0] for event in read]
        changes = sum(a != b for a, b in pairwise(groups))
        assert changes == WRITERS - 1


class TestDurabilityAndRetry(EventBackend):
    class _LoseAck:
        """Lets the insert land, then reports the connection gone, a limited number of times."""

        def __init__(self, real: Database, lose: int) -> None:
            self._real = real
            self.lose = lose

        @asynccontextmanager
        async def connection(self) -> AsyncIterator[Any]:
            async with self._real.connection() as conn:
                yield conn
            if self.lose > 0:
                self.lose -= 1
                raise DatabaseUnavailableError("dropped before the acknowledgement")

    def _log(self, database: Any) -> PostgresEventLog:
        return PostgresEventLog(database, retrier=make_retrier(), stream_batch=4)

    async def _assert_logged_once(
        self, events: PostgresEventLog, conn: asyncpg.Connection, run_id: RunId
    ) -> None:
        """Once through the reader, once in the table, which an open transaction cannot hide."""
        assert len(await _visible(events, run_id, 1)) == 1
        assert await conn.fetchval("SELECT count(*) FROM events WHERE run_id = $1", run_id) == 1

    async def test_a_keyed_append_retries_and_lands_once(
        self,
        events: PostgresEventLog,
        database: Database,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        faulty = self._LoseAck(database, lose=1)
        await self._log(faulty).append(make_event(run_id, dedupe_key="k"))
        assert faulty.lose == 0
        await self._assert_logged_once(events, conn, run_id)

    async def test_an_unkeyed_append_is_not_retried_since_that_could_log_it_twice(
        self,
        events: PostgresEventLog,
        database: Database,
        conn: asyncpg.Connection,
        run_id: RunId,
    ) -> None:
        faulty = self._LoseAck(database, lose=1)
        with pytest.raises(DatabaseUnavailableError):
            await self._log(faulty).append(make_event(run_id))
        await self._assert_logged_once(events, conn, run_id)


class TestInputs(EventBackend):
    async def test_tx_round_trips_as_the_real_transaction_id(
        self, events: PostgresEventLog, conn: asyncpg.Connection, run_id: RunId
    ) -> None:
        await events.append(make_event(run_id))
        stored = await conn.fetchval("SELECT tx::text FROM events")
        read = await _read_until(events, run_id, EventCursor(), 1)
        assert read[0].tx == int(stored)

    async def test_a_tx_beyond_32_bits_is_a_valid_cursor(
        self, events: PostgresEventLog, run_id: RunId
    ) -> None:
        """``xid8`` counts past the 32-bit wrap, and a cursor has to as well."""
        await events.append(make_event(run_id))
        read = await _read_until(events, run_id, EventCursor(), 1)
        assert read[0].tx < 2**40
        assert await events.read_after(run_id, EventCursor(tx=2**40), limit=READ_ALL) == ()

    async def test_a_cursor_too_large_for_the_database_is_refused_typed(
        self, events: PostgresEventLog, run_id: RunId
    ) -> None:
        with pytest.raises(PermanentError):
            await events.read_after(run_id, EventCursor(tx=2**64), limit=READ_ALL)
        with pytest.raises(PermanentError):
            await events.read_after(run_id, EventCursor(seq=2**63), limit=READ_ALL)

    async def test_a_nul_in_a_payload_is_refused_typed(
        self, events: PostgresEventLog, run_id: RunId
    ) -> None:
        bad = EventDraft(run_id=run_id, type=make_event(run_id).type, payload={"note": "a\x00b"})
        with pytest.raises(PermanentError):
            await events.append(bad)

    async def test_a_payload_that_is_not_json_is_refused_rather_than_altered(
        self, events: PostgresEventLog, run_id: RunId
    ) -> None:
        bad = EventDraft(run_id=run_id, type=make_event(run_id).type, payload={"x": float("nan")})
        with pytest.raises(PermanentError):
            await events.append(bad)

    @pytest.mark.parametrize("interval", [0.0, -1.0, float("nan"), float("inf")])
    async def test_a_stream_refuses_a_nonsense_interval(
        self, events: PostgresEventLog, run_id: RunId, interval: float
    ) -> None:
        with pytest.raises(PermanentError):
            await anext(events.stream(run_id, EventCursor(), poll_interval_s=interval))

    def test_stream_batch_must_be_positive(self, database: Database) -> None:
        with pytest.raises(ValueError, match="stream_batch"):
            PostgresEventLog(database, retrier=make_retrier(), stream_batch=0)

    async def test_stream_cancellation_while_polling_propagates(
        self, events: PostgresEventLog, run_id: RunId
    ) -> None:
        async def consume() -> None:
            async for _ in events.stream(run_id, EventCursor(), poll_interval_s=POLL_S):
                pass

        consumer = asyncio.create_task(consume())
        await asyncio.sleep(POLL_S * 5)
        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer

    async def test_the_read_walks_the_index_and_does_not_sort(
        self, conn: asyncpg.Connection, run_id: RunId, other_run_id: RunId
    ) -> None:
        """Following a long log stays cheap: the index's order is the query's order."""
        await conn.execute(
            """
            INSERT INTO events (run_id, type, payload)
            SELECT CASE WHEN n % 2 = 0 THEN $1 ELSE $2 END, 'agent_step', $3::jsonb
            FROM generate_series(1, $4::int) AS n
            """,
            run_id,
            other_run_id,
            json.dumps({"note": "bulk"}),
            BULK_EVENTS,
        )
        await conn.execute("ANALYZE events")
        rows = await conn.fetch(
            f"EXPLAIN {READ_AFTER_SQL}",
            run_id,
            "0",
            0,
            READER_PAGE,
        )
        plan = "\n".join(row[0] for row in rows)
        assert "events_run_position" in plan
        assert "Sort" not in plan
