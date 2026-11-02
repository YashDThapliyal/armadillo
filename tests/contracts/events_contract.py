"""What every ``EventLog`` must do: readers following the cursor see each event exactly once."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from contextlib import AbstractAsyncContextManager

import pytest
from pydantic import JsonValue

from contracts.helpers import READ_ALL, RunFixtures, make_event
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import Event, EventCursor, EventDraft, RunId
from phalanx.events.interface import EventLog

POLL_S = 0.001
WAIT_S = 5.0
PAGE = 2
EVENTS = 7

InFlightAppend = Callable[[EventDraft], AbstractAsyncContextManager[None]]


async def _visible(
    events: EventLog, run: RunId, count: int, after: EventCursor | None = None
) -> list[Event]:
    """Everything after the cursor, once at least ``count`` events are visible or WAIT_S is up.

    A reader sees only what is below the horizon, which is cluster-wide: a transaction open anywhere
    on the server, even in an unrelated test, delays delivery without losing anything. So wait for
    the expected events on the log's own stream, which polls, then read them back. The caller still
    asserts the exact list, so events that never arrive, arrive twice, or arrive out of order fail.
    """
    after = after or EventCursor()
    streamed: list[Event] = []

    async def collect() -> None:
        async for event in events.stream(run, after, poll_interval_s=POLL_S):
            streamed.append(event)
            if len(streamed) >= count:
                return

    if count > 0:
        try:
            async with asyncio.timeout(WAIT_S):
                await collect()
        except TimeoutError:
            pass  # the read below reports what did arrive, and the caller's assertion fails
    read = await events.read_after(run, after, limit=READ_ALL)
    if len(streamed) >= count:
        assert streamed == list(read[:count]), "the stream and read_after disagree"
    return list(read)


async def _notes(events: EventLog, run: RunId, count: int = 0) -> list[object]:
    return [event.payload["note"] for event in await _visible(events, run, count)]


class EventLogContract(RunFixtures):
    """Subclass and supply ``events``, ``run_store``, and ``in_flight_append``."""

    @pytest.fixture
    def events(self) -> EventLog:
        raise NotImplementedError

    @pytest.fixture
    def in_flight_append(self) -> InFlightAppend:
        """A context manager that appends a draft in a transaction committed only on exit.

        The transaction must have its position in the log before the body runs, so anything
        committed in the body is a later transaction that overtakes it.
        """
        raise NotImplementedError

    async def test_read_returns_events_in_order(self, events: EventLog, run_id: RunId) -> None:
        for note in ("a", "b", "c"):
            await events.append(make_event(run_id, note=note))
        read = await _visible(events, run_id, 3)
        assert [e.payload["note"] for e in read] == ["a", "b", "c"]
        cursors = [(e.tx, e.seq) for e in read]
        assert cursors == sorted(cursors)
        assert len(set(cursors)) == len(cursors)
        assert all(e.run_id == run_id and e.occurred_at is not None for e in read)

    async def test_read_preserves_type_and_payload(self, events: EventLog, run_id: RunId) -> None:
        draft = make_event(run_id, dedupe_key="key", note="kept")
        await events.append(draft)
        read = (await _visible(events, run_id, 1))[0]
        assert (read.type, read.payload, read.dedupe_key) == (draft.type, draft.payload, "key")

    async def test_events_are_scoped_to_the_run(
        self, events: EventLog, run_id: RunId, other_run_id: RunId
    ) -> None:
        await events.append(make_event(other_run_id, note="other"))
        assert await _notes(events, run_id) == []
        assert await _notes(events, other_run_id, 1) == ["other"]

    async def test_same_dedupe_key_appends_once(self, events: EventLog, run_id: RunId) -> None:
        await events.append(make_event(run_id, dedupe_key="k", note="first"))
        await events.append(make_event(run_id, dedupe_key="k", note="second"))
        assert await _notes(events, run_id, 1) == ["first"]

    async def test_concurrent_dedupe_appends_once(self, events: EventLog, run_id: RunId) -> None:
        await asyncio.gather(
            *(events.append(make_event(run_id, dedupe_key="k")) for _ in range(EVENTS))
        )
        assert len(await _notes(events, run_id, 1)) == 1

    async def test_dedupe_key_is_per_run(
        self, events: EventLog, run_id: RunId, other_run_id: RunId
    ) -> None:
        await events.append(make_event(run_id, dedupe_key="k"))
        await events.append(make_event(other_run_id, dedupe_key="k"))
        assert len(await _notes(events, run_id, 1)) == 1
        assert len(await _notes(events, other_run_id, 1)) == 1

    async def test_no_key_always_appends(self, events: EventLog, run_id: RunId) -> None:
        await events.append(make_event(run_id))
        await events.append(make_event(run_id))
        assert len(await _notes(events, run_id, 2)) == 2

    async def test_append_for_an_unknown_run_is_refused(self, events: EventLog) -> None:
        with pytest.raises(NotFoundError):
            await events.append(make_event(RunId("no-such-run")))

    async def test_a_draft_changed_after_append_cannot_rewrite_the_log(
        self, events: EventLog, run_id: RunId
    ) -> None:
        nested: dict[str, JsonValue] = {"note": "original"}
        draft = make_event(run_id).model_copy(update={"payload": {"note": "kept", "inner": nested}})
        await events.append(draft)
        nested["note"] = "tampered"
        read = await _visible(events, run_id, 1)
        assert read[0].payload["inner"] == {"note": "original"}

    async def test_a_returned_event_cannot_rewrite_the_log(
        self, events: EventLog, run_id: RunId
    ) -> None:
        await events.append(make_event(run_id, note="original"))
        read = await _visible(events, run_id, 1)
        read[0].payload["note"] = "tampered"
        assert await _notes(events, run_id, 1) == ["original"]

    async def test_read_after_paginates_with_no_skips_or_repeats(
        self, events: EventLog, run_id: RunId, other_run_id: RunId
    ) -> None:
        for n in range(EVENTS):
            await events.append(make_event(run_id, note=str(n)))
            await events.append(make_event(other_run_id, note="noise"))
        await _visible(events, run_id, EVENTS)  # visibility only grows, so paging is then exact
        cursor, seen = EventCursor(), list[str]()
        while page := await events.read_after(run_id, cursor, limit=PAGE):
            assert len(page) <= PAGE
            seen += [str(e.payload["note"]) for e in page]
            cursor = page[-1].cursor
        assert seen == [str(n) for n in range(EVENTS)]

    async def test_limit_bounds_the_page(self, events: EventLog, run_id: RunId) -> None:
        await events.append(make_event(run_id))
        await _visible(events, run_id, 1)
        assert await events.read_after(run_id, EventCursor(), limit=0) == ()
        with pytest.raises(PermanentError):
            await events.read_after(run_id, EventCursor(), limit=-1)

    async def test_read_after_the_last_cursor_is_empty_until_more_arrive(
        self, events: EventLog, run_id: RunId
    ) -> None:
        await events.append(make_event(run_id, note="a"))
        last = (await _visible(events, run_id, 1))[-1]
        assert await events.read_after(run_id, last.cursor, limit=READ_ALL) == ()
        await events.append(make_event(run_id, note="b"))
        later = await _visible(events, run_id, 1, last.cursor)
        assert [e.payload["note"] for e in later] == ["b"]

    async def test_a_read_stops_short_of_a_transaction_in_flight(
        self, events: EventLog, run_id: RunId, in_flight_append: InFlightAppend
    ) -> None:
        await events.append(make_event(run_id, note="settled"))
        async with in_flight_append(make_event(run_id, note="slow")):
            await events.append(make_event(run_id, note="overtaker"))
            assert await _notes(events, run_id, 1) == ["settled"]
        assert await _notes(events, run_id, 3) == ["settled", "slow", "overtaker"]

    async def test_a_cursor_never_skips_a_late_commit(
        self, events: EventLog, run_id: RunId, in_flight_append: InFlightAppend
    ) -> None:
        await events.append(make_event(run_id, note="settled"))
        cursor = (await _visible(events, run_id, 1))[-1].cursor
        async with in_flight_append(make_event(run_id, note="slow")):
            await events.append(make_event(run_id, note="overtaker"))
            for event in await events.read_after(run_id, cursor, limit=READ_ALL):
                cursor = event.cursor
        rest = await _visible(events, run_id, 2, cursor)
        assert [e.payload["note"] for e in rest] == ["slow", "overtaker"]

    async def test_stream_yields_old_then_new_events_then_stops_on_cancel(
        self, events: EventLog, run_id: RunId
    ) -> None:
        await events.append(make_event(run_id, note="old"))
        received: list[Event] = []
        arrived = asyncio.Event()

        async def consume() -> None:
            async for event in events.stream(run_id, EventCursor(), poll_interval_s=POLL_S):
                received.append(event)
                arrived.set()

        consumer = asyncio.create_task(consume())
        await asyncio.wait_for(arrived.wait(), WAIT_S)
        arrived.clear()
        await events.append(make_event(run_id, note="new"))
        await asyncio.wait_for(arrived.wait(), WAIT_S)
        consumer.cancel()
        with pytest.raises(asyncio.CancelledError):
            await consumer
        assert consumer.cancelled()
        assert [e.payload["note"] for e in received] == ["old", "new"]

    async def test_stream_starts_after_its_cursor(self, events: EventLog, run_id: RunId) -> None:
        await events.append(make_event(run_id, note="old"))
        cursor = (await _visible(events, run_id, 1))[-1].cursor
        await events.append(make_event(run_id, note="new"))
        stream = events.stream(run_id, cursor, poll_interval_s=POLL_S)
        first = await asyncio.wait_for(anext(stream), WAIT_S)
        assert first.payload["note"] == "new"
