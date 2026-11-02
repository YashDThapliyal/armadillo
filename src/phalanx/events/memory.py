"""An in-memory ``EventLog``, ordered by ``(tx, seq)`` like the database's."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager
from itertools import islice

from phalanx.core.errors import PermanentError
from phalanx.core.types import Event, EventCursor, EventDraft, RunId
from phalanx.events.interface import EventLog
from phalanx.uow.memory import MemoryState, append_event, check_events, next_tx

STREAM_BATCH = 100


class MemoryEventLog(EventLog):
    """Events are appended once and returned as copies, so no reader can rewrite the log."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def append(self, draft: EventDraft) -> None:
        async with self._state.transaction():
            check_events(self._state, (draft,))
            append_event(self._state, draft, next_tx(self._state))

    @asynccontextmanager
    async def in_flight_append(self, draft: EventDraft) -> AsyncIterator[None]:
        """Append in a transaction that commits only on exit, as a slow writer's would.

        Exists for tests: it is the only way to reproduce a transaction that holds a lower position
        in the log while later ones commit ahead of it.
        """
        async with self._state.transaction():
            check_events(self._state, (draft,))
            tx = next_tx(self._state)
            append_event(self._state, draft, tx)
            self._state.open_transactions.add(tx)
        try:
            yield
        finally:
            async with self._state.transaction():
                self._state.open_transactions.discard(tx)

    async def read_after(
        self, run_id: RunId, cursor: EventCursor, *, limit: int
    ) -> tuple[Event, ...]:
        if limit < 0:
            raise PermanentError(f"limit must not be negative, got {limit}")
        async with self._state.transaction():
            return tuple(
                event.model_copy(deep=True)
                for event in islice(self._visible_after(run_id, cursor), limit)
            )

    def _visible_after(self, run_id: RunId, cursor: EventCursor) -> Iterator[Event]:
        horizon = min(self._state.open_transactions, default=None)
        after = (cursor.tx, cursor.seq)
        return (
            event
            for event in self._state.events
            if event.run_id == run_id
            and (event.tx, event.seq) > after
            and (horizon is None or event.tx < horizon)
        )

    async def stream(
        self, run_id: RunId, cursor: EventCursor, *, poll_interval_s: float
    ) -> AsyncIterator[Event]:
        position = cursor
        while True:
            batch = await self.read_after(run_id, position, limit=STREAM_BATCH)
            for event in batch:
                yield event
                position = event.cursor
            if not batch:
                await asyncio.sleep(poll_interval_s)
