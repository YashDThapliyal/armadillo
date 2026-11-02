"""The event log contract: an append-only record, and the only thing the UI can see."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Protocol

from phalanx.core.types import Event, EventCursor, EventDraft, RunId


class EventLog(Protocol):
    """Events are never updated or deleted."""

    async def append(self, draft: EventDraft) -> None:
        """Append an event, durable on return.

        Idempotent when ``dedupe_key`` is set: a second append with the same key in the same run
        is a no-op. Events with no key are always appended.
        """
        ...

    async def read_after(
        self, run_id: RunId, cursor: EventCursor, *, limit: int
    ) -> tuple[Event, ...]:
        """Return up to ``limit`` events after ``cursor``, in order.

        A reader that follows the cursor sees every committed event exactly once, including events
        from a transaction that committed after one holding a higher sequence number. Sequence
        numbers alone cannot promise this, because they are assigned before commit. So the order is
        ``(tx, seq)`` and a read stops short of any transaction still in flight.
        """
        ...

    def stream(
        self, run_id: RunId, cursor: EventCursor, *, poll_interval_s: float
    ) -> AsyncIterator[Event]:
        """Yield events after ``cursor`` until cancelled, with the guarantee of ``read_after``."""
        ...
