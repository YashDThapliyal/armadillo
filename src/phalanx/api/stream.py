"""One viewer's stream: event log to bounded buffer to socket.

The log is read at the pace the viewer takes events, and never faster: a full buffer makes the pump
wait, so a slow viewer costs at most ``buffer_events`` events of memory. A viewer whose oldest event
has waited past a deadline is disconnected, and can come back with its cursor. That measures the
viewer and not the log: a healthy viewer catching up on a long backlog keeps the buffer full the
whole time, while each event in it waits only moments. Everything the viewer got is behind its
cursor, so a reconnect has no gaps and no duplicates.
"""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum

from phalanx.api.catalog import RunCatalog
from phalanx.api.config import StreamConfig
from phalanx.api.wire import wire_event
from phalanx.core.errors import PhalanxError
from phalanx.core.types import Event, EventCursor, RunId, RunStatus
from phalanx.events.interface import EventLog

logger = logging.getLogger("phalanx.api.stream")


class StreamEnd(StrEnum):
    RUN_FINISHED = "run_finished"
    SLOW_CLIENT = "slow_client"
    CLIENT_GONE = "client_gone"
    SERVER_CLOSING = "server_closing"
    FAILED = "failed"


class ClientGoneError(Exception):
    """The socket is closed from the other side."""


class StreamMonitor:
    """Counters over all streams, for tests and for anyone adding operational logging."""

    def __init__(self) -> None:
        self.active = 0
        self.slow_drops = 0
        self.events_pulled = 0
        self.peak_buffered = 0

    def try_reserve(self, limit: int) -> bool:
        """Take a place if one is free. No await, so nothing can come between check and count."""
        if self.active >= limit:
            return False
        self.active += 1
        return True

    def release(self) -> None:
        self.active -= 1

    def note_pulled(self, buffered: int) -> None:
        self.events_pulled += 1
        self.peak_buffered = max(self.peak_buffered, buffered)


@dataclass(frozen=True)
class StreamRequest:
    run_id: RunId
    cursor: EventCursor


@dataclass(frozen=True)
class StreamDeps:
    events: EventLog
    catalog: RunCatalog
    config: StreamConfig
    monitor: StreamMonitor
    closing: asyncio.Event


@dataclass(frozen=True)
class ViewerSocket:
    """All a stream needs from a connection, so its logic can be tested without one."""

    send: Callable[[str], Awaitable[None]]
    wait_gone: Callable[[], Awaitable[None]]


class _Session:
    def __init__(self, request: StreamRequest, deps: StreamDeps, socket: ViewerSocket) -> None:
        self._request = request
        self._deps = deps
        self._socket = socket
        self._buffer: asyncio.Queue[tuple[float, Event]] = asyncio.Queue(
            maxsize=deps.config.buffer_events
        )
        self._sent_to = request.cursor

    async def pump(self) -> StreamEnd:
        """``EventLog.stream`` only moves on when this takes the next event, so it waits too."""
        config = self._deps.config
        stream = self._deps.events.stream(
            self._request.run_id, self._request.cursor, poll_interval_s=config.poll_interval_s
        )
        loop = asyncio.get_running_loop()
        async for event in stream:
            await self._buffer.put((loop.time(), event))
            self._deps.monitor.note_pulled(self._buffer.qsize())
        return StreamEnd.FAILED

    async def send(self) -> StreamEnd:
        config = self._deps.config
        loop = asyncio.get_running_loop()
        while True:
            buffered_at, event = await self._buffer.get()
            if loop.time() - buffered_at > config.buffer_stall_s:
                return StreamEnd.SLOW_CLIENT
            try:
                async with asyncio.timeout(config.send_timeout_s):
                    await self._socket.send(json.dumps(wire_event(event)))
            except TimeoutError:
                return StreamEnd.SLOW_CLIENT
            except ClientGoneError:
                return StreamEnd.CLIENT_GONE
            self._sent_to = event.cursor

    async def gone(self) -> StreamEnd:
        await self._socket.wait_gone()
        return StreamEnd.CLIENT_GONE

    async def closing(self) -> StreamEnd:
        await self._deps.closing.wait()
        return StreamEnd.SERVER_CLOSING

    async def _caught_up_on_finished_run(self) -> bool:
        catalog = self._deps.catalog
        async with asyncio.timeout(self._deps.config.db_timeout_s):
            run = await catalog.get_run(self._request.run_id)
            tail = await catalog.tail(self._request.run_id)
        if run.status is RunStatus.RUNNING:
            return False
        sent = self._sent_to
        return tail is None or (tail.tx, tail.seq) <= (sent.tx, sent.seq)

    async def finished(self) -> StreamEnd:
        """Ends only when the run is over, its whole log is sent, and the log has gone quiet.

        Quiet saves a viewer a reconnect and proves nothing: a producer can still write after this.
        So a normal close does not mean "that was everything", and a viewer that needs everything
        keeps paging ``/events`` from its cursor afterwards, as ``ui/sources.js`` does.
        """
        config = self._deps.config
        loop = asyncio.get_running_loop()
        quiet_at: tuple[float, EventCursor] | None = None
        while True:
            await asyncio.sleep(config.finish_check_s)
            if not await self._caught_up_on_finished_run():
                quiet_at = None
            elif quiet_at is None or quiet_at[1] != self._sent_to:
                quiet_at = (loop.time(), self._sent_to)
            elif loop.time() - quiet_at[0] >= config.finish_linger_s:
                return StreamEnd.RUN_FINISHED


def _outcome(task: asyncio.Task[StreamEnd]) -> StreamEnd:
    """A log or catalog failure ends this stream as retryable: the viewer holds its cursor."""
    try:
        return task.result()
    except (PhalanxError, TimeoutError) as error:
        logger.warning("stream failed: %s", error)
        return StreamEnd.FAILED


async def run_stream(request: StreamRequest, deps: StreamDeps, socket: ViewerSocket) -> StreamEnd:
    """Stream until something ends it, leaving no task behind, and return what did."""
    session = _Session(request, deps, socket)
    tasks = tuple(
        asyncio.create_task(work)
        for work in (
            session.pump(),
            session.send(),
            session.gone(),
            session.closing(),
            session.finished(),
        )
    )
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        end = _outcome(next(task for task in tasks if task in done))
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    if end is StreamEnd.SLOW_CLIENT:
        deps.monitor.slow_drops += 1
    return end
