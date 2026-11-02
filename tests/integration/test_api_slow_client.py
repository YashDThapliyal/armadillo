"""A viewer that stops reading is disconnected, and costs a bounded amount of memory until then."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import socket
import subprocess
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest

from integration.test_api_support import HOST, api_process, database, event_log, seed_run
from phalanx.api.catalog import RunSummary
from phalanx.api.config import StreamConfig
from phalanx.api.stream import (
    ClientGoneError,
    StreamDeps,
    StreamEnd,
    StreamMonitor,
    StreamRequest,
    ViewerSocket,
    run_stream,
)
from phalanx.core.types import (
    Event,
    EventCursor,
    EventDraft,
    EventType,
    RunId,
    RunStatus,
    WorkerId,
)
from phalanx.db import Database

RUN = RunId("run-a")
BUFFER = 8
STALL_S = 0.1


class _EndlessLog:
    """As fast a log as can exist, counting what is asked of it."""

    def __init__(self) -> None:
        self.yielded = 0

    async def append(self, draft: EventDraft) -> None:
        raise AssertionError("a stream never writes")

    async def read_after(
        self, run_id: RunId, cursor: EventCursor, *, limit: int
    ) -> tuple[Event, ...]:
        raise AssertionError("a stream goes through stream()")

    async def stream(
        self, run_id: RunId, cursor: EventCursor, *, poll_interval_s: float
    ) -> AsyncIterator[Event]:
        while True:
            self.yielded += 1
            yield Event(
                run_id=run_id,
                type=EventType.CHAOS_INJECTED,
                payload={"kind": "test", "target": str(self.yielded)},
                tx=1,
                seq=self.yielded,
                occurred_at=datetime.now(UTC),
            )
            await asyncio.sleep(0)


class _RunningCatalog:
    async def list_runs(self, limit: int) -> tuple[RunSummary, ...]:
        return ()

    async def get_run(self, run_id: RunId) -> RunSummary:
        return RunSummary(
            id=run_id,
            scenario="minimal",
            seed=7,
            status=RunStatus.RUNNING,
            budget_usd=5.0,
            spent_usd=0.0,
            created_at=datetime.now(UTC),
        )

    async def tail(self, run_id: RunId) -> EventCursor | None:
        return None

    async def lease_holders(self, run_id: RunId) -> frozenset[int]:
        return frozenset()

    async def worker_ids(self, run_id: RunId) -> tuple[WorkerId, ...]:
        return ()


def _deps(log: _EndlessLog, monitor: StreamMonitor, closing: asyncio.Event) -> StreamDeps:
    return StreamDeps(
        events=log,
        catalog=_RunningCatalog(),
        config=StreamConfig(
            poll_interval_s=0.01,
            buffer_events=BUFFER,
            buffer_stall_s=STALL_S,
            send_timeout_s=STALL_S,
            finish_check_s=60.0,
        ),
        monitor=monitor,
        closing=closing,
    )


async def _forever() -> None:
    await asyncio.Event().wait()


async def _run(send: ViewerSocket) -> tuple[StreamEnd, _EndlessLog, StreamMonitor]:
    log, monitor = _EndlessLog(), StreamMonitor()
    deps = _deps(log, monitor, asyncio.Event())
    request = StreamRequest(run_id=RUN, cursor=EventCursor())
    async with asyncio.timeout(10.0):
        end = await run_stream(request, deps, send)
    return end, log, monitor


class TestBoundedBuffer:
    async def test_a_send_that_never_returns_gets_the_viewer_dropped(self) -> None:
        async def stuck(_: str) -> None:
            await asyncio.Event().wait()

        tasks_before = asyncio.all_tasks()
        end, log, monitor = await _run(ViewerSocket(send=stuck, wait_gone=_forever))
        assert end is StreamEnd.SLOW_CLIENT
        assert monitor.slow_drops == 1
        assert asyncio.all_tasks() <= tasks_before, "a stream left a task behind"
        # The one event in the stuck send, a full buffer, and the one the pump is holding.
        assert log.yielded <= BUFFER + 2
        assert monitor.peak_buffered <= BUFFER

    async def test_a_viewer_that_trickles_is_dropped_once_events_wait_too_long(self) -> None:
        async def trickle(_: str) -> None:
            await asyncio.sleep(STALL_S * 0.9)  # each send beats its own deadline

        end, log, monitor = await _run(ViewerSocket(send=trickle, wait_gone=_forever))
        assert end is StreamEnd.SLOW_CLIENT
        assert monitor.peak_buffered <= BUFFER
        assert log.yielded <= BUFFER + 16

    async def test_a_viewer_catching_up_on_a_backlog_is_not_dropped(self) -> None:
        """The buffer is full for the whole catch-up, far longer than the deadline, and each event
        in it still waits only moments. Holding that as slowness would drop every long replay.
        """
        taken = 0
        enough = asyncio.Event()

        async def steady(_: str) -> None:
            nonlocal taken
            await asyncio.sleep(STALL_S / (4 * BUFFER))
            taken += 1
            if taken == 40 * BUFFER:
                enough.set()

        async def gone_when_enough() -> None:
            await enough.wait()

        end, _, monitor = await _run(ViewerSocket(send=steady, wait_gone=gone_when_enough))
        assert end is StreamEnd.CLIENT_GONE
        assert monitor.slow_drops == 0

    async def test_a_fast_viewer_is_never_dropped_however_fast_the_log(self) -> None:
        taken = 0
        enough = asyncio.Event()

        async def fast(_: str) -> None:
            nonlocal taken
            taken += 1
            if taken == 5 * BUFFER:
                enough.set()

        async def gone_when_enough() -> None:
            await enough.wait()

        end, _, monitor = await _run(ViewerSocket(send=fast, wait_gone=gone_when_enough))
        assert end is StreamEnd.CLIENT_GONE
        assert monitor.slow_drops == 0

    async def test_a_viewer_that_vanishes_mid_send_is_not_called_slow(self) -> None:
        async def gone(_: str) -> None:
            raise ClientGoneError

        end, _, monitor = await _run(ViewerSocket(send=gone, wait_gone=_forever))
        assert end is StreamEnd.CLIENT_GONE
        assert monitor.slow_drops == 0

    async def test_server_closing_ends_a_stream_stuck_in_a_send(self) -> None:
        async def stuck(_: str) -> None:
            await asyncio.Event().wait()

        closing = asyncio.Event()
        closing.set()
        deps = _deps(_EndlessLog(), StreamMonitor(), closing)
        request = StreamRequest(run_id=RUN, cursor=EventCursor())
        viewer = ViewerSocket(send=stuck, wait_gone=_forever)
        async with asyncio.timeout(10.0):
            assert await run_stream(request, deps, viewer) is StreamEnd.SERVER_CLOSING


# The real thing: a server process, real Postgres, and a socket that never reads.
EVENT_COUNT = 1500
EVENT_BYTES = 64 * 1024
# Per-viewer memory is a read batch plus the buffer, 306 events, so about 20 MB of events (twice
# that once decoded and encoded). The log is about 96 MB, and unbounded buffering would hold it all.
MAX_RSS_GROWTH_BYTES = 70 * 1024 * 1024
DROP_DEADLINE_S = 60.0
RECEIVE_BUFFER_BYTES = 4096
READ_CHUNK = 65536
HANDSHAKE_KEY = base64.b64encode(b"0123456789abcdef").decode()


def _rss_bytes(pid: int) -> int:
    output = subprocess.check_output(  # noqa: S603 - fixed argv
        ["ps", "-o", "rss=", "-p", str(pid)],  # noqa: S607 - a standard tool
        timeout=5,
    )
    return int(output.strip()) * 1024


async def _fill_log(db: Database, run_id: RunId) -> None:
    """Incompressible enough to be real bytes, and written in one go to keep the test quick."""
    filler = base64.b64encode(os.urandom(EVENT_BYTES * 3 // 4)).decode()
    rows = [
        (run_id, EventType.CHAOS_INJECTED.value, json.dumps({"kind": "t", "target": filler}))
        for _ in range(EVENT_COUNT)
    ]
    async with db.connection() as conn:
        await conn.executemany(
            "INSERT INTO events (run_id, type, payload) VALUES ($1, $2, $3::jsonb)", rows
        )


def _non_reading_socket(port: int, run_id: str) -> socket.socket:
    """Does the WebSocket handshake by hand, then never reads a byte, with a tiny receive window."""
    raw = socket.socket()
    raw.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, RECEIVE_BUFFER_BYTES)
    raw.settimeout(10.0)
    raw.connect((HOST, port))
    raw.sendall(
        (
            f"GET /api/runs/{run_id}/stream HTTP/1.1\r\n"
            f"Host: {HOST}:{port}\r\n"
            "Upgrade: websocket\r\nConnection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {HANDSHAKE_KEY}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        ).encode()
    )
    assert b"101" in raw.recv(16), "the handshake failed"
    return raw


def _read_until_closed(raw: socket.socket, deadline_s: float) -> int:
    """Everything in flight, then the end: proof the server really dropped the connection."""
    raw.settimeout(deadline_s)
    total = 0
    while chunk := raw.recv(READ_CHUNK):
        total += len(chunk)
    return total


@pytest.mark.integration
async def test_a_socket_that_never_reads_is_dropped_with_no_memory_growth(
    migrated_dsn: str,
) -> None:
    async with database(migrated_dsn) as db, api_process(migrated_dsn) as api:
        run = await seed_run(db, "run-a")
        await _fill_log(db, run)
        baseline = _rss_bytes(api.process.pid)
        raw = _non_reading_socket(api.port, "run-a")
        try:
            # Past both deadlines. A healthy server has given up on this viewer by now.
            await asyncio.sleep(StreamConfig().buffer_stall_s + StreamConfig().send_timeout_s + 3)
            growth = _rss_bytes(api.process.pid) - baseline
            received = await asyncio.to_thread(_read_until_closed, raw, DROP_DEADLINE_S)
        finally:
            raw.close()
        assert growth < MAX_RSS_GROWTH_BYTES, f"grew by {growth} bytes"
        # Far from the whole log: what the kernel held, not what the server pushed through.
        assert received < EVENT_COUNT * EVENT_BYTES // 2, f"received {received} bytes"
        # Still serving others, the dropped viewer having cost it nothing lasting.
        assert api.process.poll() is None
        log = event_log(db)
        assert await log.read_after(run, EventCursor(), limit=1)
