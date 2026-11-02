"""Helpers for the API tests: a real server, in this process or as its own, on a real socket."""

from __future__ import annotations

import asyncio
import os
import random
import signal
import socket
import subprocess
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path

import httpx
import uvicorn
from fastapi import FastAPI

from phalanx.api.app import create_app
from phalanx.api.catalog import PostgresRunCatalog
from phalanx.api.config import ApiConfig, StreamConfig
from phalanx.api.routes import ApiDeps
from phalanx.api.stream import StreamMonitor
from phalanx.core.types import EventCursor, EventDraft, EventType, Run, RunId
from phalanx.db import Database, Retrier, open_database
from phalanx.events.postgres import PostgresEventLog
from phalanx.orchestrator.postgres import PostgresRunStore

REPO = Path(__file__).resolve().parents[2]
UI = REPO / "ui"
HOST = "127.0.0.1"
WAIT_S = 30.0
POLL_S = 0.05
FAST_STREAM = StreamConfig(
    poll_interval_s=0.02,
    buffer_events=16,
    buffer_stall_s=0.5,
    send_timeout_s=0.5,
    close_timeout_s=0.5,
    finish_check_s=0.05,
    finish_linger_s=0.2,
)


def retrier() -> Retrier:
    return Retrier(
        max_attempts=3,
        base_delay_s=0.01,
        max_delay_s=0.05,
        rng=random.Random(0),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )


@asynccontextmanager
async def database(dsn: str) -> AsyncIterator[Database]:
    db = await open_database(
        dsn,
        min_size=1,
        max_size=8,
        connect_timeout_s=5.0,
        command_timeout_s=10.0,
        acquire_timeout_s=10.0,
        close_timeout_s=5.0,
    )
    try:
        yield db
    finally:
        await db.close()


def event_log(db: Database, *, batch: int = 8) -> PostgresEventLog:
    return PostgresEventLog(db, retrier=retrier(), stream_batch=batch)


async def seed_run(db: Database, run_id: str) -> RunId:
    run = Run(id=RunId(run_id), scenario="minimal", seed=7, budget_usd=5.0)
    await PostgresRunStore(db, retrier=retrier()).create(run)
    return run.id


async def append_chaos(log: PostgresEventLog, run_id: RunId, count: int, *, start: int = 0) -> None:
    """Numbered events of a type with no side effects anywhere, in order, each committed."""
    for index in range(start, start + count):
        await log.append(
            EventDraft(
                run_id=run_id,
                type=EventType.CHAOS_INJECTED,
                payload={"kind": "test", "target": str(index)},
            )
        )


async def until(check: Callable[[], Awaitable[bool]], deadline_s: float = WAIT_S) -> None:
    """Polls something another process or task changes, with no event to wait on."""
    async with asyncio.timeout(deadline_s):
        while True:
            if await check():
                return
            await asyncio.sleep(POLL_S)


async def until_readable(log: PostgresEventLog, run_id: RunId, count: int) -> None:
    """Reads stop short of any transaction open anywhere on the server, and other tests hold those.
    That lag is by design, so a test about paging waits it out before asserting.
    """

    async def readable() -> bool:
        return len(await log.read_after(run_id, EventCursor(), limit=count)) >= count

    await until(readable)


def default_deps(db: Database, **overrides: object) -> ApiDeps:
    fields: dict[str, object] = {
        "events": event_log(db),
        "catalog": PostgresRunCatalog(db, retrier=retrier()),
        "config": ApiConfig(ui_dir=UI, stream=FAST_STREAM),
        **overrides,
    }
    return ApiDeps(**fields)  # type: ignore[arg-type]


@dataclass(frozen=True)
class LiveServer:
    server: uvicorn.Server
    task: asyncio.Task[None]
    port: int
    monitor: StreamMonitor

    @property
    def http(self) -> str:
        return f"http://{HOST}:{self.port}"

    @property
    def ws(self) -> str:
        return f"ws://{HOST}:{self.port}"


@asynccontextmanager
async def live_server(
    app_for: ApiDeps, *, monitor: StreamMonitor | None = None
) -> AsyncIterator[LiveServer]:
    """The real ASGI server on an ephemeral port. Leaving the block is a real shutdown."""
    watching = monitor or StreamMonitor()
    app: FastAPI = create_app(app_for, monitor=watching)
    config = uvicorn.Config(
        app,
        host=HOST,
        port=0,
        ws="websockets-sansio",
        log_level="warning",
        timeout_graceful_shutdown=5,
    )
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())

    async def started() -> bool:
        return server.started

    await until(started)
    port = server.servers[0].sockets[0].getsockname()[1]
    try:
        yield LiveServer(server=server, task=task, port=port, monitor=watching)
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, WAIT_S)


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind((HOST, 0))
        return probe.getsockname()[1]


def api_environment(dsn: str) -> dict[str, str]:
    kept = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith("PHALANX_") and not name.endswith("_API_KEY")
    }
    return {
        **kept,
        "PHALANX_DATABASE_URL": dsn,
        "PHALANX_DB_POOL_MIN_SIZE": "1",
        "PHALANX_DB_POOL_MAX_SIZE": "8",
    }


@dataclass(frozen=True)
class ApiProcess:
    process: subprocess.Popen[bytes]
    port: int

    @property
    def http(self) -> str:
        return f"http://{HOST}:{self.port}"

    @property
    def ws(self) -> str:
        return f"ws://{HOST}:{self.port}"


async def _until_answering(api: ApiProcess) -> None:
    async with httpx.AsyncClient(timeout=2.0) as client, asyncio.timeout(WAIT_S):
        while True:
            assert api.process.poll() is None, "the API exited during startup"
            try:
                await client.get(f"{api.http}/api/config")
            except httpx.TransportError:
                await asyncio.sleep(POLL_S)
            else:
                return


@asynccontextmanager
async def api_process(dsn: str, *flags: str, pace_s: float = 0.3) -> AsyncIterator[ApiProcess]:
    """``python -m phalanx.api`` as a process of its own, killed on the way out if still alive."""
    port = free_port()
    command = (
        *(sys.executable, "-m", "phalanx.api"),
        *("--port", str(port), "--pace-s", str(pace_s)),
        *flags,
    )
    process = subprocess.Popen(  # noqa: S603, ASYNC220 - fixed argv
        command, env=api_environment(dsn), cwd=REPO
    )
    api = ApiProcess(process=process, port=port)
    try:
        await _until_answering(api)
        yield api
    finally:
        if process.poll() is None:
            process.send_signal(signal.SIGTERM)
        await asyncio.wait_for(asyncio.to_thread(process.wait), WAIT_S)
