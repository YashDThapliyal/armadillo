"""The routes. Each is a closure over its dependencies: nothing is looked up at module level."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import asdict, dataclass
from typing import Annotated, Any

from fastapi import APIRouter, Query, Request, WebSocket, WebSocketDisconnect, status
from pydantic import BaseModel, ConfigDict, Field

from phalanx.api.catalog import RunCatalog, RunSummary
from phalanx.api.config import ApiConfig
from phalanx.api.envelope import HTTP_FORBIDDEN, HTTP_UNPROCESSABLE, ApiError, ok
from phalanx.api.launcher import RunLauncher
from phalanx.api.stream import (
    ClientGoneError,
    StreamDeps,
    StreamEnd,
    StreamRequest,
    ViewerSocket,
    run_stream,
)
from phalanx.api.wire import (
    format_cursor,
    parse_cursor,
    parse_request_id,
    parse_run_id,
    wire_event,
)
from phalanx.core.errors import NotFoundError, PhalanxError
from phalanx.core.types import EventCursor, RunId
from phalanx.events.interface import EventLog
from phalanx.orchestrator.replay_capture import load_replay_script, reasoning_entries

logger = logging.getLogger("phalanx.api.routes")

# Codes the UI acts on: 1000 means the run is over, 44xx will never work, and the rest are retried.
CLOSE_RUN_FINISHED = 1000
CLOSE_SERVER_CLOSING = 1001
CLOSE_FAILED = 1011
CLOSE_BUSY = 1013
CLOSE_INVALID = 4400
CLOSE_NOT_FOUND = 4404
CLOSE_SLOW_CLIENT = 4408
REQUEST_ID_HEADER = "idempotency-key"
_CLOSE_FOR = {
    StreamEnd.RUN_FINISHED: (CLOSE_RUN_FINISHED, "run finished"),
    StreamEnd.SLOW_CLIENT: (CLOSE_SLOW_CLIENT, "too slow, reconnect with your cursor"),
    StreamEnd.SERVER_CLOSING: (CLOSE_SERVER_CLOSING, "server closing"),
    StreamEnd.FAILED: (CLOSE_FAILED, "stream failed, reconnect with your cursor"),
}


@dataclass(frozen=True)
class ApiDeps:
    events: EventLog
    catalog: RunCatalog
    config: ApiConfig
    # None unless the operator passed --enable-chaos: then no route can start or kill anything.
    launcher: RunLauncher | None = None


class StartRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workers: int | None = Field(default=None, ge=1)


def _run_view(run: RunSummary, launcher: RunLauncher | None) -> dict[str, Any]:
    live_workers = launcher.live_workers(run.id) if launcher else 0
    return {**run.model_dump(mode="json"), "live_workers": live_workers}


def _page_meta(cursor: EventCursor, tail: EventCursor | None) -> dict[str, Any]:
    """``at_tail`` false on a short page means held back by an open transaction, not finished."""
    at_tail = tail is None or (tail.tx, tail.seq) <= (cursor.tx, cursor.seq)
    return {"next_cursor": format_cursor(cursor), "at_tail": at_tail}


def read_routes(deps: ApiDeps) -> APIRouter:
    router = APIRouter(prefix="/api")
    config = deps.config

    @router.get("/config")
    async def get_config() -> dict[str, Any]:
        enabled = deps.launcher is not None
        limits = {"default_workers": config.default_workers, "max_workers": config.max_workers}
        return ok({"chaos_enabled": enabled, **limits})

    @router.get("/runs")
    async def list_runs() -> dict[str, Any]:
        async with asyncio.timeout(config.db_timeout_s):
            runs = await deps.catalog.list_runs(config.run_list_limit)
        return ok([_run_view(run, deps.launcher) for run in runs])

    @router.get("/runs/{run_id}")
    async def get_run(run_id: str) -> dict[str, Any]:
        checked = parse_run_id(run_id)
        async with asyncio.timeout(config.db_timeout_s):
            run = await deps.catalog.get_run(checked)
        return ok(_run_view(run, deps.launcher))

    @router.get("/runs/{run_id}/events")
    async def get_events(
        run_id: str,
        after: str | None = None,
        limit: Annotated[int | None, Query(ge=1)] = None,
    ) -> dict[str, Any]:
        checked, cursor = parse_run_id(run_id), parse_cursor(after)
        wanted = min(limit or config.page_limit_default, config.page_limit_max)
        async with asyncio.timeout(config.db_timeout_s):
            await deps.catalog.get_run(checked)
            page = await deps.events.read_after(checked, cursor, limit=wanted)
            tail = await deps.catalog.tail(checked)
        reached = page[-1].cursor if page else cursor
        return ok([wire_event(event) for event in page], meta=_page_meta(reached, tail))

    @router.get("/runs/{run_id}/transcript")
    async def get_transcript(run_id: str) -> dict[str, Any]:
        """Each agent's full verbatim reasoning for a replayed run, as plain-text entries.

        Sourced from the saved run's ``replay_script.json`` (``--transcript-dir``), never from the
        event stream, so this adds nothing to what sits in each event. Empty when no transcript is
        configured or present. The text is verbatim model output; the viewer renders it as text.
        """
        parse_run_id(run_id)
        if config.transcript_dir is None:
            return ok([])
        script = load_replay_script(config.transcript_dir)
        return ok([] if script is None else reasoning_entries(script))

    return router


def _require_launcher(deps: ApiDeps) -> RunLauncher:
    if deps.launcher is None:
        raise ApiError(HTTP_FORBIDDEN, "chaos_disabled", "Start the API with --enable-chaos.")
    return deps.launcher


def chaos_routes(deps: ApiDeps) -> APIRouter:
    router = APIRouter(prefix="/api")

    @router.post("/runs", status_code=status.HTTP_201_CREATED)
    async def start_run(request: StartRunRequest | None = None) -> dict[str, Any]:
        launcher = _require_launcher(deps)
        workers = (request.workers if request else None) or deps.config.default_workers
        if workers > deps.config.max_workers:
            message = f"At most {deps.config.max_workers} workers per run."
            raise ApiError(HTTP_UNPROCESSABLE, "too_many_workers", message)
        return ok({"run_id": await launcher.start_run(workers), "workers": workers})

    @router.post("/runs/{run_id}/chaos/kill-worker")
    async def kill_worker(run_id: str, request: Request) -> dict[str, Any]:
        """Takes no arguments on purpose. Which process dies is never the client's to say.

        An ``Idempotency-Key`` header says only that a retry is the same request as the first.
        """
        launcher = _require_launcher(deps)
        checked = parse_run_id(run_id)
        if request.query_params or await request.body():
            raise ApiError(HTTP_UNPROCESSABLE, "invalid_request", "This takes no arguments.")
        request_id = parse_request_id(request.headers.get(REQUEST_ID_HEADER))
        report = await launcher.kill_worker(checked, request_id)
        return ok(asdict(report))

    return router


def _viewer_socket(websocket: WebSocket) -> ViewerSocket:
    async def send(text: str) -> None:
        try:
            await websocket.send_text(text)
        except WebSocketDisconnect as error:
            raise ClientGoneError from error

    async def wait_gone() -> None:
        """Anything a viewer sends is ignored. It has nothing to say after connecting."""
        try:
            while True:
                await websocket.receive_text()
        except WebSocketDisconnect:
            return

    return ViewerSocket(send=send, wait_gone=wait_gone)


async def _close(websocket: WebSocket, code: int, reason: str, timeout_s: float) -> None:
    """A viewer that stopped reading may never finish a close handshake, so this has a deadline."""
    try:
        async with asyncio.timeout(timeout_s):
            await websocket.close(code, reason)
    except TimeoutError:
        logger.warning("closing a stream passed its deadline")


async def _opening_refusal(
    deps: ApiDeps, run_id: str, cursor: str | None
) -> tuple[int, str] | StreamRequest:
    """Why this stream cannot start, or what it should stream."""
    try:
        request = StreamRequest(run_id=parse_run_id(run_id), cursor=parse_cursor(cursor))
    except ApiError as error:
        return CLOSE_INVALID, error.code
    try:
        await _existing(deps, request.run_id)
    except NotFoundError:
        return CLOSE_NOT_FOUND, "no such run"
    except (PhalanxError, TimeoutError) as error:
        logger.warning("could not open a stream: %s", error)
        return CLOSE_FAILED, "database unavailable"
    return request


async def _existing(deps: ApiDeps, run_id: RunId) -> None:
    async with asyncio.timeout(deps.config.db_timeout_s):
        await deps.catalog.get_run(run_id)


def stream_routes(deps: ApiDeps, stream: StreamDeps) -> APIRouter:
    router = APIRouter(prefix="/api")
    config = deps.config.stream

    async def serve(websocket: WebSocket, request: StreamRequest) -> None:
        end = await run_stream(request, stream, _viewer_socket(websocket))
        if end is not StreamEnd.CLIENT_GONE:
            code, reason = _CLOSE_FOR[end]
            await _close(websocket, code, reason, config.close_timeout_s)

    async def admitted(websocket: WebSocket, run_id: str) -> None:
        opening = await _opening_refusal(deps, run_id, websocket.query_params.get("cursor"))
        if isinstance(opening, StreamRequest):
            await serve(websocket, opening)
        else:
            await _close(websocket, *opening, config.close_timeout_s)

    @router.websocket("/runs/{run_id}/stream")
    async def stream_events(websocket: WebSocket, run_id: str) -> None:
        """Accepted before refusing: a browser sees nothing of a refused handshake but a failure,
        and the close code is what tells it not to retry.

        The place is taken before the first await, so handshakes arriving together cannot all see
        room for one more. It covers the opening too, since that is what a slow database prolongs.
        """
        reserved = stream.monitor.try_reserve(config.max_streams)
        try:
            await websocket.accept()
            if reserved:
                await admitted(websocket, run_id)
            else:
                await _close(websocket, CLOSE_BUSY, "too many streams", config.close_timeout_s)
        finally:
            if reserved:
                stream.monitor.release()

    return router
