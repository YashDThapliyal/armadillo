"""The read API and the live stream, against real Postgres and a real server on a real socket."""

from __future__ import annotations

import asyncio
import json
import tempfile
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import httpx
import pytest
import websockets
from websockets.asyncio.client import ClientConnection

from integration.test_api_support import (
    FAST_STREAM,
    UI,
    WAIT_S,
    LiveServer,
    append_chaos,
    database,
    default_deps,
    event_log,
    live_server,
    seed_run,
    until,
    until_readable,
)
from phalanx.api.catalog import RunCatalog, RunSummary
from phalanx.api.config import ApiConfig
from phalanx.core.types import EventCursor, RunId, RunStatus, WorkerId
from phalanx.db import Database
from phalanx.events.postgres import PostgresEventLog

pytestmark = pytest.mark.integration

RECEIVE_S = 15.0


@dataclass(frozen=True)
class Rig:
    db: Database
    log: PostgresEventLog
    server: LiveServer
    client: httpx.AsyncClient


@pytest.fixture
async def rig(migrated_dsn: str) -> AsyncIterator[Rig]:
    async with (
        database(migrated_dsn) as db,
        live_server(default_deps(db)) as server,
        httpx.AsyncClient(base_url=server.http, timeout=WAIT_S) as client,
    ):
        yield Rig(db=db, log=event_log(db), server=server, client=client)


def _stream_url(rig: Rig, run_id: str, cursor: str | None = None) -> str:
    query = f"?cursor={cursor}" if cursor else ""
    return f"{rig.server.ws}/api/runs/{run_id}/stream{query}"


async def _take(socket: ClientConnection, count: int) -> list[dict[str, Any]]:
    async with asyncio.timeout(RECEIVE_S):
        return [json.loads(await socket.recv()) for _ in range(count)]


def _targets(events: list[dict[str, Any]]) -> list[str]:
    return [event["payload"]["target"] for event in events]


def _numbered(start: int, stop: int) -> list[str]:
    return [str(index) for index in range(start, stop)]


async def _close_code(socket: ClientConnection) -> int:
    async with asyncio.timeout(RECEIVE_S):
        await socket.wait_closed()
    assert socket.close_code is not None
    return socket.close_code


async def _until_streams(server: LiveServer, count: int) -> None:
    async def reached() -> bool:
        return server.monitor.active == count

    await until(reached, RECEIVE_S)


def _assert_failure(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status
    body = response.json()
    assert body["success"] is False
    assert body["data"] is None
    assert body["error"]["code"] == code
    assert body["error"]["message"]


class TestReadRoutes:
    async def test_lists_runs_in_the_envelope(self, rig: Rig) -> None:
        await seed_run(rig.db, "run-a")
        body = (await rig.client.get("/api/runs")).json()
        assert body["success"] is True
        assert body["error"] is None
        assert [run["id"] for run in body["data"]] == ["run-a"]
        assert body["data"][0]["status"] == "running"
        assert body["data"][0]["live_workers"] == 0

    async def test_reports_chaos_disabled_by_default(self, rig: Rig) -> None:
        body = (await rig.client.get("/api/config")).json()
        assert body["data"]["chaos_enabled"] is False

    async def test_pages_events_after_a_cursor_with_nothing_lost(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 5)
        await until_readable(rig.log, run, 5)
        first = (await rig.client.get("/api/runs/run-a/events", params={"limit": 2})).json()
        assert _targets(first["data"]) == _numbered(0, 2)
        assert first["meta"]["at_tail"] is False
        params = {"after": first["meta"]["next_cursor"], "limit": 10}
        second = (await rig.client.get("/api/runs/run-a/events", params=params)).json()
        assert _targets(second["data"]) == _numbered(2, 5)
        assert second["meta"]["at_tail"] is True

    async def test_a_page_past_the_end_is_empty_and_at_tail(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 1)
        await until_readable(rig.log, run, 1)
        first = (await rig.client.get("/api/runs/run-a/events")).json()
        params = {"after": first["meta"]["next_cursor"]}
        again = (await rig.client.get("/api/runs/run-a/events", params=params)).json()
        assert again["data"] == []
        assert again["meta"]["at_tail"] is True

    @pytest.mark.parametrize(
        "run_id", ["bad!id", "-leading-dash", "a" * 129, "a%20b", "a'%3B--", "..%2F..%2Fetc"]
    )
    async def test_refuses_a_malformed_run_id(self, rig: Rig, run_id: str) -> None:
        response = await rig.client.get(f"/api/runs/{run_id}/events")
        assert response.status_code in (400, 404)
        assert response.json()["success"] is False
        if response.status_code == 400:
            assert response.json()["error"]["code"] == "invalid_run_id"

    async def test_an_unknown_run_is_a_404_in_the_envelope(self, rig: Rig) -> None:
        for path in ("/api/runs/run-none", "/api/runs/run-none/events"):
            _assert_failure(await rig.client.get(path), 404, "not_found")

    @pytest.mark.parametrize("cursor", ["abc", "1", "1:2:3", "-1:0", "1:99999999999999999999"])
    async def test_refuses_a_bad_cursor(self, rig: Rig, cursor: str) -> None:
        await seed_run(rig.db, "run-a")
        response = await rig.client.get("/api/runs/run-a/events", params={"after": cursor})
        _assert_failure(response, 400, "invalid_cursor")

    async def test_refuses_a_cursor_beyond_the_columns_range(self, rig: Rig) -> None:
        await seed_run(rig.db, "run-a")
        response = await rig.client.get("/api/runs/run-a/events", params={"after": f"{2**64}:0"})
        _assert_failure(response, 400, "invalid_cursor")

    async def test_a_bad_limit_is_in_the_envelope(self, rig: Rig) -> None:
        await seed_run(rig.db, "run-a")
        response = await rig.client.get("/api/runs/run-a/events", params={"limit": 0})
        _assert_failure(response, 422, "invalid_request")

    async def test_an_unknown_api_path_is_in_the_envelope(self, rig: Rig) -> None:
        _assert_failure(await rig.client.get("/api/nothing"), 404, "http_404")

    async def test_serves_the_ui_with_a_policy_that_blocks_foreign_scripts(self, rig: Rig) -> None:
        response = await rig.client.get("/")
        assert response.status_code == 200
        assert "Armadillo" in response.text
        assert "script-src 'self'" in response.headers["content-security-policy"]
        assert (await rig.client.get("/sources.js")).status_code == 200


class _HangingCatalog:
    """A database that never answers."""

    async def list_runs(self, limit: int) -> tuple[RunSummary, ...]:
        await asyncio.Event().wait()
        return ()

    async def get_run(self, run_id: RunId) -> RunSummary:
        await asyncio.Event().wait()
        raise AssertionError

    async def tail(self, run_id: RunId) -> EventCursor | None:
        return None

    async def lease_holders(self, run_id: RunId) -> frozenset[int]:
        return frozenset()

    async def worker_ids(self, run_id: RunId) -> tuple[WorkerId, ...]:
        return ()


async def test_a_database_that_never_answers_times_out_in_the_envelope(migrated_dsn: str) -> None:
    from dataclasses import replace

    from phalanx.api.routes import ApiDeps

    async with database(migrated_dsn) as db:
        base = default_deps(db)
        config: ApiConfig = replace(base.config, db_timeout_s=0.05)
        deps = ApiDeps(events=base.events, catalog=_HangingCatalog(), config=config)
        async with live_server(deps) as server, httpx.AsyncClient(base_url=server.http) as client:
            _assert_failure(await client.get("/api/runs"), 504, "database_timeout")
            _assert_failure(await client.get("/api/runs/run-a"), 504, "database_timeout")


class TestGuard:
    async def test_a_rebound_host_header_is_refused(self, rig: Rig) -> None:
        response = await rig.client.get("/api/runs", headers={"host": "evil.example"})
        _assert_failure(response, 400, "bad_host")

    async def test_a_post_from_another_origin_is_refused(self, rig: Rig) -> None:
        headers = {"origin": "http://evil.example"}
        response = await rig.client.post("/api/runs", headers=headers)
        _assert_failure(response, 403, "cross_origin")

    async def test_a_stream_from_another_origin_is_refused(self, rig: Rig) -> None:
        await seed_run(rig.db, "run-a")
        refused = websockets.connect(_stream_url(rig, "run-a"), origin="http://evil.example")  # type: ignore[arg-type]
        with pytest.raises(websockets.InvalidStatus):
            await refused

    async def test_a_same_origin_stream_is_accepted(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 1)
        origin = rig.server.http
        async with websockets.connect(_stream_url(rig, "run-a"), origin=origin) as socket:  # type: ignore[arg-type]
            assert _targets(await _take(socket, 1)) == ["0"]


class TestStream:
    async def test_sends_stored_then_live_events_in_order(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 3)
        async with websockets.connect(_stream_url(rig, "run-a")) as socket:
            assert _targets(await _take(socket, 3)) == _numbered(0, 3)
            await append_chaos(rig.log, run, 2, start=3)
            assert _targets(await _take(socket, 2)) == _numbered(3, 5)

    async def test_resuming_from_a_cursor_has_no_gaps_or_duplicates(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 10)
        async with websockets.connect(_stream_url(rig, "run-a")) as socket:
            before = await _take(socket, 4)
        # Written while nobody is connected, and more while the second connection is open.
        await append_chaos(rig.log, run, 5, start=10)
        url = _stream_url(rig, "run-a", before[-1]["cursor"])
        async with websockets.connect(url) as socket:
            middle = await _take(socket, 11)
            await append_chaos(rig.log, run, 3, start=15)
            after = await _take(socket, 3)
        assert _targets(before + middle + after) == _numbered(0, 18)

    async def test_resuming_repeatedly_while_events_arrive_stays_exact(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        total = 60

        async def write() -> None:
            await append_chaos(rig.log, run, total)

        writer = asyncio.create_task(write())
        seen: list[dict[str, Any]] = []
        while len(seen) < total:
            cursor = seen[-1]["cursor"] if seen else None
            async with websockets.connect(_stream_url(rig, "run-a", cursor)) as socket:
                seen += await _take(socket, min(7, total - len(seen)))
        await writer
        assert _targets(seen) == _numbered(0, total)

    async def test_the_cursor_on_the_wire_is_a_string(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 1)
        async with websockets.connect(_stream_url(rig, "run-a")) as socket:
            [event] = await _take(socket, 1)
        assert event["cursor"] == f"{event['tx']}:{event['seq']}"

    @pytest.mark.parametrize(
        ("run_id", "cursor", "code"),
        [("bad!id", None, 4400), ("run-none", None, 4404), ("run-a", "nonsense", 4400)],
    )
    async def test_a_stream_that_cannot_work_says_so_and_closes(
        self, rig: Rig, run_id: str, cursor: str | None, code: int
    ) -> None:
        await seed_run(rig.db, "run-a")
        async with websockets.connect(_stream_url(rig, run_id, cursor)) as socket:
            assert await _close_code(socket) == code

    async def test_a_finished_run_ends_its_stream_normally_after_everything(self, rig: Rig) -> None:
        run = await seed_run(rig.db, "run-a")
        await append_chaos(rig.log, run, 3)
        async with rig.db.connection() as conn:
            await conn.execute(
                "UPDATE runs SET status = $2, finished_at = now() WHERE id = $1",
                run,
                RunStatus.COMPLETED.value,
            )
        async with websockets.connect(_stream_url(rig, "run-a")) as socket:
            assert _targets(await _take(socket, 3)) == _numbered(0, 3)
            assert await _close_code(socket) == 1000

    async def test_a_running_run_is_not_ended_by_going_quiet(self, rig: Rig) -> None:
        await seed_run(rig.db, "run-a")
        async with websockets.connect(_stream_url(rig, "run-a")) as socket:
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(1.0):
                    await socket.recv()

    async def test_client_disconnect_ends_the_stream_on_the_server(self, rig: Rig) -> None:
        await seed_run(rig.db, "run-a")
        async with websockets.connect(_stream_url(rig, "run-a")):
            await _until_streams(rig.server, 1)
        await _until_streams(rig.server, 0)


async def test_server_shutdown_closes_open_streams_promptly(migrated_dsn: str) -> None:
    async with database(migrated_dsn) as db:
        await seed_run(db, "run-a")
        async with live_server(default_deps(db)) as server:
            url = f"{server.ws}/api/runs/run-a/stream"
            socket = await websockets.connect(url)
            await _until_streams(server, 1)
            server.server.should_exit = True
            async with asyncio.timeout(RECEIVE_S):
                await server.task
        code = await _close_code(socket)
        assert code in (1001, 1012)
        assert server.monitor.active == 0


class _SlowToAnswer:
    """A real catalog behind a database slow enough for every handshake to overlap."""

    def __init__(self, inner: RunCatalog, delay_s: float) -> None:
        self._inner = inner
        self._delay_s = delay_s

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    async def get_run(self, run_id: RunId) -> RunSummary:
        await asyncio.sleep(self._delay_s)
        return await self._inner.get_run(run_id)


async def _admitted_or_close_code(url: str) -> tuple[ClientConnection | None, int | None]:
    """An open, streaming socket if this viewer got in, or the code it was turned away with."""
    socket = await websockets.connect(url)
    try:
        async with asyncio.timeout(RECEIVE_S):
            await socket.recv()
    except websockets.ConnectionClosed:
        return None, socket.close_code
    return socket, None


class TestStreamCapacity:
    LIMIT = 3
    HANDSHAKES = 24

    @pytest.fixture
    async def limited(self, migrated_dsn: str) -> AsyncIterator[Rig]:
        async with database(migrated_dsn) as db:
            deps = default_deps(
                db,
                catalog=_SlowToAnswer(default_deps(db).catalog, 0.3),
                config=ApiConfig(ui_dir=UI, stream=replace(FAST_STREAM, max_streams=self.LIMIT)),
            )
            async with (
                live_server(deps) as server,
                httpx.AsyncClient(base_url=server.http, timeout=WAIT_S) as client,
            ):
                yield Rig(db=db, log=event_log(db), server=server, client=client)

    async def test_concurrent_handshakes_cannot_pass_the_limit(self, limited: Rig) -> None:
        run_id = await seed_run(limited.db, "run-busy")
        await append_chaos(limited.log, run_id, 1)
        await until_readable(limited.log, run_id, 1)
        url = _stream_url(limited, run_id)
        outcomes = await asyncio.gather(
            *(_admitted_or_close_code(url) for _ in range(self.HANDSHAKES))
        )
        admitted = [socket for socket, _ in outcomes if socket is not None]
        refused = [code for socket, code in outcomes if socket is None]
        try:
            assert len(admitted) == self.LIMIT
            assert refused == [1013] * (self.HANDSHAKES - self.LIMIT)
            assert limited.server.monitor.active == self.LIMIT
        finally:
            await asyncio.gather(*(socket.close() for socket in admitted))
        await _until_streams(limited.server, 0)

    @pytest.mark.parametrize(
        ("path", "code"),
        [
            ("run-missing/stream", 4404),
            ("run-busy/stream?cursor=nonsense", 4400),
        ],
    )
    async def test_every_refusal_gives_its_reservation_back(
        self, limited: Rig, path: str, code: int
    ) -> None:
        await seed_run(limited.db, "run-busy")
        url = f"{limited.server.ws}/api/runs/{path}"
        for _ in range(self.LIMIT + 1):
            async with websockets.connect(url) as socket:
                assert await _close_code(socket) == code
        await _until_streams(limited.server, 0)

    async def test_a_viewer_who_leaves_during_the_opening_gives_its_reservation_back(
        self, limited: Rig
    ) -> None:
        run_id = await seed_run(limited.db, "run-busy")
        for _ in range(self.HANDSHAKES):
            socket = await websockets.connect(_stream_url(limited, run_id))
            await socket.close()
        await _until_streams(limited.server, 0)


class TestTranscript:
    async def test_it_is_empty_when_no_transcript_is_configured(self, rig: Rig) -> None:
        body = (await rig.client.get("/api/runs/run-a/transcript")).json()
        assert body["success"] is True
        assert body["data"] == []

    @pytest.mark.parametrize("run_id", ["", "../x", "run a"])
    async def test_it_refuses_a_malformed_run_id(self, rig: Rig, run_id: str) -> None:
        response = await rig.client.get(f"/api/runs/{run_id}/transcript")
        assert response.json()["success"] is False

    async def test_it_serves_plain_text_reasoning_from_the_saved_replay_script(
        self, migrated_dsn: str
    ) -> None:
        script = {
            "recon": {"k": [{"output": {"rationale": "I swept the DMZ and found a portal."}}]},
            "specialist": {"k2": [{"output": {"rationale": "The config leaks a token."}}]},
        }
        with tempfile.TemporaryDirectory() as directory:
            (Path(directory) / "replay_script.json").write_text(
                json.dumps(script), encoding="utf-8"
            )
            async with database(migrated_dsn) as db:
                deps = default_deps(
                    db,
                    config=ApiConfig(ui_dir=UI, transcript_dir=Path(directory), stream=FAST_STREAM),
                )
                async with (
                    live_server(deps) as server,
                    httpx.AsyncClient(base_url=server.http, timeout=WAIT_S) as client,
                ):
                    body = (await client.get("/api/runs/run-demo/transcript")).json()
        assert body["success"] is True
        texts = [entry["text"] for entry in body["data"]]
        assert "I swept the DMZ and found a portal." in texts
        assert "The config leaks a token." in texts
        assert all("<" not in entry["text"] for entry in body["data"])  # plain text
