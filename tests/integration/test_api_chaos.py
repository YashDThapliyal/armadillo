"""The endpoints that start and kill processes: refused by default, and limited to their own."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import subprocess
import sys
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Any

import asyncpg
import httpx
import pytest

from integration.conftest import connect
from integration.test_api_support import (
    REPO,
    WAIT_S,
    ApiProcess,
    api_environment,
    api_process,
    database,
    default_deps,
    free_port,
    live_server,
    retrier,
    seed_run,
    until,
)
from phalanx.api.processes import ChildRegistry, ChildRole, read_start_time
from phalanx.core.invariants import check_invariants
from phalanx.core.types import EventType, RunId
from phalanx.orchestrator.invariants_postgres import PostgresSnapshotLoader
from phalanx.sim.loader import load_scenario

pytestmark = pytest.mark.integration

ENABLE = "--enable-chaos"
RUN_S = 90.0
SCENARIO = REPO / "tests" / "fixtures" / "scenario_minimal.yaml"
SNAPSHOT_TIMEOUT_MS = 5_000
STRANGER_COMMAND = (sys.executable, "-c", "import time; time.sleep(120)")


def _assert_refused(response: httpx.Response, status: int, code: str) -> None:
    assert response.status_code == status, response.text
    assert response.json()["error"]["code"] == code


def _alive(pid: int) -> bool:
    """Alive and not merely an unreaped zombie."""
    output = subprocess.run(  # noqa: S603 - fixed argv
        ["ps", "-o", "stat=", "-p", str(pid)],  # noqa: S607 - a standard tool
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    ).stdout.strip()
    return bool(output) and not output.startswith("Z")


def _children_of(pid: int) -> tuple[int, ...]:
    output = subprocess.run(  # noqa: S603 - fixed argv
        ["pgrep", "-P", str(pid)],  # noqa: S607 - a standard tool
        capture_output=True,
        text=True,
        check=False,
        timeout=5,
    ).stdout
    return tuple(int(line) for line in output.split())


async def _until(check: Callable[[], bool]) -> None:
    async def checked() -> bool:
        return check()

    await until(checked)


@dataclass(frozen=True)
class Stranger:
    """A real process the API did not start."""

    process: subprocess.Popen[bytes]

    @property
    def pid(self) -> int:
        return self.process.pid


@pytest.fixture
def stranger() -> Any:
    process = subprocess.Popen(STRANGER_COMMAND)  # noqa: S603 - fixed argv
    try:
        yield Stranger(process)
    finally:
        process.kill()
        process.wait(timeout=5)


class TestWithoutTheFlag:
    async def test_both_endpoints_are_refused_and_nothing_is_started(
        self, migrated_dsn: str
    ) -> None:
        async with database(migrated_dsn) as db, api_process(migrated_dsn) as api:
            await seed_run(db, "run-a")
            async with httpx.AsyncClient(base_url=api.http, timeout=WAIT_S) as client:
                config = (await client.get("/api/config")).json()["data"]
                assert config["chaos_enabled"] is False
                _assert_refused(await client.post("/api/runs"), 403, "chaos_disabled")
                kill = await client.post("/api/runs/run-a/chaos/kill-worker")
                _assert_refused(kill, 403, "chaos_disabled")
                assert (await client.get("/api/runs")).json()["data"][0]["live_workers"] == 0
            assert _children_of(api.process.pid) == ()


async def test_chaos_refuses_to_bind_beyond_loopback(migrated_dsn: str) -> None:
    # The interface comes from a variable: the point of the test is that it is refused.
    every_interface = ".".join(["0"] * 4)
    command = (
        *(sys.executable, "-m", "phalanx.api", ENABLE),
        *("--host", every_interface, "--port", str(free_port())),
    )
    result = await asyncio.to_thread(
        subprocess.run,
        command,
        env=api_environment(migrated_dsn),
        cwd=REPO,
        capture_output=True,
        text=True,
        check=False,
        timeout=WAIT_S,
    )
    assert result.returncode == 1
    assert "loopback" in result.stderr


@dataclass(frozen=True)
class Chaos:
    api: ApiProcess
    client: httpx.AsyncClient
    conn: asyncpg.Connection
    dsn: str


@pytest.fixture
async def chaos(migrated_dsn: str) -> AsyncIterator[Chaos]:
    async with api_process(migrated_dsn, ENABLE) as api:
        conn = await connect(migrated_dsn)
        try:
            async with httpx.AsyncClient(base_url=api.http, timeout=WAIT_S) as client:
                yield Chaos(api=api, client=client, conn=conn, dsn=migrated_dsn)
        finally:
            await conn.close(timeout=5.0)


async def _start(chaos: Chaos, workers: int = 3) -> RunId:
    response = await chaos.client.post("/api/runs", json={"workers": workers})
    assert response.status_code == 201, response.text
    return RunId(response.json()["data"]["run_id"])


async def _events(conn: asyncpg.Connection, run_id: RunId, kind: EventType) -> list[dict[str, Any]]:
    rows = await conn.fetch(
        "SELECT payload FROM events WHERE run_id = $1 AND type = $2 ORDER BY seq",
        run_id,
        kind.value,
    )
    return [json.loads(row["payload"]) for row in rows]


async def _status(conn: asyncpg.Connection, run_id: RunId) -> str:
    return await conn.fetchval("SELECT status FROM runs WHERE id = $1", run_id)


async def _until_finished(conn: asyncpg.Connection, run_id: RunId) -> str:
    async def finished() -> bool:
        return await _status(conn, run_id) != "running"

    await until(finished, RUN_S)
    return await _status(conn, run_id)


async def _until_a_lease_is_held(conn: asyncpg.Connection, run_id: RunId) -> None:
    async def held() -> bool:
        sql = "SELECT count(*) FROM tasks WHERE run_id = $1 AND status = 'leased'"
        return bool(await conn.fetchval(sql, run_id))

    await until(held)


async def _findings(conn: asyncpg.Connection, run_id: RunId) -> set[tuple[str, str, str]]:
    """What was found, without the IDs and reporting tasks that differ between any two runs."""
    rows = await conn.fetch("SELECT kind, subject, key FROM findings WHERE run_id = $1", run_id)
    return {(row["kind"], row["subject"], row["key"]) for row in rows}


async def _assert_invariants_hold(dsn: str, run_id: RunId) -> None:
    entry = {capability.root for capability in load_scenario(SCENARIO).entry_capabilities}
    async with database(dsn) as db:
        loader = PostgresSnapshotLoader(db, retrier=retrier(), timeout_ms=SNAPSHOT_TIMEOUT_MS)
        assert check_invariants(await loader.load(run_id), entry) == ()


class TestChaos:
    async def test_a_kill_is_real_logged_and_recovered_from(self, chaos: Chaos) -> None:
        run_id = await _start(chaos)
        clean_id = await _start(chaos)
        await _until_a_lease_is_held(chaos.conn, run_id)
        before = set(_children_of(chaos.api.process.pid))
        response = await chaos.client.post(f"/api/runs/{run_id}/chaos/kill-worker")
        assert response.status_code == 200, response.text
        report = response.json()["data"]
        assert report["held_a_task"] is True
        assert report["workers_left"] == 2
        assert report["pid"] in before
        assert not _alive(report["pid"])
        injected = await _events(chaos.conn, run_id, EventType.CHAOS_INJECTED)
        assert injected == [{"kind": "kill_worker", "target": f"worker pid={report['pid']}"}]
        stopped = await _events(chaos.conn, run_id, EventType.WORKER_STOPPED)
        assert [s["reason"] for s in stopped] == ["killed"]
        assert f"-{report['pid']}-" in stopped[0]["worker_id"]
        assert await _until_finished(chaos.conn, run_id) == "completed"
        claims = await _events(chaos.conn, run_id, EventType.TASK_CLAIMED)
        assert any(claim["attempt"] > 1 for claim in claims), "nothing was claimed again"
        assert await _events(chaos.conn, run_id, EventType.CHAIN_VALIDATED), "no chain validated"
        await _assert_invariants_hold(chaos.dsn, run_id)
        assert await _until_finished(chaos.conn, clean_id) == "completed"
        await _assert_invariants_hold(chaos.dsn, clean_id)
        found = await _findings(chaos.conn, run_id)
        assert found, "the killed run found nothing"
        assert found == await _findings(chaos.conn, clean_id)
        await _until(lambda: _children_of(chaos.api.process.pid) == ())

    async def test_a_retried_kill_kills_and_logs_once(self, chaos: Chaos) -> None:
        run_id = await _start(chaos)
        await _until_a_lease_is_held(chaos.conn, run_id)
        path = f"/api/runs/{run_id}/chaos/kill-worker"
        headers = {"idempotency-key": "same-request-0001"}
        first = (await chaos.client.post(path, headers=headers)).json()["data"]
        second = (await chaos.client.post(path, headers=headers)).json()["data"]
        assert second["pid"] == first["pid"]
        assert first["request_id"] == second["request_id"] == "same-request-0001"
        assert (first["replayed"], second["replayed"]) == (False, True)
        assert second["workers_left"] == 2
        assert len(await _events(chaos.conn, run_id, EventType.CHAOS_INJECTED)) == 1
        assert len(await _events(chaos.conn, run_id, EventType.WORKER_STOPPED)) == 1

    async def test_with_no_request_id_the_server_issues_one(self, chaos: Chaos) -> None:
        run_id = await _start(chaos)
        response = await chaos.client.post(f"/api/runs/{run_id}/chaos/kill-worker")
        assert response.status_code == 200, response.text
        assert response.json()["data"]["request_id"]

    @pytest.mark.parametrize("bad", ["short", "has spaces in it", "x" * 65, "semi;colon-long"])
    async def test_a_malformed_request_id_kills_nothing(self, chaos: Chaos, bad: str) -> None:
        run_id = await _start(chaos)
        response = await chaos.client.post(
            f"/api/runs/{run_id}/chaos/kill-worker", headers={"idempotency-key": bad}
        )
        _assert_refused(response, 422, "invalid_request")
        assert await _events(chaos.conn, run_id, EventType.CHAOS_INJECTED) == []

    async def test_the_last_worker_is_refused(self, chaos: Chaos) -> None:
        run_id = await _start(chaos, workers=1)
        response = await chaos.client.post(f"/api/runs/{run_id}/chaos/kill-worker")
        _assert_refused(response, 409, "last_worker")
        assert await _until_finished(chaos.conn, run_id) == "completed"

    async def test_a_client_cannot_name_a_process_to_kill(
        self, chaos: Chaos, stranger: Stranger
    ) -> None:
        run_id = await _start(chaos)
        path = f"/api/runs/{run_id}/chaos/kill-worker"
        by_body = await chaos.client.post(path, json={"pid": stranger.pid})
        by_query = await chaos.client.post(path, params={"pid": stranger.pid})
        _assert_refused(by_body, 422, "invalid_request")
        _assert_refused(by_query, 422, "invalid_request")
        assert _alive(stranger.pid)
        assert len(_children_of(chaos.api.process.pid)) == 4, "a refusal still killed a worker"
        assert await _events(chaos.conn, run_id, EventType.CHAOS_INJECTED) == []

    async def test_a_run_this_api_did_not_start_has_nothing_to_kill(
        self, chaos: Chaos, stranger: Stranger
    ) -> None:
        """The run's row names a worker whose PID is a real process, and it is not ours to kill."""
        await chaos.conn.execute(
            "INSERT INTO runs (id, scenario, seed, budget_usd) "
            "VALUES ('run-other', 'minimal', 7, 5)"
        )
        payload = json.dumps({"worker_id": f"somehost-{stranger.pid}-abc"})
        await chaos.conn.execute(
            "INSERT INTO events (run_id, type, payload) VALUES ('run-other', $1, $2::jsonb)",
            EventType.WORKER_STARTED.value,
            payload,
        )
        response = await chaos.client.post("/api/runs/run-other/chaos/kill-worker")
        _assert_refused(response, 404, "no_worker")
        assert _alive(stranger.pid)
        assert await _events(chaos.conn, RunId("run-other"), EventType.CHAOS_INJECTED) == []

    @pytest.mark.parametrize("workers", [0, -1, 9])
    async def test_a_worker_count_out_of_range_starts_nothing(
        self, chaos: Chaos, workers: int
    ) -> None:
        response = await chaos.client.post("/api/runs", json={"workers": workers})
        assert response.status_code == 422
        assert response.json()["success"] is False
        assert _children_of(chaos.api.process.pid) == ()

    async def test_a_cross_site_kill_is_refused_before_any_route(self, chaos: Chaos) -> None:
        run_id = await _start(chaos)
        response = await chaos.client.post(
            f"/api/runs/{run_id}/chaos/kill-worker", headers={"origin": "http://evil.example"}
        )
        _assert_refused(response, 403, "cross_origin")
        assert len(_children_of(chaos.api.process.pid)) == 4


class TestReaping:
    async def test_sigterm_leaves_no_child_alive(self, migrated_dsn: str) -> None:
        async with api_process(migrated_dsn, ENABLE) as api:
            async with httpx.AsyncClient(base_url=api.http, timeout=WAIT_S) as client:
                assert (await client.post("/api/runs")).status_code == 201
            children = _children_of(api.process.pid)
            assert len(children) == 4
            api.process.send_signal(signal.SIGTERM)
            code = await asyncio.wait_for(asyncio.to_thread(api.process.wait), WAIT_S)
            assert code == 0
            assert [pid for pid in children if _alive(pid)] == []

    async def test_even_a_sigkilled_api_leaves_no_child_alive(self, migrated_dsn: str) -> None:
        async with api_process(migrated_dsn, ENABLE) as api:
            async with httpx.AsyncClient(base_url=api.http, timeout=WAIT_S) as client:
                assert (await client.post("/api/runs")).status_code == 201
            children = _children_of(api.process.pid)
            assert len(children) == 4
            api.process.kill()
            await asyncio.wait_for(asyncio.to_thread(api.process.wait), WAIT_S)
            await _until(lambda: not any(_alive(pid) for pid in children))


class _FakeProcess:
    """Records signals, standing in for a child whose PID has moved on."""

    returncode: int | None = None

    def __init__(self) -> None:
        self.signals: list[int] = []

    def send_signal(self, signal: int) -> None:
        self.signals.append(signal)

    async def wait(self) -> int:
        return 0


class TestRegistry:
    async def test_a_reused_pid_is_never_signaled(self) -> None:
        readings = iter(["started-at-noon", "started-at-one"])

        async def read(_: int) -> str | None:
            return next(readings)

        registry = ChildRegistry(read)
        process = _FakeProcess()
        child = await registry.record(RunId("r"), ChildRole.WORKER, process, 4242)
        assert await registry.send(child, signal.SIGKILL) is False
        assert process.signals == []

    async def test_a_process_with_an_unknown_start_time_is_never_signaled(self) -> None:
        async def read(_: int) -> str | None:
            return None

        registry = ChildRegistry(read)
        process = _FakeProcess()
        child = await registry.record(RunId("r"), ChildRole.WORKER, process, 4242)
        assert await registry.send(child, signal.SIGKILL) is False
        assert process.signals == []

    async def test_a_record_from_another_registry_is_not_accepted(self) -> None:
        async def read(_: int) -> str | None:
            return "same"

        process = _FakeProcess()
        child = await ChildRegistry(read).record(RunId("r"), ChildRole.WORKER, process, 4242)
        assert await ChildRegistry(read).send(child, signal.SIGKILL) is False
        assert process.signals == []

    async def test_the_real_reader_tells_two_processes_apart_and_sees_one_gone(self) -> None:
        process = await asyncio.create_subprocess_exec(*STRANGER_COMMAND)
        try:
            started = await read_start_time(process.pid)
            assert started
            assert await read_start_time(process.pid) == started
            assert await read_start_time(os.getpid()) != started
        finally:
            process.kill()
            await process.wait()
        assert await read_start_time(process.pid) is None

    async def test_a_matching_child_is_signaled(self) -> None:
        process = await asyncio.create_subprocess_exec(*STRANGER_COMMAND)
        registry = ChildRegistry()
        child = await registry.record(RunId("r"), ChildRole.WORKER, process, process.pid)
        assert await registry.send(child, signal.SIGKILL) is True
        assert await process.wait() == -signal.SIGKILL
        assert await registry.send(child, signal.SIGKILL) is False


async def test_the_in_process_app_has_no_launcher_unless_given_one(migrated_dsn: str) -> None:
    async with (
        database(migrated_dsn) as db,
        live_server(default_deps(db)) as server,
        httpx.AsyncClient(base_url=server.http) as client,
    ):
        _assert_refused(await client.post("/api/runs"), 403, "chaos_disabled")
