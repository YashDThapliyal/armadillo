"""Real worker processes, real signals, real Postgres.

This file is also the entrypoint those processes run, because the real CLI takes a model wrapper as
an argument to ``main``. Run as a script, it adds a model that blocks at a file barrier, and
everything else, the roles included, is the production path. Tests synchronize on those files, on
the worker's log, and on database rows, never on elapsed time.
"""

from __future__ import annotations

import asyncio
import json
import os
import random
import signal
import sys
import threading
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import BaseModel

from phalanx.core.ids import task_id
from phalanx.core.types import (
    EventType,
    ReconPayload,
    Run,
    RunId,
    Task,
    TaskDraft,
    TaskStatus,
    TaskType,
)
from phalanx.db import Database, Retrier, open_database
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.llm.interface import ModelClient, ModelRequest, ModelResponse
from phalanx.orchestrator.postgres import PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.worker.__main__ import EXIT_OK, EXIT_REFUSED, main, supervise_children

pytestmark = pytest.mark.integration

REPO = Path(__file__).resolve().parents[2]
SCENARIO = REPO / "tests" / "fixtures" / "scenario_minimal.yaml"
HARNESS = Path(__file__).resolve()
RUN = RunId("run-process")
BARRIER_ENV = "WORKER_TEST_BARRIER_DIR"
OPEN_FILE = "open"
HARNESS_POLL_S = 0.01
HARNESS_HARD_DEADLINE_S = 120.0
EXIT_HARD_DEADLINE = 3
DEADLINE_S = 60.0
POLL_S = 0.02
SHUTDOWN_MARKER = "shutdown requested"
MAX_ATTEMPTS = 3
LEAK_CALL = {"tool": "http_get", "target": "web-01", "port": 80, "path": "/debug"}
NOTHING = {"output": {"rationale": "done", "action": None, "findings": []}}
ACT = {"output": {"rationale": "look", "action": LEAK_CALL, "findings": None}}
CHAIN_KEY = "chain-search"
OPENED_ZONE = "internal"  # the leak grants this network, and a real role recons what opens


# The harness side: what runs inside the worker process.
class BarrierModel:
    """Announces each task's first model call with a file, then waits for the open file."""

    def __init__(self, inner: ModelClient, directory: Path) -> None:
        self._inner = inner
        self._directory = directory

    async def complete[T: BaseModel](
        self, request: ModelRequest, schema: type[T]
    ) -> ModelResponse[T]:
        if not any(message.role == "assistant" for message in request.messages):
            (self._directory / f"entered-{request.script_key}").touch()
            while not (self._directory / OPEN_FILE).exists():  # noqa: ASYNC110 - another process
                await asyncio.sleep(HARNESS_POLL_S)
        return await self._inner.complete(request, schema)


def _harness_main() -> int:
    """A worker whose agents block at the barrier. It cannot outlive a crashed test run."""
    timer = threading.Timer(HARNESS_HARD_DEADLINE_S, os._exit, args=(EXIT_HARD_DEADLINE,))
    timer.daemon = True
    timer.start()
    directory = Path(os.environ[BARRIER_ENV])
    return main(
        sys.argv[1:],
        wrap_model=lambda inner: BarrierModel(inner, directory),
        child_prefix=(sys.executable, str(HARNESS)),
    )


# The test side
@dataclass
class Spawned:
    process: asyncio.subprocess.Process
    stderr: Path
    stdout: Path

    def send(self, signum: int) -> None:
        self.process.send_signal(signum)

    def log(self) -> str:
        return self.stderr.read_text(encoding="utf-8")

    async def exit_code(self) -> int:
        try:
            async with asyncio.timeout(DEADLINE_S):
                return await self.process.wait()
        except TimeoutError:
            pytest.fail(f"worker did not exit. Its log:\n{self.log()}")

    async def logged(self, text: str) -> None:
        await until(lambda: text in self.log(), f"{text!r} in the log")


async def until(condition: Callable[[], bool], what: str) -> None:
    try:
        async with asyncio.timeout(DEADLINE_S):
            while not condition():  # noqa: ASYNC110 - polling state a test does not own
                await asyncio.sleep(POLL_S)
    except TimeoutError:
        pytest.fail(f"never saw {what}")


def _no_inherited_settings(environ: Mapping[str, str]) -> dict[str, str]:
    """A test's process reads only what the test sets, and never a developer's API keys."""
    kept = {
        name: value
        for name, value in environ.items()
        if not name.startswith("PHALANX_") and not name.endswith("_API_KEY")
    }
    return kept | {"PHALANX_DB_POOL_MIN_SIZE": "1", "PHALANX_DB_POOL_MAX_SIZE": "5"}


def _retrier() -> Retrier:
    return Retrier(
        max_attempts=4,
        base_delay_s=0.01,
        max_delay_s=0.1,
        rng=random.Random(0),  # noqa: S311 - jitter, not security
        sleep=asyncio.sleep,
    )


@dataclass(frozen=True)
class Logged:
    payload: dict[str, Any]
    dedupe_key: str | None


@dataclass
class Rig:
    dsn: str
    directory: Path
    database: Database
    queue: PostgresTaskQueue
    spawned: list[Spawned] = field(default_factory=list)

    def _barrier(self, name: str) -> Path:
        return self.directory / name

    def write_script(self, *zones: str) -> Path:
        script = {
            "recon": {zone: [ACT, NOTHING] for zone in zones} | {OPENED_ZONE: [NOTHING]},
            "chainer": {CHAIN_KEY: [NOTHING]},
        }
        path = self.directory / "script.yaml"
        path.write_text(yaml.safe_dump(script), encoding="utf-8")
        return path

    async def seed(self, *zones: str) -> None:
        self.write_script(*zones)
        scenario = load_scenario(SCENARIO)
        runs = PostgresRunStore(self.database, retrier=_retrier())
        await runs.create(Run(id=RUN, scenario=scenario.name, seed=7, budget_usd=1.0))
        graph = PostgresGraphStore(self.database, retrier=_retrier())
        await graph.grant(RUN, scenario.entry_capabilities)  # as the orchestrator will
        for zone in zones:
            await self.queue.enqueue(_recon(zone), max_attempts=MAX_ATTEMPTS)

    async def spawn(self, *extra: str, env: Mapping[str, str] | None = None) -> Spawned:
        index = len(self.spawned)
        stderr, stdout = self.directory / f"{index}.err", self.directory / f"{index}.out"
        arguments = (
            *("--run-id", RUN, "--scenario", str(SCENARIO), "--mode", "scripted"),
            *("--script", str(self.directory / "script.yaml")),
            *extra,
        )
        with stderr.open("w") as err, stdout.open("w") as out:
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                str(HARNESS),
                *arguments,
                env=_no_inherited_settings(os.environ)
                | {
                    "PHALANX_DATABASE_URL": self.dsn,
                    BARRIER_ENV: str(self.directory),
                    "PHALANX_WORKER_POLL_INTERVAL_S": "0.02",
                    "PHALANX_WORKER_POLL_JITTER_S": "0.01",
                    "PHALANX_WORKER_STOP_WHEN_DRAINED": "true",  # no orchestrator in these tests
                }
                | dict(env or {}),
                stdout=out,
                stderr=err,
                start_new_session=True,
                cwd=REPO,
            )
        worker = Spawned(process, stderr, stdout)
        self.spawned.append(worker)
        return worker

    async def entered(self, zone: str) -> None:
        marker = self._barrier(f"entered-{zone}")
        await until(marker.exists, f"an agent at the barrier for {zone}")

    def open_barrier(self) -> None:
        self._barrier(OPEN_FILE).touch()

    async def task(self, zone: str) -> Task:
        return await self.queue.get(_recon(zone).id)

    async def events(self, kind: EventType) -> list[Logged]:
        """Straight from the table. ``read_after`` holds back while any transaction in the whole
        cluster is open, which is right for a follower, and here means a stranger's test.
        """
        async with self.database.connection() as conn:
            rows = await conn.fetch(
                "SELECT payload, dedupe_key FROM events "
                "WHERE run_id = $1 AND type = $2 ORDER BY seq",
                RUN,
                kind.value,
            )
        return [Logged(json.loads(row["payload"]), row["dedupe_key"]) for row in rows]

    async def completed_by(self, zone: str) -> list[str]:
        """Who logged completing this task. Exactly once means exactly one name here."""
        done = await self.events(EventType.TASK_COMPLETED)
        wanted = _recon(zone).id
        return [str(e.payload["worker_id"]) for e in done if e.payload["task_id"] == wanted]


def _recon(zone: str) -> TaskDraft:
    return TaskDraft(
        id=task_id(RUN, TaskType.RECON, zone),
        run_id=RUN,
        type=TaskType.RECON,
        payload=ReconPayload(zone=zone),
    )


@pytest.fixture
async def rig(migrated_dsn: str, tmp_path: Path) -> AsyncIterator[Rig]:
    database = await open_database(
        migrated_dsn,
        min_size=1,
        max_size=3,
        connect_timeout_s=5.0,
        command_timeout_s=30.0,
        acquire_timeout_s=30.0,
        close_timeout_s=5.0,
    )
    retrier = _retrier()
    built = Rig(
        dsn=migrated_dsn,
        directory=tmp_path,
        database=database,
        queue=PostgresTaskQueue(database, retrier=retrier, max_burials_per_claim=10),
    )
    try:
        yield built
    finally:
        await _kill_all(built.spawned)
        await database.close()


async def _kill_all(spawned: list[Spawned]) -> None:
    """Whatever happened above, no worker or worker's child outlives its test."""
    for worker in spawned:
        try:
            os.killpg(worker.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            continue
        await worker.process.wait()


class TestSigterm:
    async def test_leases_are_released_and_a_second_worker_finishes_the_task(
        self, rig: Rig
    ) -> None:
        await rig.seed("a")
        first = await rig.spawn(env={"PHALANX_WORKER_GRACE_S": "0"})
        await rig.entered("a")
        assert (await rig.task("a")).status is TaskStatus.LEASED

        first.send(signal.SIGTERM)
        assert await first.exit_code() == EXIT_OK, first.log()

        released = await rig.task("a")
        assert released.status is TaskStatus.PENDING
        assert released.lease_owner is None
        assert released.attempts == 0  # release refunds the attempt
        assert released.lease_version == 1
        (returned,) = await rig.events(EventType.TASK_RETURNED)
        assert returned.dedupe_key == f"task_returned:{_recon('a').id}:1"
        (stopped,) = await rig.events(EventType.WORKER_STOPPED)
        assert stopped.payload["reason"] == "shutdown"

        rig.open_barrier()
        second = await rig.spawn()
        assert await second.exit_code() == EXIT_OK, second.log()
        finished = await rig.task("a")
        assert finished.status is TaskStatus.COMPLETED
        assert finished.lease_version == 2
        assert len(await rig.completed_by("a")) == 1
        assert await rig.queue.dead_letters(RUN) == ()
        assert (await rig.queue.stats(RUN)).drained

    async def test_a_worker_finishes_within_grace_and_claims_nothing_more(self, rig: Rig) -> None:
        await rig.seed("a", "b")
        worker = await rig.spawn("--concurrency", "1", env={"PHALANX_WORKER_GRACE_S": "300"})
        await rig.entered("a")

        worker.send(signal.SIGTERM)
        await worker.logged(SHUTDOWN_MARKER)
        assert worker.process.returncode is None  # waiting on its agent, as grace allows
        rig.open_barrier()

        assert await worker.exit_code() == EXIT_OK, worker.log()
        finished = await rig.task("a")
        assert finished.status is TaskStatus.COMPLETED
        assert finished.lease_version == 1
        assert await rig.events(EventType.TASK_RETURNED) == []
        untouched = await rig.task("b")
        assert untouched.status is TaskStatus.PENDING
        assert untouched.lease_version == 0

    async def test_a_second_sigterm_cuts_a_long_grace_period_short(self, rig: Rig) -> None:
        """The grace period is far beyond any deadline here, so only the signal can end it."""
        await rig.seed("a")
        worker = await rig.spawn(env={"PHALANX_WORKER_GRACE_S": "86400"})
        await rig.entered("a")

        worker.send(signal.SIGTERM)
        await worker.logged(SHUTDOWN_MARKER)
        assert (await rig.task("a")).status is TaskStatus.LEASED
        worker.send(signal.SIGTERM)

        assert await worker.exit_code() == EXIT_OK, worker.log()
        released = await rig.task("a")
        assert released.status is TaskStatus.PENDING
        assert released.attempts == 0


class TestSigkill:
    async def test_a_killed_workers_task_is_reclaimed_and_completes_exactly_once(
        self, rig: Rig
    ) -> None:
        lease = {"PHALANX_LEASE_DURATION_S": "2", "PHALANX_HEARTBEAT_INTERVAL_S": "0.5"}
        await rig.seed("a")
        doomed = await rig.spawn(env=lease)
        await rig.entered("a")

        doomed.send(signal.SIGKILL)
        assert await doomed.exit_code() == -signal.SIGKILL

        orphaned = await rig.task("a")  # no handler ran, so only the lease can free it
        assert orphaned.status is TaskStatus.LEASED
        assert orphaned.lease_version == 1
        assert await rig.events(EventType.WORKER_STOPPED) == []

        rig.open_barrier()
        rescuer = await rig.spawn(env=lease)
        assert await rescuer.exit_code() == EXIT_OK, rescuer.log()

        finished = await rig.task("a")
        assert finished.status is TaskStatus.COMPLETED
        assert finished.lease_version == 2
        assert finished.attempts == 2
        assert len(await rig.completed_by("a")) == 1
        claims = await rig.events(EventType.TASK_CLAIMED)
        wanted = _recon("a").id
        assert [e.payload["lease_version"] for e in claims if e.payload["task_id"] == wanted] == [
            1,
            2,
        ]
        assert await rig.queue.dead_letters(RUN) == ()


class TestManyProcesses:
    async def test_a_parent_forwards_sigterm_and_reports_every_exit(self, rig: Rig) -> None:
        await rig.seed("a", "b")
        parent = await rig.spawn(
            "--processes", "2", "--concurrency", "1", env={"PHALANX_WORKER_GRACE_S": "0"}
        )
        await rig.entered("a")
        await rig.entered("b")

        parent.send(signal.SIGTERM)

        assert await parent.exit_code() == EXIT_OK, parent.log()
        reported = parent.stdout.read_text(encoding="utf-8").splitlines()
        assert len(reported) == 2
        assert all(line.endswith("exit=0") for line in reported)
        for zone in ("a", "b"):
            assert (await rig.task(zone)).status is TaskStatus.PENDING
        started = await rig.events(EventType.WORKER_STARTED)
        assert len({event.payload["worker_id"] for event in started}) == 2

    async def test_exit_codes_come_back_in_order(self, capsys: pytest.CaptureFixture[str]) -> None:
        commands = [
            (sys.executable, "-c", f"import sys; sys.exit({code})") for code in (3, EXIT_OK)
        ]
        async with asyncio.timeout(DEADLINE_S):
            assert await supervise_children(commands) == (3, EXIT_OK)
        report = capsys.readouterr().out
        assert "worker 0" in report
        assert "exit=3" in report


async def _refusal(env: Mapping[str, str], tmp_path: Path) -> tuple[int, str]:
    """The real ``python -m phalanx.worker``. The DSN points nowhere: refusing must come first."""
    log = tmp_path / "refusal.err"
    with log.open("w") as err:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "phalanx.worker",
            *("--run-id", "r", "--scenario", str(SCENARIO), "--mode", "real"),
            env=_no_inherited_settings(os.environ)
            | {"PHALANX_DATABASE_URL": "postgresql://nobody:nothing@localhost:1/none"}
            | dict(env),
            stderr=err,
            cwd=REPO,
        )
        async with asyncio.timeout(DEADLINE_S):
            code = await process.wait()
    return code, log.read_text(encoding="utf-8")


class TestRefusals:
    async def test_real_mode_refuses_without_a_budget(self, tmp_path: Path) -> None:
        env = {"PHALANX_RUN_BUDGET_USD": "0", "ANTHROPIC_API_KEY": "x", "OPENAI_API_KEY": "x"}
        code, log = await _refusal(env, tmp_path)
        assert code == EXIT_REFUSED
        assert "PHALANX_RUN_BUDGET_USD" in log

    async def test_real_mode_refuses_without_keys(self, tmp_path: Path) -> None:
        code, log = await _refusal({"ANTHROPIC_API_KEY": "secret-value"}, tmp_path)
        assert code == EXIT_REFUSED
        assert "OPENAI_API_KEY" in log
        assert "secret-value" not in log


if __name__ == "__main__":
    sys.exit(_harness_main())
