"""The launcher's promises: nothing outlives a failed start, and a kill is logged before landing."""

from __future__ import annotations

import asyncio
import signal
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import asyncpg
import pytest

from integration.conftest import connect
from integration.test_api_support import REPO, WAIT_S, database, event_log, retrier, seed_run, until
from phalanx.api.catalog import PostgresRunCatalog
from phalanx.api.envelope import ApiError
from phalanx.api.launcher import LaunchSpec, RunLauncher
from phalanx.api.processes import ChildRegistry, ChildRole, read_start_time
from phalanx.core.errors import DatabaseUnavailableError, PermanentError
from phalanx.core.types import EventDraft, EventType, RunId
from phalanx.events.interface import EventLog

pytestmark = pytest.mark.integration

RUN = RunId("run-kill")
REQUEST = "request-0001"
WORKER_ID = "somehost-{pid}-0123456789abcdef0123456789abcdef"
FIRST_PID, SECOND_PID, THIRD_PID = 4242, 4343, 4444
UNKNOWN_PID = 999999
EVENT_S = 5.0


def _spec(dsn: str, log_dir: Path, *, max_active_runs: int = 3) -> LaunchSpec:
    return LaunchSpec(
        dsn=dsn,
        scenario=REPO / "tests/fixtures/scenario_minimal.yaml",
        script=REPO / "tests/fixtures/scripts/swarm_minimal.yaml",
        working_dir=REPO,
        log_dir=log_dir,
        max_active_runs=max_active_runs,
        seed_timeout_s=WAIT_S,
        stop_grace_s=2.0,
        event_timeout_s=EVENT_S,
    )


class _SeedingFails:
    """A catalog whose seeding check fails the way a sick database does, or hangs if given None."""

    def __init__(self, failure: Exception | None) -> None:
        self._failure = failure

    async def get_run(self, _: RunId) -> Any:
        if self._failure is not None:
            raise self._failure
        await asyncio.Event().wait()


def _launcher(
    dsn: str, log_dir: Path, catalog: object, registry: ChildRegistry, **limits: int
) -> RunLauncher:
    """Starting a run writes nothing to the log, so these launchers have none."""
    unused: Any = None
    fake: Any = catalog
    return RunLauncher(_spec(dsn, log_dir, **limits), registry, fake, unused)


async def _until_started(registry: ChildRegistry) -> None:
    async def started() -> bool:
        return registry.running() != ()

    await until(started)


class TestAFailedStartLeavesNothing:
    @pytest.mark.parametrize(
        "failure",
        [DatabaseUnavailableError("gone"), PermanentError("broken")],
        ids=["transient", "permanent"],
    )
    async def test_a_database_failure_stops_the_orchestrator_and_frees_the_limit(
        self, migrated_dsn: str, tmp_path: Path, failure: Exception
    ) -> None:
        registry = ChildRegistry()
        catalog = _SeedingFails(failure)
        launcher = _launcher(migrated_dsn, tmp_path, catalog, registry, max_active_runs=1)
        for _ in range(2):  # The second would be refused as too many, if the first still counted.
            with pytest.raises(ApiError) as refused:
                await launcher.start_run(1)
            assert refused.value.code == "run_start_failed"
            assert registry.running() == ()

    async def test_an_unexpected_failure_stops_the_orchestrator_and_is_not_hidden(
        self, migrated_dsn: str, tmp_path: Path
    ) -> None:
        registry = ChildRegistry()
        catalog = _SeedingFails(ValueError("a bug"))
        with pytest.raises(ValueError, match="a bug"):
            await _launcher(migrated_dsn, tmp_path, catalog, registry).start_run(1)
        assert registry.running() == ()

    async def test_cancelling_a_start_stops_the_orchestrator(
        self, migrated_dsn: str, tmp_path: Path
    ) -> None:
        registry = ChildRegistry()
        launcher = _launcher(migrated_dsn, tmp_path, _SeedingFails(None), registry)
        start = asyncio.create_task(launcher.start_run(1))
        await _until_started(registry)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start
        assert registry.running() == ()

    async def test_cancelling_the_cleanup_too_still_finishes_it(
        self, migrated_dsn: str, tmp_path: Path
    ) -> None:
        registry = ChildRegistry()
        launcher = _launcher(migrated_dsn, tmp_path, _SeedingFails(None), registry)
        start = asyncio.create_task(launcher.start_run(1))
        await _until_started(registry)
        start.cancel()
        await asyncio.sleep(0.01)
        start.cancel()
        with pytest.raises(asyncio.CancelledError):
            await start

        async def stopped() -> bool:
            return registry.running() == ()

        await until(stopped)

    async def test_a_child_that_cannot_be_recorded_is_not_left_running(
        self, migrated_dsn: str, tmp_path: Path
    ) -> None:
        seen: list[int] = []

        async def unreadable(pid: int) -> str | None:
            seen.append(pid)
            raise OSError("out of file descriptors")

        registry = ChildRegistry(unreadable)
        launcher = _launcher(migrated_dsn, tmp_path, _SeedingFails(None), registry)
        with pytest.raises(ApiError):
            await launcher.start_run(1)
        assert len(seen) == 1

        async def gone() -> bool:
            return await read_start_time(seen[0]) is None

        await until(gone)


@dataclass
class _FakeProcess:
    """A worker that dies by the signal it is sent, as a real one does."""

    returncode: int | None = None
    signals: list[int] = field(default_factory=list)

    def send_signal(self, signum: int) -> None:
        self.signals.append(signum)
        self.returncode = -signum

    async def wait(self) -> int:
        assert self.returncode is not None
        return self.returncode


class _FlakyEvents:
    """The real log, except that appending the chosen types fails until told otherwise."""

    def __init__(self, inner: EventLog) -> None:
        self._inner = inner
        self.failing: frozenset[EventType] = frozenset()
        self.appended: tuple[EventType, ...] = ()

    async def append(self, draft: EventDraft) -> None:
        if draft.type in self.failing:
            raise DatabaseUnavailableError("the log is down")
        await self._inner.append(draft)
        self.appended = (*self.appended, draft.type)


@dataclass(frozen=True)
class KillRig:
    launcher: RunLauncher
    events: _FlakyEvents
    conn: asyncpg.Connection
    first: _FakeProcess
    second: _FakeProcess
    third: _FakeProcess

    async def kinds(self) -> list[str]:
        rows = await self.conn.fetch(
            "SELECT type FROM events WHERE run_id = $1 AND type = ANY($2) ORDER BY seq",
            RUN,
            [EventType.CHAOS_INJECTED.value, EventType.WORKER_STOPPED.value],
        )
        return [row["type"] for row in rows]

    def signaled(self) -> list[_FakeProcess]:
        return [p for p in (self.first, self.second, self.third) if p.signals]

    async def crash_left_a_record(self, pid: int) -> None:
        """What an API that died after the event, before the signal, leaves in the log."""
        await self.events.append(
            EventDraft.model_validate(
                {
                    "run_id": RUN,
                    "type": EventType.CHAOS_INJECTED,
                    "payload": {"kind": "kill_worker", "target": f"worker pid={pid}"},
                    "dedupe_key": f"chaos_injected:kill:{REQUEST}",
                }
            )
        )


async def _announce(conn: asyncpg.Connection, pid: int) -> None:
    payload = '{"worker_id": "' + WORKER_ID.format(pid=pid) + '"}'
    await conn.execute(
        "INSERT INTO events (run_id, type, payload) VALUES ($1, $2, $3::jsonb)",
        RUN,
        EventType.WORKER_STARTED.value,
        payload,
    )


@pytest.fixture
async def kill_rig(migrated_dsn: str, tmp_path: Path) -> AsyncIterator[KillRig]:
    async def same_start(_: int) -> str:
        return "the-same-start-time"

    async with database(migrated_dsn) as db:
        await seed_run(db, RUN)
        conn = await connect(migrated_dsn)
        registry = ChildRegistry(same_start)
        first, second, third = _FakeProcess(), _FakeProcess(), _FakeProcess()
        for pid, process in ((FIRST_PID, first), (SECOND_PID, second), (THIRD_PID, third)):
            await registry.record(RUN, ChildRole.WORKER, process, pid)
            await _announce(conn, pid)
        events = _FlakyEvents(event_log(db))
        catalog = PostgresRunCatalog(db, retrier=retrier())
        fake: Any = events
        launcher = RunLauncher(_spec(migrated_dsn, tmp_path), registry, catalog, fake)
        try:
            yield KillRig(launcher, events, conn, first, second, third)
        finally:
            await conn.close(timeout=5.0)


class TestAKillIsLoggedBeforeItLands:
    async def test_only_the_injection_is_logged_when_the_signal_goes(
        self, kill_rig: KillRig
    ) -> None:
        die = kill_rig.first.send_signal
        logged_at_signal: list[tuple[EventType, ...]] = []

        def noting(signum: int) -> None:
            logged_at_signal.append(kill_rig.events.appended)
            die(signum)

        kill_rig.first.send_signal = noting  # type: ignore[method-assign]
        report = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert report.pid == FIRST_PID
        assert report.workers_left == 2
        assert logged_at_signal == [(EventType.CHAOS_INJECTED,)]
        assert await kill_rig.kinds() == ["chaos_injected", "worker_stopped"]

    async def test_if_the_injection_cannot_be_written_nothing_is_killed(
        self, kill_rig: KillRig
    ) -> None:
        kill_rig.events.failing = frozenset({EventType.CHAOS_INJECTED})
        with pytest.raises(DatabaseUnavailableError):
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert kill_rig.signaled() == []
        assert await kill_rig.kinds() == []

    async def test_a_retry_after_success_neither_logs_nor_kills_again(
        self, kill_rig: KillRig
    ) -> None:
        first = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        again = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert again.pid == first.pid
        assert (first.replayed, again.replayed) == (False, True)
        assert kill_rig.signaled() == [kill_rig.first]
        assert kill_rig.first.signals == [signal.SIGKILL]
        assert await kill_rig.kinds() == ["chaos_injected", "worker_stopped"]

    async def test_a_new_request_may_kill_another_worker(self, kill_rig: KillRig) -> None:
        await kill_rig.launcher.kill_worker(RUN, REQUEST)
        other = await kill_rig.launcher.kill_worker(RUN, "request-0002")
        assert other.pid == SECOND_PID
        assert await kill_rig.kinds() == ["chaos_injected", "worker_stopped"] * 2

    async def test_a_retry_after_a_lost_stop_event_writes_it_and_kills_no_one_new(
        self, kill_rig: KillRig
    ) -> None:
        kill_rig.events.failing = frozenset({EventType.WORKER_STOPPED})
        with pytest.raises(DatabaseUnavailableError):
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert await kill_rig.kinds() == ["chaos_injected"]
        kill_rig.events.failing = frozenset()
        report = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert report.pid == FIRST_PID
        assert kill_rig.signaled() == [kill_rig.first]
        assert kill_rig.first.signals == [signal.SIGKILL]
        assert await kill_rig.kinds() == ["chaos_injected", "worker_stopped"]

    async def test_a_retry_after_a_crash_before_the_signal_lands_on_the_recorded_worker(
        self, kill_rig: KillRig
    ) -> None:
        await kill_rig.crash_left_a_record(SECOND_PID)
        report = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert report.pid == SECOND_PID
        assert report.replayed is True
        assert kill_rig.signaled() == [kill_rig.second]
        assert await kill_rig.kinds() == ["chaos_injected", "worker_stopped"]

    async def test_a_retry_this_api_cannot_finish_says_so_and_touches_nothing(
        self, kill_rig: KillRig
    ) -> None:
        """An API restarted since the record knows no such child, and claims nothing about it."""
        await kill_rig.crash_left_a_record(UNKNOWN_PID)
        report = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert report.pid == UNKNOWN_PID
        assert report.replayed is True
        assert report.held_a_task is None
        assert kill_rig.signaled() == []
        assert await kill_rig.kinds() == ["chaos_injected"]

    async def test_a_worker_that_exited_by_itself_is_not_logged_as_killed(
        self, kill_rig: KillRig
    ) -> None:
        def exits_clean(_: int) -> None:
            kill_rig.first.returncode = 0

        kill_rig.first.send_signal = exits_clean  # type: ignore[method-assign]
        with pytest.raises(ApiError) as refused:
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert refused.value.code == "worker_gone"
        assert await kill_rig.kinds() == ["chaos_injected"]


class TestRetriesAcrossRequests:
    async def test_a_resumed_kill_still_refuses_the_last_worker(self, kill_rig: KillRig) -> None:
        """A recorded the second worker; B then took the first. A's retry would leave none."""
        kill_rig.third.returncode = -signal.SIGKILL
        await kill_rig.crash_left_a_record(SECOND_PID)
        other = await kill_rig.launcher.kill_worker(RUN, "request-0002")
        assert other.pid == FIRST_PID
        with pytest.raises(ApiError) as refused:
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert refused.value.status == 409
        assert refused.value.code == "last_worker"
        assert kill_rig.second.signals == []
        assert kill_rig.launcher.live_workers(RUN) == 1

    async def test_two_requests_for_one_worker_log_one_death(self, kill_rig: KillRig) -> None:
        """A recorded the first worker and failed; B killed it; A's retry adds no second death."""
        await kill_rig.crash_left_a_record(FIRST_PID)
        other = await kill_rig.launcher.kill_worker(RUN, "request-0002")
        assert other.pid == FIRST_PID
        retried = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert retried.pid == FIRST_PID
        assert await kill_rig.kinds() == ["chaos_injected", "chaos_injected", "worker_stopped"]


class TestTheLastWorkerIsRecheckedAtSignalTime:
    """The count taken at the start is stale by the time two awaits to the database have passed."""

    async def _two_alive(self, kill_rig: KillRig) -> None:
        kill_rig.third.returncode = -signal.SIGKILL

    async def test_a_worker_dying_during_the_lease_lookup_spares_the_survivor(
        self, kill_rig: KillRig
    ) -> None:
        await self._two_alive(kill_rig)
        catalog: Any = kill_rig.launcher._catalog
        real = catalog.lease_holders

        async def second_dies_meanwhile(run_id: RunId) -> frozenset[int]:
            kill_rig.second.returncode = -signal.SIGKILL
            return await real(run_id)  # type: ignore[no-any-return]

        catalog.lease_holders = second_dies_meanwhile
        with pytest.raises(ApiError) as refused:
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert (refused.value.status, refused.value.code) == (409, "last_worker")
        assert kill_rig.first.signals == []

    async def test_a_worker_dying_during_the_event_append_spares_the_survivor(
        self, kill_rig: KillRig
    ) -> None:
        await self._two_alive(kill_rig)
        real = kill_rig.events.append

        async def second_dies_meanwhile(draft: EventDraft) -> None:
            kill_rig.second.returncode = -signal.SIGKILL
            await real(draft)

        kill_rig.events.append = second_dies_meanwhile  # type: ignore[method-assign]
        with pytest.raises(ApiError) as refused:
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert refused.value.code == "last_worker"
        assert kill_rig.first.signals == []
        # Only the attempt is on record. No worker_stopped follows it, so no death is claimed.
        assert await kill_rig.kinds() == ["chaos_injected"]

    async def test_a_retry_stays_refused_while_alone_and_lands_once_a_worker_is_back(
        self, kill_rig: KillRig, caplog: pytest.LogCaptureFixture
    ) -> None:
        await self._two_alive(kill_rig)
        real = kill_rig.events.append

        async def second_dies_meanwhile(draft: EventDraft) -> None:
            kill_rig.second.returncode = -signal.SIGKILL
            await real(draft)

        kill_rig.events.append = second_dies_meanwhile  # type: ignore[method-assign]
        with caplog.at_level("WARNING", logger="phalanx.api.launcher"), pytest.raises(ApiError):
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert f"pid {FIRST_PID} of run {RUN}" in caplog.text
        with pytest.raises(ApiError) as again:
            await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert again.value.code == "last_worker"
        assert kill_rig.first.signals == []
        replacement = _FakeProcess()
        await kill_rig.launcher._registry.record(RUN, ChildRole.WORKER, replacement, THIRD_PID + 1)
        report = await kill_rig.launcher.kill_worker(RUN, REQUEST)
        assert (report.pid, report.replayed) == (FIRST_PID, True)
        assert kill_rig.first.signals == [signal.SIGKILL]
        assert await kill_rig.kinds() == ["chaos_injected", "worker_stopped"]
