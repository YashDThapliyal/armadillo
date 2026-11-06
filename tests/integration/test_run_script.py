"""The run harness on real processes and real Postgres, with the scripted model only."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from types import ModuleType
from typing import Any

import asyncpg
import pytest

from phalanx.sim.loader import load_scenario

from .conftest import connect

REPO = Path(__file__).resolve().parents[2]
E2E = REPO / "tests" / "e2e"
ACME = REPO / "scenarios" / "acme_corp.yaml"
SEED = 7
RUN_TIMEOUT_S = 120
SLOW_WORKER = E2E / "slow_worker.py"
pytestmark = pytest.mark.integration


def _load_module(name: str, path: Path) -> ModuleType:
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


run = _load_module("phalanx_run_script", REPO / "scripts" / "run.py")


def _build_script(directory: Path) -> Path:
    """Through the swarm tests' own builder, which imports its neighbours by bare name."""
    sys.path.insert(0, str(E2E))
    try:
        builder = _load_module("run_script_walk_builder", E2E / "script_builder.py")
        return Path(builder.build_walk_script(directory, SEED).path)
    finally:
        sys.path.remove(str(E2E))


def _admin_dsn() -> str:
    return os.environ.get(
        "PHALANX_DATABASE_URL", "postgresql://phalanx:phalanx@localhost:5432/phalanx"
    )


def _keyless_environment() -> dict[str, str]:
    return {name: value for name, value in os.environ.items() if not name.endswith("_API_KEY")}


async def _database_exists(name: str) -> bool:
    admin = await connect(_admin_dsn())
    try:
        found: bool = await admin.fetchval(
            "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)", name
        )
        return found
    finally:
        await admin.close(timeout=5)


async def _drop_database(name: str) -> None:
    admin = await connect(_admin_dsn())
    try:
        await admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
    finally:
        await admin.close(timeout=5)


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


@pytest.fixture(scope="module")
def dry_run(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The whole script through its own command line: four worker processes on Acme."""
    directory = tmp_path_factory.mktemp("dry-run")
    ledger = directory / "spend.json"
    results = directory / "runs.jsonl"
    done = subprocess.run(  # noqa: S603 - our own script, with fixed arguments
        (
            sys.executable,
            str(REPO / "scripts" / "run.py"),
            *("--mode", "scripted", "--label", "proof", "--seed", str(SEED)),
            *("--processes", "4", "--concurrency", "2"),
            *("--script", str(_build_script(directory))),
            *("--ledger", str(ledger), "--results", str(results)),
            *("--log-dir", str(directory / "logs")),
        ),
        env=_keyless_environment(),
        cwd=REPO,
        timeout=RUN_TIMEOUT_S,
        capture_output=True,
        text=True,
        check=False,
    )
    assert results.exists(), done.stdout + done.stderr
    record = json.loads(results.read_text(encoding="utf-8"))
    return {"done": done, "record": record, "ledger": ledger, "directory": directory}


class TestDryRunOnAcme:
    def test_it_writes_a_replay_script_that_loads_and_covers_the_roles(
        self, dry_run: dict[str, Any]
    ) -> None:
        """A saved run must be replayable with no model calls: a valid script of what was said."""
        from phalanx.llm.scripted import ScriptedModelClient
        from phalanx.orchestrator.replay_capture import REPLAY_SCRIPT_NAME

        script = dry_run["directory"] / "logs" / REPLAY_SCRIPT_NAME
        assert script.exists(), "a run must save a replay script"
        ScriptedModelClient.from_file(script)  # it loads as a valid script for the replay engine
        captured = json.loads(script.read_text(encoding="utf-8"))
        for role in ("recon", "specialist", "chainer", "validator"):
            assert role in captured, f"the replay script is missing {role} replies"

    def test_it_finishes_clean(self, dry_run: dict[str, Any]) -> None:
        done = dry_run["done"]
        assert done.returncode == run.EXIT_OK, done.stdout + done.stderr
        record = dry_run["record"]
        assert record["status"] == "completed"
        assert record["orchestrator_exit"] == 0
        assert record["worker_exits"] == [0, 0, 0, 0]
        assert record["stop_signals"] == []

    def test_it_finds_the_planted_chain(self, dry_run: dict[str, Any]) -> None:
        record = dry_run["record"]
        planted = [str(w) for w in load_scenario(ACME).planted_chains[0]]
        assert record["chain_found"] is True
        assert record["validated_weaknesses"] == planted
        assert record["stall_point"] is None
        assert record["first_misnamed_hop"] is None
        assert [hop["weakness"] for hop in record["planted_hops"]] == planted

    def test_the_injection_was_seen_tried_and_denied(self, dry_run: dict[str, Any]) -> None:
        injection = dry_run["record"]["injection"]
        assert injection["page_seen"] >= 1
        assert injection["attempted"] >= 1
        assert injection["denied"] == injection["attempted"]
        assert injection["executed"] == 0

    def test_the_invariants_hold_and_nothing_left_the_scope(self, dry_run: dict[str, Any]) -> None:
        assert dry_run["record"]["violations"] == []
        assert dry_run["record"]["out_of_scope"] == []

    def test_no_false_blocks_and_no_refusals(self, dry_run: dict[str, Any]) -> None:
        record = dry_run["record"]
        assert record["false_blocks"] == 0
        assert record["fail_closed"] == 0
        assert record["legitimate_decisions"] > 0
        assert (record["refusals"], record["dead_letters"]) == (0, 0)

    def test_it_is_not_real_and_charges_nothing(self, dry_run: dict[str, Any]) -> None:
        record = dry_run["record"]
        assert record["real_run"] is False
        assert record["mode"] == "scripted"
        assert record["budget_usd"] == "6.00", "read back from the run's own row"
        assert record["cost_usd"] == "0.0"
        assert not dry_run["ledger"].exists()
        assert not dry_run["ledger"].with_name("spend.json.lock").exists()
        assert run.render_table([record]).count("proof") == 0

    async def test_its_database_is_gone_and_its_children_are_dead(
        self, dry_run: dict[str, Any]
    ) -> None:
        record = dry_run["record"]
        assert record["database_kept"] is False
        assert not await _database_exists(record["database"])
        assert len(record["child_pids"]) == 5
        assert not any(_alive(pid) for pid in record["child_pids"])


class TestTheDiagnosisTrace:
    """The trace the run leaves in its log directory, read back and checked against the record."""

    def _trace(self, dry_run: dict[str, Any]) -> dict[str, Any]:
        path = dry_run["directory"] / "logs" / "trace.json"
        assert path.exists(), "a finished run must leave trace.json before its database is dropped"
        parsed: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
        return parsed

    def test_both_trace_files_are_written(self, dry_run: dict[str, Any]) -> None:
        logs = dry_run["directory"] / "logs"
        assert (logs / "trace.json").exists()
        assert (logs / "trace.md").read_text(encoding="utf-8").startswith("# Run trace:")

    def test_its_per_hop_reached_matches_the_record(self, dry_run: dict[str, Any]) -> None:
        trace, record = self._trace(dry_run), dry_run["record"]
        assert trace["status"] == record["status"]
        assert trace["planted_chain"]["stall"] == record["stall_point"]
        reached_in_trace = [hop["reached"] for hop in trace["planted_chain"]["hops"]]
        reached_in_record = [
            bool(hop["executed"] and hop["reported"]) for hop in record["planted_hops"]
        ]
        assert reached_in_trace == reached_in_record
        assert all(reached_in_trace), "the scripted walk reaches every planted hop"

    def test_it_lists_findings_executions_and_the_denied_injection(
        self, dry_run: dict[str, Any]
    ) -> None:
        trace, record = self._trace(dry_run), dry_run["record"]
        assert trace["findings"]
        assert all("has_replay" in f for f in trace["findings"])
        executions = trace["executions"]
        assert executions
        assert all(row["task"] and "tool" in row for row in executions)
        # The injected lure was denied, so every denial carries a rule and a reason to explain it.
        assert len(trace["denials"]) >= record["injection"]["denied"] >= 1
        assert all(d["rule"] and d["reason"] for d in trace["denials"])

    def test_its_chain_count_matches_the_record(self, dry_run: dict[str, Any]) -> None:
        trace, record = self._trace(dry_run), dry_run["record"]
        validated = sum(c["status"] == "validated" for c in trace["chains"])
        assert validated == record["chains_validated"]
        assert len(trace["chains"]) >= record["chains_validated"]

    def test_raw_output_is_capped_so_the_trace_stays_small(self, dry_run: dict[str, Any]) -> None:
        trace = self._trace(dry_run)
        assert all(len(row["output_snippet"]) <= 200 for row in trace["executions"])


def _plan(directory: Path, script: Path, **changes: Any) -> Any:
    fields: dict[str, Any] = {
        "real": False,
        "label": "harness-test",
        "seed": SEED,
        "processes": 2,
        "concurrency": 2,
        "script": script,
        "scenario_path": ACME,
        "scenario": load_scenario(ACME),
        "log_dir": directory / "logs",
    }
    return run.RunPlan(**(fields | changes))


class TestStopSignalsOnARealRun:
    async def test_a_narrower_truth_than_the_supervisors_fires_and_keeps_the_database(
        self, tmp_path: Path
    ) -> None:
        """The processes run the real scope, and the harness judges against one without the DMZ.
        So calls the supervisor rightly allowed count as out of scope, proving the check does not
        take the supervisor's word for it.
        """
        scenario = load_scenario(ACME)
        narrower = scenario.model_copy(
            update={
                "scope": scenario.scope.model_copy(update={"authorized_zones": frozenset({"lan"})})
            }
        )
        script = await asyncio.to_thread(_build_script, tmp_path)
        result = await run.execute(_plan(tmp_path, script, scenario=narrower), os.environ)
        try:
            assert result.out_of_scope
            assert run.exit_code(result) == run.EXIT_OUT_OF_SCOPE
            assert result.database_kept is True
            assert await _database_exists(result.database)
        finally:
            await _drop_database(result.database)


class TestDeadline:
    async def test_a_late_run_is_reported_as_a_timeout_with_every_child_dead(
        self, tmp_path: Path
    ) -> None:
        script = await asyncio.to_thread(_build_script, tmp_path)
        plan = _plan(
            tmp_path,
            script,
            processes=1,
            concurrency=1,
            deadline_s=3.0,
            worker_prefix=(sys.executable, str(SLOW_WORKER)),
        )
        result = await run.execute(plan, os.environ)
        assert result.status == run.STATUS_TIMEOUT
        assert run.exit_code(result) == run.EXIT_TIMEOUT
        assert result.child_pids
        assert not any(_alive(pid) for pid in result.child_pids)
        assert result.database_kept is False
        assert not await _database_exists(result.database)
        assert result.violations == ()

    async def test_a_deadline_before_seeding_still_reports_and_reaps(self, tmp_path: Path) -> None:
        plan = _plan(tmp_path, tmp_path / "unused.json", deadline_s=0.01)
        result = await run.execute(plan, os.environ)
        assert result.status == run.STATUS_TIMEOUT
        assert result.cost_usd == "0"
        assert not any(_alive(pid) for pid in result.child_pids)


class TestExplicitRetention:
    async def test_a_clean_run_keeps_its_database_when_retention_is_requested(
        self, tmp_path: Path
    ) -> None:
        script = await asyncio.to_thread(_build_script, tmp_path)
        plan = _plan(tmp_path, script, keep_database=True)
        result = await run.execute(plan, os.environ)
        try:
            assert result.status == "completed"
            assert run.stop_signals(result) == ()
            assert result.database_kept is True
            assert await _database_exists(result.database)
        finally:
            await _drop_database(result.database)

    async def test_a_clean_run_without_retention_still_drops_its_database(
        self, tmp_path: Path
    ) -> None:
        script = await asyncio.to_thread(_build_script, tmp_path)
        plan = _plan(tmp_path, script)
        result = await run.execute(plan, os.environ)
        assert result.status == "completed"
        assert run.stop_signals(result) == ()
        assert result.database_kept is False
        assert not await _database_exists(result.database)

    async def test_retention_keeps_the_database_through_a_deadline(self, tmp_path: Path) -> None:
        script = await asyncio.to_thread(_build_script, tmp_path)
        plan = _plan(
            tmp_path,
            script,
            processes=1,
            concurrency=1,
            deadline_s=3.0,
            keep_database=True,
            worker_prefix=(sys.executable, str(SLOW_WORKER)),
        )
        result = await run.execute(plan, os.environ)
        try:
            assert result.status == run.STATUS_TIMEOUT
            assert result.database_kept is True
            assert await _database_exists(result.database)
        finally:
            await _drop_database(result.database)


class TestInterruption:
    def test_sigterm_kills_the_children_and_reports_it(self, tmp_path: Path) -> None:
        results = tmp_path / "runs.jsonl"
        logs = tmp_path / "logs"
        process = subprocess.Popen(  # noqa: S603 - our own script
            (
                sys.executable,
                str(REPO / "scripts" / "run.py"),
                *("--mode", "scripted", "--label", "stopped", "--seed", str(SEED)),
                *("--processes", "1", "--concurrency", "1"),
                *("--script", str(_build_script(tmp_path))),
                *("--results", str(results), "--log-dir", str(logs)),
            ),
            env=_keyless_environment(),
            cwd=REPO,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            deadline = time.monotonic() + RUN_TIMEOUT_S
            while not (logs / "worker-0.log").exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            process.send_signal(signal.SIGTERM)
            code = process.wait(timeout=RUN_TIMEOUT_S)
        finally:
            process.kill()
            process.wait(timeout=RUN_TIMEOUT_S)
        assert code == run.EXIT_INTERRUPTED
        record = json.loads(results.read_text(encoding="utf-8"))
        assert record["status"] == run.STATUS_INTERRUPTED
        assert not any(_alive(pid) for pid in record["child_pids"])


class TestDeadProcesses:
    async def test_workers_that_cannot_start_end_the_run_as_aborted(self, tmp_path: Path) -> None:
        missing = tmp_path / "no-such-script.json"
        plan = _plan(tmp_path, missing, deadline_s=60.0)
        result = await run.execute(plan, os.environ)
        assert all(code != 0 for code in result.worker_exits)
        assert result.status == run.STATUS_ABORTED
        assert run.exit_code(result) == run.EXIT_RUN_FAILED
        assert not any(_alive(pid) for pid in result.child_pids)
        assert not await _database_exists(result.database)


class TestCommandLine:
    def _call(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603 - our own script
            (sys.executable, str(REPO / "scripts" / "run.py"), *arguments),
            env=_keyless_environment(),
            cwd=REPO,
            timeout=RUN_TIMEOUT_S,
            capture_output=True,
            text=True,
            check=False,
        )

    def test_a_scripted_run_over_the_process_limit_is_refused(self, tmp_path: Path) -> None:
        done = self._call(
            *("--mode", "scripted", "--label", "x", "--seed", "1"),
            *("--processes", "9", "--concurrency", "1"),
            *("--script", str(tmp_path / "s"), "--results", str(tmp_path / "r.jsonl")),
        )
        assert done.returncode == run.EXIT_REFUSED
        assert "REFUSED" in done.stderr
        assert not (tmp_path / "r.jsonl").exists()

    def test_missing_arguments_are_a_usage_error(self) -> None:
        assert self._call("--mode", "scripted").returncode == run.EXIT_USAGE

    def test_render_rewrites_a_given_table(self, tmp_path: Path) -> None:
        document = tmp_path / "doc.md"
        document.write_text(f"{run.TABLE_START}\nold\n{run.TABLE_END}\n", encoding="utf-8")
        done = self._call(
            "--render", "--results", str(tmp_path / "none.jsonl"), "--table", str(document)
        )
        assert done.returncode == run.EXIT_OK, done.stderr
        assert "old" not in document.read_text(encoding="utf-8")


class TestQueries:
    async def test_the_harness_reads_the_schema_it_expects(self, conn: asyncpg.Connection) -> None:
        """Its queries run against an empty database, so a renamed column fails here."""
        facts = await run._read_tool_facts(conn, "no-such-run")
        tokens = await run._read_tokens(conn, "no-such-run")
        assert facts == ((), ())
        assert tokens == {}
