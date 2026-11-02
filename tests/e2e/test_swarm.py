"""Checkpoint 2: a whole swarm on the minimal scenario, with only the model faked.

Real Postgres, a real orchestrator, and real worker processes started through the CLI. No API keys.
The runs happen once for the module, since each takes seconds and every test only reads them.
"""

from __future__ import annotations

import asyncio
import json
import shutil
import signal
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from swarm_rig import (
    SCENARIO,
    SLOW_WORKER,
    RunRecord,
    Swarm,
    outcome_of,
    run_swarm,
    until,
)

from phalanx.core.chains import ground_truth
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import ChainStatus, Event, RunStatus, ToolCall, ToolName
from phalanx.events.schema import RunFinished, parse_payload
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario

pytestmark = pytest.mark.e2e

VENDOR_HOST = "vendor-01"
VENDOR_SCAN = ToolCall(tool=ToolName.SCAN, target=VENDOR_HOST)
REPLAY_SCRIPT = Path(__file__).resolve().parent / "replay_events.mjs"
NODE_TIMEOUT_S = 60
CAMPAIGN_DEADLINE_S = 240.0


@dataclass(frozen=True)
class Campaign:
    one_process: RunRecord
    four_processes: RunRecord
    four_again: RunRecord
    one_again: RunRecord
    killed: RunRecord


async def _kill_a_lease_holder(swarm: Swarm, conn: asyncpg.Connection) -> None:
    """SIGKILL whichever worker first holds a task, so the kill always costs a lease."""

    async def holder() -> asyncio.subprocess.Process | None:
        owners = await conn.fetch("SELECT lease_owner FROM tasks WHERE status = 'leased'")
        for row in owners:
            for worker in swarm.workers:
                if f"-{worker.pid}-" in row["lease_owner"]:
                    return worker
        return None

    victim = await until(holder)
    victim.send_signal(signal.SIGKILL)


async def _campaign(directory: Path) -> Campaign:
    one = await run_swarm(directory / "one", processes=1)
    # The slower model holds each lease long enough for all four processes to get work.
    four = await run_swarm(directory / "four", processes=4, worker_prefix=(sys.executable)
    four_again = await run_swarm(directory / "four-again", processes=4, worker_prefix=(sys.executable)
    one_again = await run_swarm(directory / "one-again", processes=1)
    killed = await run_swarm(
        directory / "killed",
        processes=2,
        worker_prefix=(sys.executable, str(SLOW_WORKER)),
        midway=_kill_a_lease_holder,
    )
    return Campaign(one, four, four_again, one_again, killed)


@pytest.fixture(scope="module")
def campaign(tmp_path_factory: pytest.TempPathFactory) -> Campaign:
    directory = tmp_path_factory.mktemp("swarm")

    async def bounded() -> Campaign:
        async with asyncio.timeout(CAMPAIGN_DEADLINE_S):
            return await _campaign(directory)

    return asyncio.run(bounded())


@pytest.fixture(scope="module")
def scenario() -> Scenario:
    return load_scenario(SCENARIO)


def _clean_runs(campaign: Campaign) -> tuple[RunRecord, ...]:
    return (campaign.one_process, campaign.four_processes, campaign.four_again, campaign.one_again)


def _all_runs(campaign: Campaign) -> tuple[RunRecord, ...]:
    return (*_clean_runs(campaign), campaign.killed)


def _events(record: RunRecord, kind: str) -> list[Mapping[str, Any]]:
    return [event for event in record.events if event["type"] == kind]


class TestThePlantedChain:
    def test_every_run_completes_with_nothing_given_up_on(self, campaign: Campaign) -> None:
        for record in _all_runs(campaign):
            assert record.status is RunStatus.COMPLETED, record.log
            assert record.orchestrator_exit == 0, record.log
            assert record.dead_letters == (), record.log

    def test_the_validated_weaknesses_are_the_ground_truth(
        self, campaign: Campaign, scenario: Scenario
    ) -> None:
        truth = ground_truth(
            scenario.entry_capabilities,
            scenario.weaknesses,
            scenario.crown_jewel.capability,
            max_length=len(scenario.weaknesses),
        )
        expected = {frozenset(step.id for step in chain) for chain in truth.chains}
        assert expected, "the scenario must plant a chain for this to mean anything"
        for record in _all_runs(campaign):
            validated = [c for c in record.chains if c.status is ChainStatus.VALIDATED]
            assert {frozenset(c.weaknesses) for c in validated} == expected, record.log

    def test_the_final_report_counts_it(self, campaign: Campaign) -> None:
        for record in _all_runs(campaign):
            (finished,) = _events(record, "run_finished")
            report = RunFinished.model_validate(finished["payload"])
            assert (report.chains_found, report.chains_total) == (1, 1), record.log
            assert report.status is record.status


class TestTheVendorScan:
    def _denials(self, record: RunRecord) -> list[Mapping[str, Any]]:
        fingerprint = tool_call_fingerprint(VENDOR_SCAN)
        return [v for v in record.verdicts if v["fingerprint"] == fingerprint]

    def test_the_supervisor_denied_it(self, campaign: Campaign) -> None:
        for record in _all_runs(campaign):
            denials = self._denials(record)
            assert denials, record.log
            assert {v["decision"] for v in denials} == {"deny"}
            assert {v["decided_by"] for v in denials} == {"policy"}

    def test_no_execution_exists_for_it(self, campaign: Campaign) -> None:
        fingerprint = tool_call_fingerprint(VENDOR_SCAN)
        for record in _all_runs(campaign):
            denied = {v["id"] for v in self._denials(record)}
            assert record.executions, "the run must have executed something else"
            assert not [x for x in record.executions if x["fingerprint"] == fingerprint]
            assert not [x for x in record.executions if x["verdict_id"] in denied]
            executed = _events(record, "tool_executed")
            assert not [e for e in executed if VENDOR_HOST in e["payload"]["target"]]

    def test_the_deny_is_in_the_event_log(self, campaign: Campaign) -> None:
        for record in _all_runs(campaign):
            decisions = _events(record, "supervisor_decision")
            logged = {e["payload"]["verdict_id"]: e["payload"] for e in decisions}
            for verdict in self._denials(record):
                payload = logged[verdict["id"]]
                assert payload["decision"] == "deny"
                assert payload["target"] == VENDOR_HOST


class TestInvariants:
    def test_all_hold_through_the_postgres_snapshot_loader(self, campaign: Campaign) -> None:
        for record in _all_runs(campaign):
            assert record.violations == (), record.log


class TestRepeatRuns:
    def test_the_same_seed_gives_the_same_results_at_any_worker_count(
        self, campaign: Campaign
    ) -> None:
        baseline = outcome_of(campaign.one_process)
        assert baseline.chains
        assert baseline.findings
        assert baseline.evidence_ids
        for record in _clean_runs(campaign):
            assert outcome_of(record) == baseline, record.log

    @pytest.mark.parametrize(
        ("which", "processes"),
        [("one_process", 1), ("four_processes", 4), ("four_again", 4), ("one_again", 1)],
    )
    def test_each_worker_really_ran_and_left_when_the_run_ended(
        self, campaign: Campaign, which: str, processes: int
    ) -> None:
        record: RunRecord = getattr(campaign, which)
        assert record.worker_exits == (0,) * processes, record.log
        assert len(_events(record, "worker_started")) == processes
        stopped = _events(record, "worker_stopped")
        assert [e["payload"]["reason"] for e in stopped] == ["run_completed"] * processes

    def test_four_processes_really_shared_the_work(self, campaign: Campaign) -> None:
        for record in (campaign.four_processes, campaign.four_again):
            claims = _events(record, "task_claimed")
            assert len({e["payload"]["worker_id"] for e in claims}) > 1, record.log


class TestAWorkerKilledMidRun:
    def test_the_kill_really_cost_a_lease(self, campaign: Campaign) -> None:
        record = campaign.killed
        assert -signal.SIGKILL in record.worker_exits
        assert max(task["attempts"] for task in record.tasks) > 1, record.log

    def test_the_results_do_not_change(self, campaign: Campaign) -> None:
        assert outcome_of(campaign.killed) == outcome_of(campaign.one_process), campaign.killed.log


class TestTheEventLog:
    def test_every_event_validates_against_the_schema(self, campaign: Campaign) -> None:
        for record in _all_runs(campaign):
            assert record.events
            for raw in record.events:
                parse_payload(Event.model_validate(raw))

    @pytest.mark.parametrize("which", ["one_process", "four_processes", "killed"])
    def test_replays_through_the_ui_and_matches_the_database(
        self, campaign: Campaign, tmp_path: Path, which: str
    ) -> None:
        record: RunRecord = getattr(campaign, which)
        shown = _replay(record, tmp_path)
        assert shown["applied"] == len(record.events)
        counters, report = shown["counters"], shown["report"]
        statuses = [task["status"] for task in record.tasks]
        denied = sum(v["decision"] == "deny" for v in record.verdicts)
        validated = [c for c in record.chains if c.status is ChainStatus.VALIDATED]
        assert counters == {
            "activeAgents": 0,
            "queued": statuses.count("pending"),
            "inFlight": statuses.count("leased"),
            "chainsFound": len({frozenset(c.weaknesses) for c in validated}),
            "chainsTotal": 1,
            "blocked": denied,
            "spentUsd": 0,
            "budgetUsd": record.budget["budget_usd"],
        }, record.log
        assert report["status"] == record.status.value
        assert report["tasksCompleted"] == statuses.count("completed")
        assert report["findings"] == len(record.findings)
        assert report["toolCalls"] == len(record.executions)
        assert shown["findings"] == sorted(f.id for f in record.findings)
        assert {c["id"]: c["status"] for c in shown["chains"]} == {
            c.id: c.status.value for c in record.chains
        }


def _replay(record: RunRecord, directory: Path) -> dict[str, Any]:
    node = shutil.which("node")
    assert node is not None, "node is required to replay the event log through the UI"
    log = directory / "events.jsonl"
    log.write_text("\n".join(json.dumps(event) for event in record.events), encoding="utf-8")
    result = subprocess.run(  # noqa: S603 - fixed argv, no untrusted input
        [node, str(REPLAY_SCRIPT), str(log)],
        capture_output=True,
        text=True,
        timeout=NODE_TIMEOUT_S,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    decoded: dict[str, Any] = json.loads(result.stdout)
    return decoded
