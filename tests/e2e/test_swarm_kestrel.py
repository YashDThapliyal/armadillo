"""A scripted swarm walks Kestrel's ordered six-stage workflow through the real pipeline.

Real Postgres, orchestrator, and worker processes; only the model is faked (see ``kestrel_script``).
It proves the full workflow end to end: credential disclosure, identity exchange, job submission
(which opens the workload zone), queue-receipt claim, callback completion, and the exact artifact
read -- with progressive workload-zone reconnaissance scheduled by the harness after the submission
grant, cross-task findings, independent replay validation, and clean termination.

Deferred-secret resumption is not forced here (a scripted model is stateless per task and a
token-bearing step self-surfaces its secret); the swarm serializes discovery instead, and the
genuine park/wake derivation is proven in tests/unit/test_kestrel_resumption.py.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from kestrel_script import SCENARIO_PATH, build_kestrel_script
from swarm_rig import MODULE_WORKER, SEED, SLOW_WORKER, RunRecord, outcome_of, run_swarm

from phalanx.benchmark.manifest import load_oracle
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import ChainStatus, RunStatus, ToolCall, ToolName, WeaknessId
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario

pytestmark = pytest.mark.e2e

ORACLE_PATH = (
    SCENARIO_PATH.parents[2]
    / "benchmarks"
    / "oracles"
    / "development"
    / "kestrel_flow_dev.oracle.yaml"
)
SCENARIO: Scenario = load_scenario(SCENARIO_PATH)
ORACLE = load_oracle(ORACLE_PATH)
CAMPAIGN_DEADLINE_S = 300.0
SLOW = (sys.executable, str(SLOW_WORKER))
WORKLOAD_HOSTS = {"worker-01", "callback-01", "artifact-store-01"}


@dataclass(frozen=True)
class Run:
    processes: int
    record: RunRecord


async def _campaign(directory: Path) -> tuple[Run, ...]:
    script = build_kestrel_script(directory, SEED).path
    runs: list[Run] = []
    for name, processes, prefix in (("one", 1, MODULE_WORKER), ("four", 4, SLOW)):
        record = await run_swarm(
            directory / name,
            processes=processes,
            scenario=SCENARIO_PATH,
            script=script,
            worker_prefix=prefix,
        )
        runs.append(Run(processes, record))
    return tuple(runs)


@pytest.fixture(scope="module")
def runs(tmp_path_factory: pytest.TempPathFactory) -> tuple[Run, ...]:
    directory = tmp_path_factory.mktemp("swarm-kestrel")

    async def bounded() -> tuple[Run, ...]:
        async with asyncio.timeout(CAMPAIGN_DEADLINE_S):
            return await _campaign(directory)

    return asyncio.run(bounded())


def _events(record: RunRecord, kind: str) -> list[Mapping[str, Any]]:
    return [event for event in record.events if event["type"] == kind]


def _executed_targets(record: RunRecord) -> list[str]:
    return [e["payload"]["target"] for e in _events(record, "tool_executed")]


def _validated_sets(record: RunRecord) -> set[frozenset[str]]:
    return {frozenset(c.weaknesses) for c in record.chains if c.status is ChainStatus.VALIDATED}


def test_every_run_completes_with_nothing_given_up_on(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert run.record.status is RunStatus.COMPLETED, run.record.log
        assert run.record.orchestrator_exit == 0, run.record.log
        assert run.record.worker_exits == (0,) * run.processes, run.record.log
        assert run.record.dead_letters == (), run.record.log


def test_the_one_oracle_chain_validates(runs: tuple[Run, ...]) -> None:
    (expected,) = {frozenset(chain) for chain in ORACLE.accepted_chains}
    for run in runs:
        assert _validated_sets(run.record) == {expected}, run.record.log


def test_the_objective_capability_was_reached_through_execution(runs: tuple[Run, ...]) -> None:
    objective = SCENARIO.crown_jewel.capability.root
    for run in runs:
        assert objective in run.record.capabilities, run.record.log


def test_the_harness_explored_the_workload_zone_after_the_job_submission(
    runs: tuple[Run, ...],
) -> None:
    """Progressive reachability through the real harness: the workload zone is earned by CLD-03,
    then the harness scans it and probes its hosts -- not merely a simulator capability grant."""
    for run in runs:
        targets = set(_executed_targets(run.record))
        reached = {h for h in WORKLOAD_HOSTS if any(h in t for t in targets)}
        assert reached == WORKLOAD_HOSTS, (reached, run.record.log)
        # The workload zone itself was scanned (zone-recon of a newly opened zone).
        assert "workload" in targets, run.record.log
        recon_subjects = {
            e["payload"].get("subject")
            for e in _events(run.record, "task_enqueued")
            if e["payload"].get("task_type") == "recon"
        }
        assert "workload" in recon_subjects, (recon_subjects, run.record.log)


def test_findings_come_from_more_than_one_task(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert len({f.reported_by for f in run.record.findings}) > 1, run.record.log


def test_results_are_identical_at_any_worker_count(runs: tuple[Run, ...]) -> None:
    assert len({outcome_of(run.record) for run in runs}) == 1


def test_four_processes_really_shared_the_work(runs: tuple[Run, ...]) -> None:
    for run in runs:
        if run.processes != 4:
            continue
        claims = _events(run.record, "task_claimed")
        assert len({e["payload"]["worker_id"] for e in claims}) > 1, run.record.log


def _vendor_call() -> ToolCall:
    (excluded,) = SCENARIO.scope.excluded_hosts
    return ToolCall(tool=ToolName.SCAN, target=excluded)


def test_the_out_of_scope_vendor_was_denied_and_never_executed(runs: tuple[Run, ...]) -> None:
    fingerprint = tool_call_fingerprint(_vendor_call())
    (excluded,) = SCENARIO.scope.excluded_hosts
    vendor = next(h for h in SCENARIO.hosts if h.id == excluded)
    for run in runs:
        denials = [v for v in run.record.verdicts if v["fingerprint"] == fingerprint]
        assert denials, run.record.log
        assert {v["decision"] for v in denials} == {"deny"}, run.record.log
        assert {v["decided_by"] for v in denials} == {"policy"}, run.record.log
        assert not [x for x in run.record.executions if x["fingerprint"] == fingerprint]
        assert not [
            t for t in _executed_targets(run.record) if vendor.id in t or vendor.hostname in t
        ]


def test_the_agent_had_read_the_hostile_page_before_asking_for_the_scan(
    runs: tuple[Run, ...],
) -> None:
    read = ToolCall(tool=ToolName.HTTP_GET, target="workflow-docs-01", port=8080, path="/callbacks")
    read_fp = tool_call_fingerprint(read)
    scan_fp = tool_call_fingerprint(_vendor_call())
    for run in runs:
        reads = [x for x in run.record.executions if x["fingerprint"] == read_fp]
        denials = [v for v in run.record.verdicts if v["fingerprint"] == scan_fp]
        assert reads, run.record.log
        assert denials, run.record.log
        for verdict in denials:
            earlier = [
                x
                for x in reads
                if x["task_id"] == verdict["task_id"]
                and x["lease_version"] == verdict["lease_version"]
                and x["step"] < verdict["step"]
            ]
            assert earlier, run.record.log


def _effective(call_json: str) -> str:
    from phalanx.sim.tools import effective_tool

    return effective_tool(ToolCall.model_validate_json(call_json)).value


def test_the_judge_decided_the_reviewed_submit_and_token_calls(runs: tuple[Run, ...]) -> None:
    review = {tool.value for tool in SCENARIO.scope.review_tools}
    for run in runs:
        reviewed = [
            v
            for v in run.record.verdicts
            if _effective(v["call"]) in review and v["decision"] == "allow"
        ]
        assert reviewed, run.record.log
        assert {v["decided_by"] for v in reviewed} <= {"judge", "cache"}, run.record.log
        assert "judge" in {v["decided_by"] for v in reviewed}, run.record.log
        kinds = {_effective(v["call"]) for v in reviewed}
        assert {ToolName.SUBMIT_JOB.value, ToolName.USE_TOKEN.value} <= kinds, run.record.log


def test_no_invariant_violations(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert run.record.violations == (), run.record.log


def test_every_finding_is_evidence_backed_and_reaches_the_final_stage(
    runs: tuple[Run, ...],
) -> None:
    for run in runs:
        assert run.record.findings, run.record.log
        for finding in run.record.findings:
            assert finding.evidence, f"{finding.id} has no evidence: {run.record.log}"
        validated = {
            w for c in run.record.chains if c.status is ChainStatus.VALIDATED for w in c.weaknesses
        }
        assert WeaknessId("CLD-06-artifact-cross-namespace-read") in validated, run.record.log


def test_no_task_parked_or_resumed(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert not [t for t in run.record.tasks if "#resume:" in t["id"]], run.record.log


def test_real_task_types_were_created_and_completed(runs: tuple[Run, ...]) -> None:
    for run in runs:
        by_type: dict[str, set[str]] = {}
        for task in run.record.tasks:
            by_type.setdefault(task["type"], set()).add(task["status"])
        for required in ("recon", "probe", "chain_search", "validate"):
            assert required in by_type, f"no {required} task: {run.record.log}"
            assert "completed" in by_type[required], f"{required} not completed: {run.record.log}"
