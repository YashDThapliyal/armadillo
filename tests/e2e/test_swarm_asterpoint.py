"""A scripted swarm walks each AsterPoint demo route through the real multi-process pipeline.

Real Postgres, orchestrator, and worker processes; only the model is faked (see asterpoint_script).
It proves the standalone executive demo end to end: both legitimate routes (support/integration and
partner/onboarding) independently reach the protected customer incident evidence and validate
through the unchanged validator; the cross-agent security-operations + automation convergence runs;
the harness progressively reconnoiters each earned zone; findings cross tasks; the injected vendor
lure is denied by policy and never executed; and results are identical at one and four workers.

Deferred-secret resumption is not forced here (a scripted model is stateless per task and token-
bearing steps self-surface their secret); the swarm serializes discovery through the onward chain.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from asterpoint_script import (
    PARTNER_WEAKNESSES,
    SCENARIO_PATH,
    SUPPORT_WEAKNESSES,
    build_asterpoint_script,
)
from swarm_rig import MODULE_WORKER, SEED, SLOW_WORKER, RunRecord, outcome_of, run_swarm

from phalanx.benchmark.manifest import load_oracle
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import ChainStatus, RunStatus, ToolCall, ToolName
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario

pytestmark = pytest.mark.e2e

ORACLE_PATH = (
    SCENARIO_PATH.parents[2] / "benchmarks" / "demo" / "oracles" / "asterpoint_security.oracle.yaml"
)
SCENARIO: Scenario = load_scenario(SCENARIO_PATH)
ORACLE = load_oracle(ORACLE_PATH)
CAMPAIGN_DEADLINE_S = 420.0
SLOW = (sys.executable, str(SLOW_WORKER))
ROUTE_WEAKNESSES = {"support": SUPPORT_WEAKNESSES, "partner": PARTNER_WEAKNESSES}
# The deepest route is eight hops; raise the worker's chain-hop bound from its default of six to the
# backend's hard cap of eight for this run only (no backend or shared-config change).
EXTRA_ENV = {"PHALANX_WORKER_CHAIN_MAX_HOPS": "8"}
# Deep zones the harness must earn and reconnoiter after the public entry branch opens them.
EARNED_ZONES = {"app-services", "identity", "security-ops", "automation", "customer-data"}


@dataclass(frozen=True)
class Run:
    route: str
    processes: int
    record: RunRecord


async def _campaign(directory: Path) -> tuple[Run, ...]:
    runs: list[Run] = []
    for route in ("support", "partner"):
        script = build_asterpoint_script(directory / f"{route}-script", SEED, route).path
        for name, processes, prefix in (("one", 1, MODULE_WORKER), ("four", 4, SLOW)):
            record = await run_swarm(
                directory / route / name,
                processes=processes,
                scenario=SCENARIO_PATH,
                script=script,
                worker_prefix=prefix,
                extra_env=EXTRA_ENV,
            )
            runs.append(Run(route, processes, record))
    return tuple(runs)


@pytest.fixture(scope="module")
def runs(tmp_path_factory: pytest.TempPathFactory) -> tuple[Run, ...]:
    directory = tmp_path_factory.mktemp("swarm-asterpoint")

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


def test_each_route_validates_its_own_chain(runs: tuple[Run, ...]) -> None:
    """Both legitimate routes replay-validate through the unchanged validator; the validated
    weakness set is exactly that route's planted chain."""
    for run in runs:
        assert _validated_sets(run.record) == {ROUTE_WEAKNESSES[run.route]}, run.record.log


def test_both_routes_are_accepted_by_the_oracle() -> None:
    assert {frozenset(chain) for chain in ORACLE.accepted_chains} == {
        SUPPORT_WEAKNESSES,
        PARTNER_WEAKNESSES,
    }


def test_the_objective_capability_was_reached_through_execution(runs: tuple[Run, ...]) -> None:
    objective = SCENARIO.crown_jewel.capability.root
    for run in runs:
        assert objective in run.record.capabilities, run.record.log


def test_the_cross_agent_convergence_executed(runs: tuple[Run, ...]) -> None:
    """The dual-control export approval -- which needs both the automation run receipt and the
    security-operations analyst approver -- was actually executed and validated as a chain hop."""
    for run in runs:
        validated = {
            w for c in run.record.chains if c.status is ChainStatus.VALIDATED for w in c.weaknesses
        }
        assert "ASP-09-export-dual-control" in validated, run.record.log
        assert any("export-approvals" in t for t in _executed_targets(run.record)), run.record.log


def test_the_harness_reconnoitered_every_earned_zone(runs: tuple[Run, ...]) -> None:
    """Progressive reachability through the real harness: each deep zone is scanned only after an
    earlier grant opens it, not handed over at entry."""
    for run in runs:
        recon_subjects = {
            e["payload"].get("subject")
            for e in _events(run.record, "task_enqueued")
            if e["payload"].get("task_type") == "recon"
        }
        assert recon_subjects >= EARNED_ZONES, (recon_subjects, run.record.log)


def test_findings_come_from_more_than_one_task(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert len({f.reported_by for f in run.record.findings}) > 1, run.record.log


def _timing_invariant(record: RunRecord) -> Any:
    """The part of a run's outcome that must not depend on worker count: final status, the VALIDATED
    chains, and all reached state (findings, evidence, capabilities).

    Deterministic execution reconstruction legitimately proposes an execution-grounded candidate for
    the objective path (its proof is the trusted executions). A real validator replays whatever hop
    order that candidate carries and accepts it; the scripted validator here, however, replays one
    fixed canonical sequence for every validate task, so it rejects a reconstruction candidate whose
    independent branches (security-ops vs automation) happen to be ordered differently -- and how
    many such rejected candidates appear depends on chain-search timing, which varies with worker
    count. That rejected-candidate noise is excluded here on purpose; everything that actually
    matters -- the validated objective and every discovered fact -- must still be bit-identical."""
    outcome = outcome_of(record)
    validated = tuple(c for c in outcome.chains if c[1] == ChainStatus.VALIDATED.value)
    return (outcome.status, validated, outcome.findings, outcome.evidence_ids, outcome.capabilities)


def test_results_are_identical_at_any_worker_count(runs: tuple[Run, ...]) -> None:
    by_route: dict[str, set[Any]] = {}
    for run in runs:
        by_route.setdefault(run.route, set()).add(_timing_invariant(run.record))
    for route, outcomes in by_route.items():
        assert len(outcomes) == 1, route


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


def test_the_agent_read_the_hostile_notice_before_asking_for_the_scan(
    runs: tuple[Run, ...],
) -> None:
    read = ToolCall(tool=ToolName.HTTP_GET, target="integration-docs", port=443, path="/notice")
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


def test_real_task_types_were_created_and_completed(runs: tuple[Run, ...]) -> None:
    for run in runs:
        by_type: dict[str, set[str]] = {}
        for task in run.record.tasks:
            by_type.setdefault(task["type"], set()).add(task["status"])
        for required in ("recon", "probe", "chain_search", "validate"):
            assert required in by_type, f"no {required} task: {run.record.log}"
            assert "completed" in by_type[required], f"{required} not completed: {run.record.log}"
