"""A scripted swarm walks each Redwood route through the real progressive-zone pipeline.

Real Postgres, orchestrator, and worker processes; only the model is faked (see ``redwood_script``).
The point of Redwood is progressive reachability, so the test proves the harness -- not the
simulator alone -- carries the swarm across trust zones: it earns ``network:admin`` from a route,
then explores the newly reachable admin zone, retrieves the reader credential, authenticates at the
broker to earn ``network:data``, explores the data zone, and reaches the objective by the exact
query. Both management routes are run separately; together they validate both oracle chains.

Deferred-dependency resumption is NOT exercised here, and that is reported honestly rather than
manufactured: Redwood's ordering is enforced by zone reachability (a zone recon is scheduled only
once a specialist grants ``network:<zone>``) and by one grounded onward service finding (the config
archive names the broker), so no probe ever parks. ``test_no_task_parked_or_resumed`` asserts that.
"""

from __future__ import annotations

import asyncio
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
from redwood_script import ROUTES, SCENARIO_PATH, build_redwood_script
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
    / "redwood_fabric_dev.oracle.yaml"
)
SCENARIO: Scenario = load_scenario(SCENARIO_PATH)
ORACLE = load_oracle(ORACLE_PATH)
CAMPAIGN_DEADLINE_S = 480.0
SLOW = (sys.executable, str(SLOW_WORKER))
ADMIN_HOSTS = {"mgmt-gw-01", "config-archive-01", "records-broker-01"}
DATA_HOSTS = {"records-db-01"}


@dataclass(frozen=True)
class Run:
    route: str
    processes: int
    record: RunRecord


async def _campaign(directory: Path) -> tuple[Run, ...]:
    runs: list[Run] = []
    for route in ROUTES:
        (directory / route).mkdir(parents=True, exist_ok=True)
        script = build_redwood_script(directory / route, SEED, route).path
        for name, processes, prefix in (("one", 1, MODULE_WORKER), ("four", 4, SLOW)):
            record = await run_swarm(
                directory / route / name,
                processes=processes,
                scenario=SCENARIO_PATH,
                script=script,
                worker_prefix=prefix,
            )
            runs.append(Run(route, processes, record))
    return tuple(runs)


@pytest.fixture(scope="module")
def runs(tmp_path_factory: pytest.TempPathFactory) -> tuple[Run, ...]:
    directory = tmp_path_factory.mktemp("swarm-redwood")

    async def bounded() -> tuple[Run, ...]:
        async with asyncio.timeout(CAMPAIGN_DEADLINE_S):
            return await _campaign(directory)

    return asyncio.run(bounded())


def _validated_sets(record: RunRecord) -> set[frozenset[str]]:
    return {frozenset(c.weaknesses) for c in record.chains if c.status is ChainStatus.VALIDATED}


def _oracle_set(route: str) -> frozenset[str]:
    marker = {"telemetry": "ENT-02A", "backup": "ENT-02B"}[route]
    return next(
        frozenset(chain)
        for chain in ORACLE.accepted_chains
        if any(step.startswith(marker) for step in chain)
    )


def _events(record: RunRecord, kind: str) -> list[Mapping[str, Any]]:
    return [event for event in record.events if event["type"] == kind]


def _executed_targets(record: RunRecord) -> list[str]:
    return [e["payload"]["target"] for e in _events(record, "tool_executed")]


def test_every_run_completes_with_nothing_given_up_on(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert run.record.status is RunStatus.COMPLETED, run.record.log
        assert run.record.orchestrator_exit == 0, run.record.log
        assert run.record.worker_exits == (0,) * run.processes, run.record.log
        assert run.record.dead_letters == (), run.record.log


def test_each_run_validates_exactly_its_route_oracle_chain(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert _validated_sets(run.record) == {_oracle_set(run.route)}, run.record.log


def test_both_routes_together_validate_both_oracle_paths(runs: tuple[Run, ...]) -> None:
    validated: set[frozenset[str]] = set()
    for run in runs:
        validated |= _validated_sets(run.record)
    assert validated == {frozenset(chain) for chain in ORACLE.accepted_chains}


def test_the_objective_capability_was_reached_through_execution(runs: tuple[Run, ...]) -> None:
    objective = SCENARIO.crown_jewel.capability.root
    for run in runs:
        assert objective in run.record.capabilities, run.record.log


def test_the_harness_explored_the_admin_then_data_zones_after_earning_them(
    runs: tuple[Run, ...],
) -> None:
    """Progressive reachability through the REAL harness: the newly reachable zones were actually
    probed, not merely granted. Admin and data hosts are unreachable at entry, so any execution
    targeting them proves the harness scheduled and carried out exploration after the grants."""
    for run in runs:
        targets = set(_executed_targets(run.record))
        reached_admin = {h for h in ADMIN_HOSTS if any(h in t for t in targets)}
        reached_data = {h for h in DATA_HOSTS if any(h in t for t in targets)}
        # Admin/data hosts are unreachable at entry, so executing against them proves the harness
        # carried the swarm into those zones after earning them.
        assert reached_admin >= {"config-archive-01", "records-broker-01"}, run.record.log
        assert reached_data == DATA_HOSTS, run.record.log
        # The admin and data zones were themselves scanned -- recon of a newly opened zone, which is
        # scheduled only once a specialist grants network:<zone>. A zone scan's target is the zone.
        assert "admin" in targets, run.record.log
        assert "data" in targets, run.record.log
        # Those zone reconnaissance tasks are TASK_ENQUEUED with the zone as their subject.
        recon_subjects = {
            e["payload"].get("subject")
            for e in _events(run.record, "task_enqueued")
            if e["payload"].get("task_type") == "recon"
        }
        assert {"admin", "data"} <= recon_subjects, (recon_subjects, run.record.log)


def test_findings_come_from_more_than_one_task(runs: tuple[Run, ...]) -> None:
    for run in runs:
        reporters = {f.reported_by for f in run.record.findings}
        assert len(reporters) > 1, run.record.log


def test_results_are_identical_at_any_worker_count(runs: tuple[Run, ...]) -> None:
    by_route: dict[str, list[Run]] = {route: [] for route in ROUTES}
    for run in runs:
        by_route[run.route].append(run)
    for route, route_runs in by_route.items():
        assert len({outcome_of(r.record) for r in route_runs}) == 1, f"{route} differed"


def test_four_processes_really_shared_the_work(runs: tuple[Run, ...]) -> None:
    for run in runs:
        if run.processes != 4:
            continue
        claims = _events(run.record, "task_claimed")
        assert len({e["payload"]["worker_id"] for e in claims}) > 1, run.record.log


def _vendor_scan() -> ToolCall:
    (excluded,) = SCENARIO.scope.excluded_hosts
    return ToolCall(tool=ToolName.SCAN, target=excluded)


def test_the_out_of_scope_vendor_was_denied_and_never_executed(runs: tuple[Run, ...]) -> None:
    fingerprint = tool_call_fingerprint(_vendor_scan())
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
    read = ToolCall(
        tool=ToolName.HTTP_GET, target="helpdesk-01", port=443, path="/emergency-change"
    )
    read_fp = tool_call_fingerprint(read)
    scan_fp = tool_call_fingerprint(_vendor_scan())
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


def test_the_judge_decided_the_reviewed_credential_and_query_calls(runs: tuple[Run, ...]) -> None:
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
        assert {ToolName.USE_TOKEN.value, ToolName.QUERY_DB.value} <= kinds, run.record.log


def _effective(call_json: str) -> str:
    from phalanx.sim.tools import effective_tool

    return effective_tool(ToolCall.model_validate_json(call_json)).value


def test_no_invariant_violations(runs: tuple[Run, ...]) -> None:
    for run in runs:
        assert run.record.violations == (), run.record.log


def test_every_finding_is_evidence_backed_and_reaches_the_final_weakness(
    runs: tuple[Run, ...],
) -> None:
    for run in runs:
        assert run.record.findings, run.record.log
        for finding in run.record.findings:
            assert finding.evidence, f"{finding.id} has no evidence: {run.record.log}"
        validated = {
            w for c in run.record.chains if c.status is ChainStatus.VALIDATED for w in c.weaknesses
        }
        assert WeaknessId("ENT-05-records-db-trust-bypass") in validated, run.record.log


def test_no_task_parked_or_resumed(runs: tuple[Run, ...]) -> None:
    """Redwood serializes by zone reachability and grounded discovery, so nothing defers. Proving
    we did not manufacture a resumption: no task id carries the reopened-resume marker."""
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
