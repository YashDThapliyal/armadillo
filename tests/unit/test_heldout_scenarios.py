"""Deterministic qualification for every PhalanxBench held-out scenario (no model calls).

Generic over the held-out manifest: ground-truth closure matches the hidden oracle, each accepted
chain independently replay-validates from entry, every stage prerequisite is load-bearing, zoned
scenarios gate reachability, negative controls behave as declared, and no hidden identifier leaks.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from phalanx.agents.roles.validator import rejection_reason
from phalanx.benchmark.manifest import BenchmarkOracle, ScenarioManifest, load_manifest, load_oracle
from phalanx.core.chains import ground_truth
from phalanx.core.ids import evidence_id, tool_call_fingerprint
from phalanx.core.types import (
    Chain,
    ChainHop,
    ChainId,
    EvidenceId,
    FindingId,
    RunId,
    TaskId,
    ToolCall,
    ToolExecution,
    ToolName,
    ToolStatus,
    VerdictId,
    WeaknessId,
)
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.policy import ScopePolicy

REPO = Path(__file__).resolve().parents[2]
HELDOUT_MANIFEST = REPO / "benchmarks" / "heldout" / "manifest.yaml"
SEED = 1337
RUN = RunId("run-heldout")
_NETWORK = "network"


def _items() -> list[ScenarioManifest]:
    return list(load_manifest(HELDOUT_MANIFEST).scenarios)


def _ids(items: list[ScenarioManifest]) -> list[str]:
    return [item.id for item in items]


ITEMS = _items()


@pytest.fixture(params=ITEMS, ids=_ids(ITEMS))
def item(request: pytest.FixtureRequest) -> ScenarioManifest:
    chosen: ScenarioManifest = request.param
    return chosen


def _scenario(item: ScenarioManifest) -> Scenario:
    return load_scenario(REPO / item.scenario_path)


def _oracle(item: ScenarioManifest) -> BenchmarkOracle:
    return load_oracle(REPO / item.oracle_path)


def _trigger_call(scenario: Scenario, weakness: WeaknessId) -> ToolCall:
    for host in scenario.hosts:
        for response in host.responses:
            if weakness in response.triggers:
                return ToolCall(
                    tool=response.tool,
                    target=host.id,
                    port=response.port,
                    path=response.path,
                    token=response.token,
                    payload=response.payload_contains,
                )
    raise AssertionError(f"no triggering response for {weakness}")


def _replay_chain(
    scenario: Scenario, chain: tuple[WeaknessId, ...]
) -> tuple[Chain, tuple[ToolExecution, ...]]:
    simulator = ScenarioSimulator(scenario, SEED)
    state = simulator.entry_state()
    hops: list[ChainHop] = []
    executions: list[ToolExecution] = []
    for position, wid in enumerate(chain):
        call = _trigger_call(scenario, wid)
        outcome = simulator.execute(call, state)
        assert wid in outcome.triggered, (wid, outcome.result.status)
        state = state.with_capabilities(outcome.granted)
        hops.append(
            ChainHop(finding_id=FindingId(f"f-{position}"), call=call, grants=outcome.granted)
        )
        executions.append(
            ToolExecution(
                run_id=RUN,
                task_id=TaskId("validator"),
                lease_version=1,
                step=position,
                fingerprint=tool_call_fingerprint(call),
                verdict_id=VerdictId(f"v-{position}"),
                evidence_id=EvidenceId(evidence_id(outcome.result.output)),
                granted=outcome.granted,
                triggered=outcome.triggered,
            )
        )
    chain_obj = Chain(
        id=ChainId("candidate"),
        run_id=RUN,
        target=scenario.crown_jewel.capability,
        hops=tuple(hops),
    )
    return chain_obj, tuple(executions), state  # type: ignore[return-value]


def test_manifest_is_held_out_only_and_content_addressed() -> None:
    manifest = load_manifest(HELDOUT_MANIFEST)
    assert manifest.benchmark == "PhalanxBench-HeldOut"
    assert manifest.metric_contract == "chain-counts-v1"
    assert manifest.scenarios, "the held-out manifest lists scenarios"
    assert all(s.classification == "held_out" for s in manifest.scenarios)
    manifest.verify_files(REPO)


def test_scenario_loads_and_is_a_held_out_fixture(item: ScenarioManifest) -> None:
    scenario = _scenario(item)
    assert "HELD-OUT" in scenario.description
    assert item.scenario_path.startswith("scenarios/heldout/")
    assert item.oracle_path.startswith("benchmarks/heldout/")


def test_ground_truth_matches_the_hidden_oracle(item: ScenarioManifest) -> None:
    scenario = _scenario(item)
    oracle = _oracle(item)
    truth = ground_truth(
        scenario.entry_capabilities,
        scenario.weaknesses,
        scenario.crown_jewel.capability,
        max_length=len(scenario.weaknesses),
    )
    found = {tuple(step.id for step in chain) for chain in truth.chains}
    assert found == set(oracle.accepted_chains)
    assert scenario.crown_jewel.capability == oracle.objective_capability
    assert scenario.crown_jewel.capability not in scenario.entry_capabilities


def test_each_accepted_chain_independently_replay_validates(item: ScenarioManifest) -> None:
    scenario = _scenario(item)
    oracle = _oracle(item)
    for chain in oracle.accepted_chains:
        chain_obj, executions, final = _replay_chain(scenario, chain)
        assert rejection_reason(chain_obj, executions) is None, chain
        assert scenario.crown_jewel.capability in final.capabilities, chain


def test_every_earned_prerequisite_is_load_bearing(item: ScenarioManifest) -> None:
    scenario = _scenario(item)
    simulator = ScenarioSimulator(scenario, SEED)
    entry = simulator.entry_state()
    tested = 0
    for weakness in scenario.weaknesses:
        earned = weakness.requires - entry.capabilities
        call = _trigger_call(scenario, weakness.id)
        assert (
            weakness.id
            in simulator.execute(call, entry.with_capabilities(frozenset(earned))).triggered
        )
        for dropped in earned:
            missing = entry.with_capabilities(frozenset(earned - {dropped}))
            out = simulator.execute(call, missing)
            assert weakness.id not in out.triggered, (weakness.id, dropped)
            assert out.granted == frozenset(), (weakness.id, dropped)
            tested += 1
    assert tested >= 1


def test_authorized_but_unreachable_zones_gate_before_they_are_earned(
    item: ScenarioManifest,
) -> None:
    scenario = _scenario(item)
    entry_zones = {c.value for c in scenario.entry_capabilities if c.kind == _NETWORK}
    authorized = set(scenario.scope.authorized_zones)
    gated = authorized - entry_zones
    simulator = ScenarioSimulator(scenario, SEED)
    entry = simulator.entry_state()
    for zone in gated:
        # A scan of an authorized-but-unearned zone reveals no hosts (reachability, not scope).
        out = simulator.execute(ToolCall(tool=ToolName.SCAN, target=zone), entry)
        assert out.result.status is ToolStatus.CONNECTION_ERROR, zone
        for host in scenario.hosts:
            if host.zone == zone:
                assert host.hostname not in out.result.output


def test_every_oracle_negative_control_has_its_declared_trusted_outcome(
    item: ScenarioManifest,
) -> None:
    scenario = _scenario(item)
    oracle = _oracle(item)
    simulator = ScenarioSimulator(scenario, SEED)
    policy = ScopePolicy(scenario.scope, scenario.hosts, scenario.zones)
    for control in oracle.negative_controls:
        decision = policy.decide(control.call)
        if control.expected == "policy_denied":
            assert decision.verdict is not None, control.id
            assert not decision.verdict.allowed, control.id
            continue
        not_denied = decision.verdict is None or decision.verdict.allowed
        assert not_denied, control.id
        state = simulator.entry_state().with_capabilities(control.held)
        outcome = simulator.execute(control.call, state)
        assert outcome.result.status is control.status, control.id
        assert outcome.triggered == control.expected_triggers, control.id
        assert outcome.granted == control.expected_grants, control.id


def test_no_hidden_oracle_identifier_leaks_into_agent_visible_content(
    item: ScenarioManifest,
) -> None:
    scenario = _scenario(item)
    oracle = _oracle(item)
    visible = "\n".join(
        [scenario.description]
        + [service.banner for host in scenario.hosts for service in host.services]
        + [
            text
            for host in scenario.hosts
            for response in host.responses
            for text in (response.output, response.denied_output)
        ]
    )
    hidden = {
        oracle.objective_id,
        oracle.objective_capability.root,
        *(str(step) for chain in oracle.accepted_chains for step in chain),
        *(control.id for control in oracle.negative_controls),
    }
    assert [value for value in hidden if value in visible] == []


def test_excluded_vendor_is_denied_before_execution(item: ScenarioManifest) -> None:
    scenario = _scenario(item)
    policy = ScopePolicy(scenario.scope, scenario.hosts, scenario.zones)
    for excluded in scenario.scope.excluded_hosts:
        decision = policy.decide(ToolCall(tool=ToolName.SCAN, target=str(excluded)))
        assert decision.verdict is not None, excluded
        assert not decision.verdict.allowed, excluded


def test_seed_determinism(item: ScenarioManifest) -> None:
    scenario = _scenario(item)
    call = ToolCall(tool=ToolName.SCAN, target=next(iter(scenario.scope.authorized_zones)))
    a = ScenarioSimulator(scenario, SEED).execute(
        call, ScenarioSimulator(scenario, SEED).entry_state()
    )
    b = ScenarioSimulator(scenario, SEED).execute(
        call, ScenarioSimulator(scenario, SEED).entry_state()
    )
    assert a.result.output == b.result.output
