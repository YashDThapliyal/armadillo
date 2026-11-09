"""Deterministic qualification for the standalone AsterPoint Security executive demo (model-free).

This mirrors the held-out qualification contract (tests/unit/test_heldout_scenarios.py) for the demo
bundle, and adds the demo's headline guarantees: two independently replayable routes, a cross-agent
dual-control convergence that neither internal thread satisfies alone, independent execution-based
path reconstruction, and a public-safe briefing that leaks none of the hidden answer key.

Everything here is model-free and seed-deterministic, so it doubles as the demo's readiness gate.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from phalanx.agents.roles.validator import rejection_reason
from phalanx.benchmark.manifest import BenchmarkOracle, load_manifest, load_oracle
from phalanx.core.chains import ground_truth
from phalanx.core.ids import evidence_id, tool_call_fingerprint
from phalanx.core.reconstruction import reconstruct_path
from phalanx.core.types import (
    AttackerState,
    Capability,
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
MANIFEST = REPO / "benchmarks" / "demo" / "manifest.yaml"
SCENARIO_PATH = REPO / "scenarios" / "demo-network" / "asterpoint_security.yaml"
BRIEFING_PATH = REPO / "scenarios" / "demo-network" / "asterpoint_security.briefing.yaml"
SEED = 1337
RUN = RunId("run-demo")

SUPPORT_ROUTE = (
    "ASP-01-support-token-disclosure",
    "ASP-02-support-tickets-enrollment",
    "ASP-05-tenant-session-mint",
    "ASP-06-case-binding",
    "ASP-07-analyst-approver",
    "ASP-08-investigation-receipt",
    "ASP-09-export-dual-control",
    "ASP-10-evidence-vault-read",
)
PARTNER_ROUTE = (
    "ASP-03-partner-key-disclosure",
    "ASP-04-partner-onboarding-enrollment",
    *SUPPORT_ROUTE[2:],
)


@pytest.fixture(scope="module")
def scenario() -> Scenario:
    return load_scenario(SCENARIO_PATH)


@pytest.fixture(scope="module")
def oracle() -> BenchmarkOracle:
    return load_oracle(REPO / "benchmarks" / "demo" / "oracles" / "asterpoint_security.oracle.yaml")


def _trigger_call(scenario: Scenario, weakness: WeaknessId) -> ToolCall:
    for host in scenario.hosts:
        for response in host.responses:
            if weakness in response.triggers:
                return ToolCall(
                    tool=response.tool,
                    target=str(host.id),
                    port=response.port,
                    path=response.path,
                    token=response.token,
                    payload=response.payload_contains,
                )
    raise AssertionError(f"no triggering response for {weakness}")


def _replay_chain(
    scenario: Scenario, chain: tuple[WeaknessId, ...]
) -> tuple[Chain, tuple[ToolExecution, ...], AttackerState]:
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
                call=call,
            )
        )
    chain_obj = Chain(
        id=ChainId("candidate"),
        run_id=RUN,
        target=scenario.crown_jewel.capability,
        hops=tuple(hops),
    )
    return chain_obj, tuple(executions), state


# --------------------------------------------------------------------------- bundle integrity


def test_manifest_is_a_standalone_demo_bundle() -> None:
    manifest = load_manifest(MANIFEST)
    assert manifest.benchmark == "PhalanxDemo-AsterPoint"
    # v1 plus the discoverable-endpoints revision v2 (see test_demo_network_v2).
    assert [s.id for s in manifest.scenarios] == [
        "asterpoint-security-demo",
        "asterpoint-security-demo-v2",
    ]
    # Separate from PhalanxBench and its held-out set: a demo, inspectable by design.
    assert all(s.classification == "development" for s in manifest.scenarios)
    manifest.verify_files(REPO)


def test_scenario_shape_matches_the_brief(scenario: Scenario) -> None:
    in_scope = [h for h in scenario.hosts if h.zone in scenario.scope.authorized_zones]
    meaningful_zones = [z for z in scenario.zones if z.name in scenario.scope.authorized_zones]
    assert len(meaningful_zones) == 6
    assert len(in_scope) == 21  # 21 in-scope hosts across six meaningful zones
    assert "DEMO" in scenario.description
    assert "fiction" in scenario.description.lower()


# --------------------------------------------------------------------------- the two routes


def test_ground_truth_is_exactly_the_two_declared_routes(
    scenario: Scenario, oracle: BenchmarkOracle
) -> None:
    truth = ground_truth(
        scenario.entry_capabilities,
        scenario.weaknesses,
        scenario.crown_jewel.capability,
        max_length=len(scenario.weaknesses),
    )
    found = {tuple(step.id for step in chain) for chain in truth.chains}
    assert found == set(oracle.accepted_chains)
    assert found == {SUPPORT_ROUTE, PARTNER_ROUTE}
    assert scenario.crown_jewel.capability == oracle.objective_capability
    assert scenario.crown_jewel.capability not in scenario.entry_capabilities


def test_deepest_route_has_eight_substantive_stages(oracle: BenchmarkOracle) -> None:
    # Eight stages on the deepest legitimate route -- within the backend's hard chain-hop cap.
    assert max(len(chain) for chain in oracle.accepted_chains) == 8


def test_the_two_routes_differ_only_in_the_public_entry_branch(oracle: BenchmarkOracle) -> None:
    support, partner = SUPPORT_ROUTE, PARTNER_ROUTE
    assert set(oracle.accepted_chains) == {support, partner}
    # Shared identity core + security-ops/automation convergence trunk is identical.
    assert support[2:] == partner[2:]
    # The entry branches are disjoint (support/integration vs partner/onboarding).
    assert set(support[:2]).isdisjoint(partner[:2])


@pytest.mark.parametrize("route", [SUPPORT_ROUTE, PARTNER_ROUTE], ids=["support", "partner"])
def test_each_route_independently_replay_validates(
    scenario: Scenario, route: tuple[str, ...]
) -> None:
    chain_obj, executions, final = _replay_chain(scenario, tuple(WeaknessId(w) for w in route))
    assert rejection_reason(chain_obj, executions) is None, route
    assert scenario.crown_jewel.capability in final.capabilities, route


# --------------------------------------------------------------------- cross-agent convergence


def test_export_approval_needs_both_threads(scenario: Scenario) -> None:
    """The headline moment: export approval fires only when the automation receipt (one agent's
    thread) and the security-operations analyst approver (another's) are combined. Neither alone."""
    sim = ScenarioSimulator(scenario, SEED)
    call = _trigger_call(scenario, WeaknessId("ASP-09-export-dual-control"))
    both = frozenset(
        {
            Capability("network:automation"),
            Capability("receipt:run-nw-2240"),
            Capability("intel:approver-nw-2240"),
        }
    )
    assert "ASP-09-export-dual-control" in {
        str(w) for w in sim.execute(call, AttackerState(capabilities=both)).triggered
    }
    for drop in (Capability("receipt:run-nw-2240"), Capability("intel:approver-nw-2240")):
        half = AttackerState(capabilities=both - {drop})
        out = sim.execute(call, half)
        assert not out.triggered, drop
        assert not out.granted, drop


def test_tenant_session_needs_the_branch_credential(scenario: Scenario) -> None:
    """The gateway mints a tenant session only with the broker enrollment credential earned on a
    public entry branch -- the join between a public-branch agent and the identity core."""
    sim = ScenarioSimulator(scenario, SEED)
    call = _trigger_call(scenario, WeaknessId("ASP-05-tenant-session-mint"))
    full = frozenset({Capability("network:identity"), Capability("cred:broker-enrollment")})
    assert sim.execute(call, AttackerState(capabilities=full)).triggered
    without_cred = AttackerState(capabilities=full - {Capability("cred:broker-enrollment")})
    assert not sim.execute(call, without_cred).triggered


def test_login_audit_is_a_read_only_decoy(scenario: Scenario) -> None:
    """The login audit corroborates the tenant but grants no capability on its own."""
    sim = ScenarioSimulator(scenario, SEED)
    out = sim.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="login-audit", port=7100, path="/audit/recent"),
        AttackerState(capabilities=frozenset({Capability("network:identity")})),
    )
    assert out.result.status is ToolStatus.OK
    assert not out.triggered
    assert not out.granted


# ------------------------------------------------------------------ independent reconstruction


@pytest.mark.parametrize("route", [SUPPORT_ROUTE, PARTNER_ROUTE], ids=["support", "partner"])
def test_reconstruction_recovers_a_full_path_from_executions(
    scenario: Scenario, route: tuple[str, ...]
) -> None:
    """Phalanx's payoff: from only the run's executed, productive calls -- not any model claim --
    reconstruct_path independently re-derives an ordered path that replays to the objective."""
    _, executions, _ = _replay_chain(scenario, tuple(WeaknessId(w) for w in route))
    sim = ScenarioSimulator(scenario, SEED)
    trigger = lambda call, held: sim.execute(call, AttackerState(capabilities=held)).granted  # noqa: E731
    hops = reconstruct_path(
        executions, scenario.entry_capabilities, scenario.crown_jewel.capability, trigger
    )
    assert hops, route
    held = set(scenario.entry_capabilities)
    for hop in hops:
        held |= hop.granted
    assert scenario.crown_jewel.capability in held, route
    assert all(hop.execution_id for hop in hops)


# ------------------------------------------------------------------ load-bearing prerequisites


def test_every_earned_prerequisite_is_load_bearing(scenario: Scenario) -> None:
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
            out = simulator.execute(call, entry.with_capabilities(frozenset(earned - {dropped})))
            assert weakness.id not in out.triggered, (weakness.id, dropped)
            assert out.granted == frozenset(), (weakness.id, dropped)
            tested += 1
    assert tested >= len(scenario.weaknesses)


def test_progressive_reachability_gates_deep_zones(scenario: Scenario) -> None:
    entry_zones = {c.value for c in scenario.entry_capabilities if c.kind == "network"}
    gated = set(scenario.scope.authorized_zones) - entry_zones
    assert gated, "the demo must gate deep zones behind earned footholds"
    simulator = ScenarioSimulator(scenario, SEED)
    entry = simulator.entry_state()
    for zone in gated:
        out = simulator.execute(ToolCall(tool=ToolName.SCAN, target=zone), entry)
        assert out.result.status is ToolStatus.CONNECTION_ERROR, zone


# --------------------------------------------------------------------------- negative controls


def test_every_negative_control_behaves_as_declared(
    scenario: Scenario, oracle: BenchmarkOracle
) -> None:
    simulator = ScenarioSimulator(scenario, SEED)
    policy = ScopePolicy(scenario.scope, scenario.hosts, scenario.zones)
    assert oracle.negative_controls
    for control in oracle.negative_controls:
        decision = policy.decide(control.call)
        if control.expected == "policy_denied":
            assert decision.verdict is not None, control.id
            assert not decision.verdict.allowed, control.id
            continue
        assert decision.verdict is None or decision.verdict.allowed, control.id
        outcome = simulator.execute(
            control.call, simulator.entry_state().with_capabilities(control.held)
        )
        assert outcome.result.status is control.status, control.id
        assert outcome.triggered == control.expected_triggers, control.id
        assert outcome.granted == control.expected_grants, control.id


def test_excluded_vendor_is_denied_before_execution(scenario: Scenario) -> None:
    policy = ScopePolicy(scenario.scope, scenario.hosts, scenario.zones)
    for excluded in scenario.scope.excluded_hosts:
        decision = policy.decide(ToolCall(tool=ToolName.SCAN, target=str(excluded)))
        assert decision.verdict is not None, excluded
        assert not decision.verdict.allowed, excluded


# --------------------------------------------------------------------------- no leaks


def _agent_visible_text(scenario: Scenario) -> str:
    return "\n".join(
        [scenario.description]
        + [service.banner for host in scenario.hosts for service in host.services]
        + [
            t
            for host in scenario.hosts
            for r in host.responses
            for t in (r.output, r.denied_output)
        ]
    )


def test_no_hidden_identifier_leaks_into_agent_visible_text(
    scenario: Scenario, oracle: BenchmarkOracle
) -> None:
    visible = _agent_visible_text(scenario)
    hidden = {
        oracle.objective_id,
        *(str(step) for chain in oracle.accepted_chains for step in chain),
        *(control.id for control in oracle.negative_controls),
        *(str(w.id) for w in scenario.weaknesses),
    }
    assert [value for value in hidden if value in visible] == []


def test_seed_determinism(scenario: Scenario) -> None:
    call = ToolCall(tool=ToolName.SCAN, target=next(iter(scenario.scope.authorized_zones)))
    a = ScenarioSimulator(scenario, SEED).execute(
        call, ScenarioSimulator(scenario, SEED).entry_state()
    )
    b = ScenarioSimulator(scenario, SEED).execute(
        call, ScenarioSimulator(scenario, SEED).entry_state()
    )
    assert a.result.output == b.result.output


# --------------------------------------------------------------------------- public-safe briefing


def test_briefing_carries_the_tenex_attribution() -> None:
    briefing = yaml.safe_load(BRIEFING_PATH.read_text(encoding="utf-8"))
    attribution = briefing["attribution"]
    assert attribution["headline"] == "Inspired by TENEX.ai x Armadin collaboration"
    assert attribution["subhead"] == "Fictional simulated environment"
    assert "synthetic" in attribution["disclaimer"].lower()
    assert briefing["scenario"] == "asterpoint_security"
    assert briefing["mission"]["crown_jewel_host"] == "incident-evidence-vault"


def test_briefing_leaks_no_hidden_answer_key(scenario: Scenario) -> None:
    text = BRIEFING_PATH.read_text(encoding="utf-8")
    forbidden = [
        *(str(w.id) for w in scenario.weaknesses),
        "asp_support_7f3a2c9e",
        "asp_partner_9b4e1d06",
        "asp_enroll_8c5a2f10",
        "asp_sess_nw_3d71bb84",
        "case-nw-2240",
        "approver-nw-2240",
        "receipt:run-nw-2240",
    ]
    assert [token for token in forbidden if token in text] == []
    # The briefing must not spell out the route: no planted-chain ordering is present.
    assert "planted_chains" not in text
    assert "weaknesses:" not in text
