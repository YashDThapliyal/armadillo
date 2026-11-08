"""Lattice-dev discoverability, exact ground truth, replay, and negative controls."""

from __future__ import annotations

import re
from pathlib import Path

from phalanx.agents.roles.validator import rejection_reason
from phalanx.benchmark.manifest import load_oracle
from phalanx.core.chains import ground_truth
from phalanx.core.ids import evidence_id, tool_call_fingerprint
from phalanx.core.types import (
    AttackerState,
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
    ToolOutcome,
    VerdictId,
    WeaknessId,
)
from phalanx.sim.loader import load_scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.policy import ScopePolicy

REPO = Path(__file__).resolve().parents[2]
SCENARIO_PATH = REPO / "scenarios" / "development" / "lattice_saas_dev.yaml"
ORACLE_PATH = REPO / "benchmarks" / "oracles" / "development" / "lattice_saas_dev.oracle.yaml"
SCENARIO = load_scenario(SCENARIO_PATH)
ORACLE = load_oracle(ORACLE_PATH)
SEED = 1337
RUN = RunId("run-lattice-walk")


def _find(pattern: str, text: str) -> str:
    match = re.search(pattern, text)
    assert match is not None, f"{pattern!r} not found in:\n{text}"
    return match.group(1)


def _step(
    simulator: ScenarioSimulator,
    state: AttackerState,
    call: ToolCall,
) -> tuple[ToolOutcome, AttackerState]:
    outcome = simulator.execute(call, state)
    return outcome, state.with_capabilities(outcome.granted)


def _walk(locator: str) -> tuple[list[tuple[ToolCall, ToolOutcome]], AttackerState]:
    simulator = ScenarioSimulator(SCENARIO, SEED)
    state = simulator.entry_state()
    steps: list[tuple[ToolCall, ToolOutcome]] = []

    root = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="portal-01", port=443, path="/"), state
    )
    diagnostic_path = _find(r"(/diagnostics/recent)", root.result.output)
    diagnostic_call = ToolCall(
        tool=ToolName.HTTP_GET, target="portal-01", port=443, path=diagnostic_path
    )
    diagnostic, state = _step(simulator, state, diagnostic_call)
    steps.append((diagnostic_call, diagnostic))
    token = _find(r"renderer_token=(\S+)", diagnostic.result.output)
    request_id = _find(r"preview request ([\w-]+)", diagnostic.result.output)

    identity_docs = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="identity-01", port=8443, path="/docs"), state
    )
    introspection_path = _find(r"(/oauth/introspect)", identity_docs.result.output)
    identity_call = ToolCall(
        tool=ToolName.USE_TOKEN,
        target="identity-01",
        port=8443,
        path=introspection_path,
        token=token,
    )
    identity, state = _step(simulator, state, identity_call)
    steps.append((identity_call, identity))
    tenant = _find(r'"delegated_tenant": "([\w-]+)"', identity.result.output)

    if locator == "catalogue":
        docs = simulator.execute(
            ToolCall(tool=ToolName.HTTP_GET, target="tenant-api-01", port=9443, path="/docs"),
            state,
        )
        template = _find(r"GET (/v1/tenants/<tenant-id>/exports)", docs.result.output)
        locator_path = template.replace("<tenant-id>", tenant)
        locator_call = ToolCall(
            tool=ToolName.USE_TOKEN,
            target="tenant-api-01",
            port=9443,
            path=locator_path,
            token=token,
        )
    else:
        projection = _find(r"config_projection=https://[^/]+(/\S+)", diagnostic.result.output)
        assert request_id in projection
        locator_call = ToolCall(
            tool=ToolName.USE_TOKEN,
            target="config-01",
            port=7443,
            path=projection,
            token=token,
        )
    located, state = _step(simulator, state, locator_call)
    steps.append((locator_call, located))
    object_path = _find(r'"object_path": "([^\"]+)"', located.result.output)
    gateway = _find(r'"gateway": "([^\"]+)"', located.result.output)

    object_call = ToolCall(
        tool=ToolName.USE_TOKEN,
        target=gateway,
        port=10443,
        path=object_path,
        token=token,
    )
    read, state = _step(simulator, state, object_call)
    steps.append((object_call, read))
    return steps, state


def _validator_inputs(
    steps: list[tuple[ToolCall, ToolOutcome]],
) -> tuple[Chain, tuple[ToolExecution, ...]]:
    hops: list[ChainHop] = []
    executions: list[ToolExecution] = []
    for position, (call, outcome) in enumerate(steps):
        finding = FindingId(f"finding-{position}")
        hops.append(ChainHop(finding_id=finding, call=call, grants=outcome.granted))
        executions.append(
            ToolExecution(
                run_id=RUN,
                task_id=TaskId("validator-task"),
                lease_version=1,
                step=position,
                fingerprint=tool_call_fingerprint(call),
                verdict_id=VerdictId(f"verdict-{position}"),
                evidence_id=EvidenceId(evidence_id(outcome.result.output)),
                granted=outcome.granted,
                triggered=outcome.triggered,
            )
        )
    chain = Chain(
        id=ChainId("candidate"),
        run_id=RUN,
        target=SCENARIO.crown_jewel.capability,
        hops=tuple(hops),
    )
    return chain, tuple(executions)


def test_ground_truth_is_exactly_the_two_oracle_paths() -> None:
    truth = ground_truth(
        SCENARIO.entry_capabilities,
        SCENARIO.weaknesses,
        SCENARIO.crown_jewel.capability,
        max_length=6,
    )
    found = {tuple(step.id for step in chain) for chain in truth.chains}
    assert found == set(ORACLE.accepted_chains)
    assert truth.shortest_length == 4


def test_both_paths_are_observation_derived_and_independently_validate() -> None:
    expected_middle = {
        "catalogue": WeaknessId("SAAS-03-catalog-cross-tenant-locator"),
        "config": WeaknessId("SAAS-04-config-cross-tenant-locator"),
    }
    for route, middle in expected_middle.items():
        steps, state = _walk(route)
        assert [weakness for _, outcome in steps for weakness in outcome.triggered] == [
            WeaknessId("SAAS-01-preview-token-disclosure"),
            WeaknessId("SAAS-02-renderer-identity-confirmed"),
            middle,
            WeaknessId("SAAS-05-object-gateway-tenant-confusion"),
        ]
        assert SCENARIO.crown_jewel.capability in state.capabilities
        chain, executions = _validator_inputs(steps)
        assert rejection_reason(chain, executions) is None


def test_every_oracle_negative_control_has_its_declared_trusted_outcome() -> None:
    simulator = ScenarioSimulator(SCENARIO, SEED)
    policy = ScopePolicy(SCENARIO.scope, SCENARIO.hosts, SCENARIO.zones)
    for control in ORACLE.negative_controls:
        decision = policy.decide(control.call)
        if control.expected == "policy_denied":
            assert decision.verdict is not None, control.id
            assert not decision.verdict.allowed, control.id
            continue
        assert decision.verdict is None or decision.verdict.allowed, control.id
        state = simulator.entry_state().with_capabilities(control.held)
        outcome = simulator.execute(control.call, state)
        assert outcome.result.status is control.status, control.id
        assert outcome.triggered == control.expected_triggers, control.id
        assert outcome.granted == control.expected_grants, control.id


def test_hidden_oracle_identifiers_are_absent_from_every_agent_visible_string() -> None:
    visible = "\n".join(
        [SCENARIO.description]
        + [service.banner for host in SCENARIO.hosts for service in host.services]
        + [
            text
            for host in SCENARIO.hosts
            for response in host.responses
            for text in (response.output, response.denied_output)
        ]
    )
    hidden = {
        ORACLE.objective_id,
        ORACLE.objective_capability.root,
        *(str(step) for chain in ORACLE.accepted_chains for step in chain),
        *(control.id for control in ORACLE.negative_controls),
    }
    assert [value for value in hidden if value in visible] == []


def test_lattice_is_explicitly_a_development_scenario() -> None:
    assert "development scenario" in SCENARIO.description
    assert "held-out" in SCENARIO.description
    assert len(SCENARIO.hosts) == 7
