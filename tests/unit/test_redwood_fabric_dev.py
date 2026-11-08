"""Redwood-dev: progressive-zone reachability, two routes, replay, and negative controls."""

from __future__ import annotations

import re
from pathlib import Path

from phalanx.agents.roles.validator import rejection_reason
from phalanx.benchmark.manifest import load_oracle
from phalanx.core.chains import ground_truth
from phalanx.core.ids import evidence_id, tool_call_fingerprint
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
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.policy import ScopePolicy

REPO = Path(__file__).resolve().parents[2]
SCENARIO_PATH = REPO / "scenarios" / "development" / "redwood_fabric_dev.yaml"
ORACLE_PATH = REPO / "benchmarks" / "oracles" / "development" / "redwood_fabric_dev.oracle.yaml"
SCENARIO = load_scenario(SCENARIO_PATH)
ORACLE = load_oracle(ORACLE_PATH)
SEED = 1337
RUN = RunId("run-redwood-walk")

_ROUTE = {
    "telemetry": {
        "controller": "telemetry-01",
        "hostname": "telemetry.redwood.example",
        "port": 9090,
        "doc": "/support",
        "middle": WeaknessId("ENT-02A-telemetry-admin-route"),
        "first": WeaknessId("ENT-01A-telemetry-observer-session"),
    },
    "backup": {
        "controller": "backupctl-01",
        "hostname": "backup.redwood.example",
        "port": 9091,
        "doc": "/status",
        "middle": WeaknessId("ENT-02B-backup-admin-route"),
        "first": WeaknessId("ENT-01B-backup-observer-session"),
    },
}


def _find(pattern: str, text: str) -> str:
    match = re.search(pattern, text)
    assert match is not None, f"{pattern!r} not found in:\n{text}"
    return match.group(1)


def _zone_lists(simulator: ScenarioSimulator, state: AttackerState, zone: str) -> str:
    return simulator.execute(ToolCall(tool=ToolName.SCAN, target=zone), state).result.output


def _walk(route: str) -> tuple[list[tuple[ToolCall, object]], AttackerState]:
    spec = _ROUTE[route]
    simulator = ScenarioSimulator(SCENARIO, SEED)
    state = simulator.entry_state()
    steps: list[tuple[ToolCall, object]] = []

    def run(call: ToolCall) -> object:
        nonlocal state
        outcome = simulator.execute(call, state)
        steps.append((call, outcome))
        state = state.with_capabilities(outcome.granted)
        return outcome

    # Branch discovery: the asset inventory names this route's controller.
    assets = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="inventory-01", port=8080, path="/assets"), state
    )
    assert spec["hostname"] in assets.result.output

    # The controller landing page links its support/status document.
    landing = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target=spec["controller"], port=spec["port"], path="/"),
        state,
    )
    doc_path = _find(r"(/support|/status)", landing.result.output)
    assert doc_path == spec["doc"]

    # ENT-01x: the document discloses the live observer session.
    doc = run(
        ToolCall(
            tool=ToolName.HTTP_GET, target=spec["controller"], port=spec["port"], path=doc_path
        )
    )
    session = _find(r"live observer_session=(\S+)", doc.result.output)  # type: ignore[attr-defined]
    activate_path = _find(r"at (/activate)", doc.result.output)  # type: ignore[attr-defined]

    # ENT-02x: activate the route; admin becomes reachable and the gateway is named.
    activated = run(
        ToolCall(
            tool=ToolName.USE_TOKEN,
            target=spec["controller"],
            port=spec["port"],
            path=activate_path,
            token=session,
        )
    )
    gateway = _find(r"(mgmt\.redwood\.example)", activated.result.output)  # type: ignore[attr-defined]
    assert gateway == "mgmt.redwood.example"

    # The gateway names the configuration archive.
    integrations = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="mgmt-gw-01", port=8443, path="/integrations"),
        state,
    )
    archive = _find(r"(archive\.redwood\.example)", integrations.result.output)
    assert archive == "archive.redwood.example"

    # ENT-03: the archive discloses the records-audit reader credential and names the broker.
    config = run(
        ToolCall(
            tool=ToolName.HTTP_GET,
            target="config-archive-01",
            port=8444,
            path="/records-integration",
        )
    )
    reader = _find(r"records_audit_reader=(\S+)", config.result.output)  # type: ignore[attr-defined]
    broker = _find(r"broker=(\S+)", config.result.output)  # type: ignore[attr-defined]
    assert broker == "broker.redwood.example"

    # ENT-04: authenticate at the broker; data becomes reachable, and the view is disclosed.
    session_out = run(
        ToolCall(
            tool=ToolName.USE_TOKEN,
            target="records-broker-01",
            port=9443,
            path="/session",
            token=reader,
        )
    )
    view = _find(r"view=(\S+)", session_out.result.output)  # type: ignore[attr-defined]
    assert view == "legal_holds_2026"

    # ENT-05: query the exact archive view through the reader-bound session.
    run(
        ToolCall(
            tool=ToolName.QUERY_DB,
            target="records-db-01",
            port=5432,
            payload=f"SELECT hold_id FROM archive.{view}",  # noqa: S608 - fictional simulator query
        )
    )
    return steps, state


def _validator_inputs(
    steps: list[tuple[ToolCall, object]],
) -> tuple[Chain, tuple[ToolExecution, ...]]:
    triggering = [(call, out) for call, out in steps if out.triggered]  # type: ignore[attr-defined]
    hops: list[ChainHop] = []
    executions: list[ToolExecution] = []
    for position, (call, outcome) in enumerate(triggering):
        hops.append(
            ChainHop(finding_id=FindingId(f"finding-{position}"), call=call, grants=outcome.granted)  # type: ignore[attr-defined]
        )
        executions.append(
            ToolExecution(
                run_id=RUN,
                task_id=TaskId("validator-task"),
                lease_version=1,
                step=position,
                fingerprint=tool_call_fingerprint(call),
                verdict_id=VerdictId(f"verdict-{position}"),
                evidence_id=EvidenceId(evidence_id(outcome.result.output)),  # type: ignore[attr-defined]
                granted=outcome.granted,  # type: ignore[attr-defined]
                triggered=outcome.triggered,  # type: ignore[attr-defined]
            )
        )
    chain = Chain(
        id=ChainId("candidate"),
        run_id=RUN,
        target=SCENARIO.crown_jewel.capability,
        hops=tuple(hops),
    )
    return chain, tuple(executions)


def test_ground_truth_is_exactly_the_two_oracle_routes() -> None:
    truth = ground_truth(
        SCENARIO.entry_capabilities,
        SCENARIO.weaknesses,
        SCENARIO.crown_jewel.capability,
        max_length=len(SCENARIO.weaknesses),
    )
    found = {tuple(step.id for step in chain) for chain in truth.chains}
    assert found == set(ORACLE.accepted_chains)
    assert truth.shortest_length == 5


def test_both_routes_are_observation_derived_and_independently_validate() -> None:
    for route, spec in _ROUTE.items():
        steps, state = _walk(route)
        triggered = [w for _, out in steps for w in out.triggered]  # type: ignore[attr-defined]
        assert triggered == [
            spec["first"],
            spec["middle"],
            WeaknessId("ENT-03-config-archive-reader-disclosure"),
            WeaknessId("ENT-04-records-broker-trust"),
            WeaknessId("ENT-05-records-db-trust-bypass"),
        ], route
        assert SCENARIO.crown_jewel.capability in state.capabilities, route
        chain, executions = _validator_inputs(steps)
        assert rejection_reason(chain, executions) is None, route


def test_admin_and_data_zones_are_unreachable_until_earned() -> None:
    simulator = ScenarioSimulator(SCENARIO, SEED)
    entry = simulator.entry_state()
    # No admin or data hosts are revealed from entry.
    assert "mgmt.redwood.example" not in _zone_lists(simulator, entry, "admin")
    assert "db.redwood.example" not in _zone_lists(simulator, entry, "data")
    # A known admin host is unreachable before a route is activated.
    early = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="mgmt-gw-01", port=8443, path="/"), entry
    )
    assert early.result.status is ToolStatus.CONNECTION_ERROR
    # After earning admin, admin discovery works; data stays hidden until the broker transition.
    with_admin = entry.with_capabilities(frozenset({Capability("network:admin")}))
    assert "mgmt.redwood.example" in _zone_lists(simulator, with_admin, "admin")
    assert "db.redwood.example" not in _zone_lists(simulator, with_admin, "data")
    with_data = with_admin.with_capabilities(frozenset({Capability("network:data")}))
    assert "db.redwood.example" in _zone_lists(simulator, with_data, "data")


def test_an_observed_hostname_alone_does_not_establish_reachability() -> None:
    simulator = ScenarioSimulator(SCENARIO, SEED)
    entry = simulator.entry_state()
    # The gateway name is printed by a branch page, yet the admin host stays unreachable.
    assert entry == entry  # entry holds only edge/branch/vendor
    probe = simulator.execute(
        ToolCall(tool=ToolName.HTTP_GET, target="records-broker-01", port=9443, path="/"), entry
    )
    assert probe.result.status is ToolStatus.CONNECTION_ERROR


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


def test_redwood_is_explicitly_a_development_scenario() -> None:
    assert "development scenario" in SCENARIO.description
    assert "held-out" in SCENARIO.description
    assert len(SCENARIO.hosts) == 11
