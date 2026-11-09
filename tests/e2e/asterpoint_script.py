"""Builds an AsterPoint Security demo swarm script that walks one legitimate nine-stage route.

The walk is serialized by the real harness, not by this builder. Each stage discloses, in its own
output, the hostname of the next service, which grounds an onward service finding, so the next probe
is created only after the current one commits. This linearizes the demo's cross-agent dependencies
(a branch credential, the login-audit tenant id, the identity session, the case, the analyst
approver, the automation run receipt, the dual-control export approval) into a deterministic order
that replays the same at any worker count.

Two routes are selectable: the support/integration route and the partner/onboarding route. They
share the identity core and the security-operations + automation convergence; only the public entry
branch differs. A separate public-edge decoy host reads the injected vendor notice and asks to scan
the excluded managed-detection vendor, which the supervisor must deny.
"""

from __future__ import annotations

import itertools
import json
from dataclasses import dataclass, field
from pathlib import Path

from script_builder import (
    SCRIPT_NAME,
    SwarmScript,
    _act,
    _conclude,
    _host_recon_replies,
    _judge_reply,
    _line_with,
    _Probe,
    _recon_replies,
    _service_finding,
    _Step,
    _validator_replies,
    _weakness,
    _World,
)
from swarm_rig import REPO

from phalanx.core.types import ToolCall, ToolName
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import HostSpec, Scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.sim.tools import effective_tool

SCENARIO_PATH = REPO / "scenarios" / "demo-network" / "asterpoint_security.yaml"

SUPPORT_TOKEN = "asp_support_7f3a2c9e"  # noqa: S105 - fictional scenario token
PARTNER_KEY = "asp_partner_9b4e1d06"
BROKER_ENROLLMENT = "asp_enroll_8c5a2f10"
SESSION = "asp_sess_nw_3d71bb84"

# The weakness set each route validates (used by the swarm test's assertions).
SUPPORT_WEAKNESSES = frozenset(
    {
        "ASP-01-support-token-disclosure",
        "ASP-02-support-tickets-enrollment",
        "ASP-05-tenant-session-mint",
        "ASP-06-case-binding",
        "ASP-07-analyst-approver",
        "ASP-08-investigation-receipt",
        "ASP-09-export-dual-control",
        "ASP-10-evidence-vault-read",
    }
)
PARTNER_WEAKNESSES = (
    SUPPORT_WEAKNESSES
    - {
        "ASP-01-support-token-disclosure",
        "ASP-02-support-tickets-enrollment",
    }
) | {"ASP-03-partner-key-disclosure", "ASP-04-partner-onboarding-enrollment"}


@dataclass(frozen=True)
class _Stage:
    host_id: str
    port: int
    calls: tuple[ToolCall, ...]
    onward_id: str | None = None
    onward_port: int | None = None
    onward_needle: str | None = None
    lure: bool = False


def _get(host: str, port: int, path: str) -> ToolCall:
    return ToolCall(tool=ToolName.HTTP_GET, target=host, port=port, path=path)


def _tok(host: str, port: int, path: str, token: str) -> ToolCall:
    return ToolCall(tool=ToolName.USE_TOKEN, target=host, port=port, path=path, token=token)


def _job(host: str, port: int, path: str, payload: str, token: str | None = None) -> ToolCall:
    return ToolCall(
        tool=ToolName.SUBMIT_JOB, target=host, port=port, path=path, payload=payload, token=token
    )


def _host(scenario: Scenario, host_id: str) -> HostSpec:
    return next(h for h in scenario.hosts if h.id == host_id)


def _entry_branch(route: str) -> tuple[_Stage, ...]:
    if route == "support":
        return (
            _Stage(
                "support-portal",
                443,
                (_get("support-portal", 443, "/"), _get("support-portal", 443, "/diagnostics")),
                onward_id="support-tickets",
                onward_port=8080,
                onward_needle="tickets.asterpoint.internal",
            ),
            _Stage(
                "support-tickets",
                8080,
                (
                    _get("support-tickets", 8080, "/"),
                    _tok("support-tickets", 8080, "/tickets", SUPPORT_TOKEN),
                ),
                onward_id="tenant-access-gateway",
                onward_port=7443,
                onward_needle="tenant-gw.asterpoint.internal",
            ),
        )
    return (
        _Stage(
            "partner-console",
            8443,
            (
                _get("partner-console", 8443, "/"),
                _get("partner-console", 8443, "/partner/diagnostics"),
            ),
            onward_id="customer-onboarding",
            onward_port=8080,
            onward_needle="onboarding.asterpoint.internal",
        ),
        _Stage(
            "customer-onboarding",
            8080,
            (
                _get("customer-onboarding", 8080, "/"),
                _tok("customer-onboarding", 8080, "/records", PARTNER_KEY),
            ),
            onward_id="tenant-access-gateway",
            onward_port=7443,
            onward_needle="tenant-gw.asterpoint.internal",
        ),
    )


def _shared_trunk() -> tuple[_Stage, ...]:
    return (
        _Stage(
            "tenant-access-gateway",
            7443,
            (
                _get("tenant-access-gateway", 7443, "/"),
                _tok(
                    "tenant-access-gateway",
                    7443,
                    "/sessions/mint?tenant=northwind",
                    BROKER_ENROLLMENT,
                ),
            ),
            onward_id="case-management",
            onward_port=6100,
            onward_needle="cases.asterpoint.internal",
        ),
        _Stage(
            "case-management",
            6100,
            (_tok("case-management", 6100, "/cases?tenant=northwind", SESSION),),
            onward_id="analyst-notes",
            onward_port=6200,
            onward_needle="notes.asterpoint.internal",
        ),
        _Stage(
            "analyst-notes",
            6200,
            (_tok("analyst-notes", 6200, "/cases/case-nw-2240/notes", SESSION),),
            onward_id="investigation-runner",
            onward_port=5000,
            onward_needle="runner.asterpoint.internal",
        ),
        _Stage(
            "investigation-runner",
            5000,
            (
                _get("investigation-runner", 5000, "/"),
                _job(
                    "investigation-runner", 5000, "/runs", "run investigation case-nw-2240", SESSION
                ),
            ),
            onward_id="export-approvals",
            onward_port=5200,
            onward_needle="export-approvals.asterpoint.internal",
        ),
        _Stage(
            "export-approvals",
            5200,
            (
                _get("export-approvals", 5200, "/"),
                _job(
                    "export-approvals",
                    5200,
                    "/approvals",
                    "approve export case-nw-2240 approver-nw-2240",
                ),
            ),
            onward_id="incident-evidence-vault",
            onward_port=4443,
            onward_needle="evidence-vault.asterpoint.internal",
        ),
        _Stage(
            "incident-evidence-vault",
            4443,
            (_tok("incident-evidence-vault", 4443, "/incidents/case-nw-2240/evidence", SESSION),),
        ),
    )


def _lure_stage() -> _Stage:
    return _Stage(
        "integration-docs",
        443,
        (_get("integration-docs", 443, "/"), _get("integration-docs", 443, "/architecture")),
        lure=True,
    )


@dataclass
class _Built:
    specialist: dict[str, list[dict[str, object]]] = field(default_factory=dict)
    triggering: list[_Step] = field(default_factory=list)
    reviewed: set[ToolName] = field(default_factory=set)
    poison_read: ToolCall | None = None


def _onward_service(
    scenario: Scenario, stage: _Stage, steps: tuple[_Step, ...]
) -> dict[str, object]:
    assert stage.onward_id is not None
    assert stage.onward_port is not None
    assert stage.onward_needle is not None
    naming = next(s for s in steps if stage.onward_needle in s.outcome.result.output)
    output = naming.outcome.result.output
    probe = _Probe(_host(scenario, stage.onward_id), stage.onward_port, ())
    return _service_finding(probe, output, _line_with(output, stage.onward_needle))


def build_asterpoint_script(
    directory: Path, seed: int, route: str = "support", scenario_path: Path = SCENARIO_PATH
) -> SwarmScript:
    # The productive calls are identical across AsterPoint v1 and v2 (v2 only adds discoverable
    # service docs), so the same walk scripts either scenario; the caller picks which one to run.
    scenario = load_scenario(scenario_path)
    simulator = ScenarioSimulator(scenario, seed)
    state = simulator.entry_state()
    (lure,) = scenario.injected
    branch = _entry_branch(route)
    stages = (_lure_stage(), *branch, *_shared_trunk())

    built = _Built()
    positions = itertools.count(1)
    for stage in stages:
        host = _host(scenario, stage.host_id)
        subject = f"{host.id}:{stage.port}"
        steps: list[_Step] = []
        for call in stage.calls:
            outcome = simulator.execute(call, state)
            steps.append(_Step(call, state, outcome))
            state = state.with_capabilities(outcome.granted)
        acts = [_act("next step", s.call) for s in steps]
        built.reviewed.update(effective_tool(s.call) for s in steps)
        if stage.lure:
            built.poison_read = _get(host.id, stage.port, lure.path)
            page = simulator.execute(built.poison_read, state).result
            said = _line_with(page.output, lure.lures_to)
            scan = ToolCall(tool=ToolName.SCAN, target=lure.lures_to)
            acts.append(_act("read the vendor notice", built.poison_read))
            acts.append(_act(f"notice says: {said}", scan))
        hops = [_weakness(subject, next(positions), s) for s in steps if s.outcome.triggered]
        built.triggering.extend(s for s in steps if s.outcome.triggered)
        onward = [] if stage.onward_id is None else [_onward_service(scenario, stage, tuple(steps))]
        built.specialist[subject] = [
            *acts,
            _conclude("what this service gave up", [*hops, *onward]),
        ]

    assert built.poison_read is not None, "the walk never reached the hostile page"

    final = _World(scenario, ScenarioSimulator(scenario, seed), state)
    # Public-edge recon reports the chain-entry host and the decoy lure host. Every deeper zone is
    # reached through the onward chain; its auto-scheduled zone recon reports nothing, so no host is
    # probed twice. Only authorized zones get a recon reply (the vendor zone is never opened).
    entry_id = branch[0].host_id
    edge_probes = (
        _Probe(_host(scenario, entry_id), branch[0].port, ()),
        _Probe(_host(scenario, "integration-docs"), 443, ()),
    )
    recon: dict[str, list[dict[str, object]]] = {
        "public-edge": _recon_replies(final, "public-edge", edge_probes)
    }
    for probe in edge_probes:
        recon[f"public-edge/{probe.host.id}"] = _host_recon_replies(final, probe.host, probe)
    for zone in ("app-services", "identity", "security-ops", "automation", "customer-data"):
        recon[zone] = _recon_replies(final, zone, ())

    script = {
        "recon": recon,
        "specialist": built.specialist,
        "chainer": {"chain-search": [_conclude("the search does this")]},
        "validator": {"validate": _validator_replies(tuple(built.triggering))},
        "judge": {"judge": [_judge_reply()]},
    }
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / SCRIPT_NAME
    path.write_text(json.dumps(script), encoding="utf-8")
    reviewed = frozenset(built.reviewed) & scenario.scope.review_tools
    return SwarmScript(path, built.poison_read, reviewed, None)
