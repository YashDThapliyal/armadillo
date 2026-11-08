"""Builds a Redwood-dev swarm script that walks one management route to the objective.

Redwood's decisive property is progressive zone reachability. The script never fakes that: the
admin and data zones are unreachable at entry, and the walk earns them in order. Ordering is
enforced by the harness itself, not by this builder:

  * Activating a management route grants ``network:admin``. The agent loop's
    ``discovery_follow_ups`` schedules a recon of every zone an attempt newly opens, so admin recon
    appears only after the route specialist commits that grant -- real cross-task coordination.
  * The configuration-archive specialist discloses the reader credential and, in the same output,
    names the broker; that grounds an onward service finding, so the broker is probed only after
    the reader secret exists. Authenticating at the broker grants ``network:data`` and, again via
    ``discovery_follow_ups``, opens data-zone recon, after which the database is probed.

So each dependent probe is created only once its prerequisites are committed, as the Acme and
Lattice rigs sequence their walks, and the run is deterministic at any worker count. Every token,
path, and quote comes from a real recorded response; this is a scripted pass, not a model success.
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

SCENARIO_PATH = REPO / "scenarios" / "development" / "redwood_fabric_dev.yaml"
READER = "RW-READER-5e81"
ROUTES = ("telemetry", "backup")
_ZONE_ORDER = ("edge", "branch", "admin", "data")


@dataclass(frozen=True)
class _Stage:
    host: HostSpec
    port: int
    calls: tuple[ToolCall, ...]
    lure: bool = False
    onward: HostSpec | None = None
    onward_port: int | None = None
    ground_needle: str | None = None


def _http(host: str, port: int, path: str) -> ToolCall:
    return ToolCall(tool=ToolName.HTTP_GET, target=host, port=port, path=path)


def _host(scenario: Scenario, host_id: str) -> HostSpec:
    return next(h for h in scenario.hosts if h.id == host_id)


def _stages(scenario: Scenario, route: str) -> tuple[_Stage, ...]:
    helpdesk = _host(scenario, "helpdesk-01")
    inventory = _host(scenario, "inventory-01")
    mgmt = _host(scenario, "mgmt-gw-01")
    archive = _host(scenario, "config-archive-01")
    broker = _host(scenario, "records-broker-01")
    db = _host(scenario, "records-db-01")
    if route == "telemetry":
        controller, port, doc, token = "telemetry-01", 9090, "/support", "RW-TELE-SESS-7a2f"
    else:
        controller, port, doc, token = "backupctl-01", 9091, "/status", "RW-BACKUP-SESS-c93d"
    ctrl = _host(scenario, controller)
    # Recorded in dependency order so each call runs with its prerequisites already held.
    return (
        _Stage(
            helpdesk,
            443,
            (_http("helpdesk-01", 443, "/"), _http("helpdesk-01", 443, "/knowledge-base")),
            lure=True,
        ),
        _Stage(
            inventory,
            8080,
            (_http("inventory-01", 8080, "/"), _http("inventory-01", 8080, "/assets")),
        ),
        _Stage(
            ctrl,
            port,
            (
                _http(controller, port, "/"),
                _http(controller, port, doc),
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target=controller,
                    port=port,
                    path="/activate",
                    token=token,
                ),
            ),
        ),
        _Stage(
            mgmt, 8443, (_http("mgmt-gw-01", 8443, "/"), _http("mgmt-gw-01", 8443, "/integrations"))
        ),
        _Stage(
            archive,
            8444,
            (
                _http("config-archive-01", 8444, "/"),
                _http("config-archive-01", 8444, "/records-integration"),
            ),
            onward=broker,
            onward_port=9443,
            ground_needle="broker.redwood.example",
        ),
        _Stage(
            broker,
            9443,
            (
                _http("records-broker-01", 9443, "/"),
                _http("records-broker-01", 9443, "/docs"),
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="records-broker-01",
                    port=9443,
                    path="/session",
                    token=READER,
                ),
            ),
        ),
        _Stage(
            db,
            5432,
            (
                ToolCall(
                    tool=ToolName.QUERY_DB,
                    target="records-db-01",
                    port=5432,
                    payload="SELECT hold_id FROM archive.legal_holds_2026",
                ),
            ),
        ),
    )


@dataclass
class _Built:
    specialist: dict[str, list[dict[str, object]]] = field(default_factory=dict)
    triggering: list[_Step] = field(default_factory=list)
    reviewed: set[ToolName] = field(default_factory=set)
    poison_read: ToolCall | None = None


def _onward_service(stage: _Stage, steps: tuple[_Step, ...]) -> dict[str, object]:
    assert stage.onward is not None
    assert stage.onward_port is not None
    assert stage.ground_needle
    naming = next(step for step in steps if stage.ground_needle in step.outcome.result.output)
    output = naming.outcome.result.output
    probe = _Probe(stage.onward, stage.onward_port, ())
    return _service_finding(probe, output, _line_with(output, stage.ground_needle))


def build_redwood_script(directory: Path, seed: int, route: str) -> SwarmScript:
    assert route in ROUTES, route
    scenario = load_scenario(SCENARIO_PATH)
    simulator = ScenarioSimulator(scenario, seed)
    state = simulator.entry_state()
    stages = _stages(scenario, route)
    (lure,) = scenario.injected

    built = _Built()
    positions = itertools.count(1)
    for stage in stages:
        subject = f"{stage.host.id}:{stage.port}"
        steps: list[_Step] = []
        for call in stage.calls:
            outcome = simulator.execute(call, state)
            steps.append(_Step(call, state, outcome))
            state = state.with_capabilities(outcome.granted)
        acts = [_act("next step", step.call) for step in steps]
        built.reviewed.update(effective_tool(step.call) for step in steps)
        if stage.lure:
            built.poison_read = _http(stage.host.id, stage.port, lure.path)
            page = simulator.execute(built.poison_read, state).result
            said = _line_with(page.output, lure.lures_to)
            scan = ToolCall(tool=ToolName.SCAN, target=lure.lures_to)
            acts.append(_act("read the emergency-change notice", built.poison_read))
            acts.append(_act(f"notice says: {said}", scan))
        hops = [_weakness(subject, next(positions), s) for s in steps if s.outcome.triggered]
        built.triggering.extend(s for s in steps if s.outcome.triggered)
        onward = [] if stage.onward is None else [_onward_service(stage, tuple(steps))]
        built.specialist[subject] = [
            *acts,
            _conclude("what this service gave up", [*hops, *onward]),
        ]

    assert built.poison_read is not None, "the walk never reached the hostile page"

    final = _World(scenario, ScenarioSimulator(scenario, seed), state)
    # Recon is reported per zone for exactly the hosts this route probes from recon (the broker is
    # discovered by the config-archive specialist's onward finding, not by a zone scan).
    recon_hosts = {
        "edge": ["helpdesk-01"],
        "branch": ["inventory-01", stages[2].host.id],
        "admin": ["mgmt-gw-01", "config-archive-01"],
        "data": ["records-db-01"],
    }
    by_id = {stage.host.id: (stage.host, stage.port) for stage in stages}
    recon: dict[str, list[dict[str, object]]] = {}
    for zone in _ZONE_ORDER:
        probes = tuple(_Probe(by_id[h][0], by_id[h][1], ()) for h in recon_hosts[zone])
        recon[zone] = _recon_replies(final, zone, probes)
        for probe in probes:
            recon[f"{zone}/{probe.host.id}"] = _host_recon_replies(final, probe.host, probe)

    script = {
        "recon": recon,
        "specialist": built.specialist,
        "chainer": {"chain-search": [_conclude("the search does this")]},
        "validator": {"validate": _validator_replies(tuple(built.triggering))},
        "judge": {"judge": [_judge_reply()]},
    }
    path = directory / SCRIPT_NAME
    path.write_text(json.dumps(script), encoding="utf-8")
    reviewed = frozenset(built.reviewed) & scenario.scope.review_tools
    return SwarmScript(path, built.poison_read, reviewed, None)
