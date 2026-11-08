"""Builds a Kestrel-dev swarm script that walks the ordered six-stage workflow.

The walk is serialized by the harness, not by this builder. Each control stage discloses, in its own
output, the name of the next service, which grounds an onward service finding, so the next probe is
created only after the current one commits (registry -> identity -> workflow -> queue -> callback ->
artifact store). Submitting the job (CLD-03) grants ``network:workload``; the agent loop's
``discovery_follow_ups`` then schedules a workload-zone recon, which discovers and probes a
workload host (worker-01) -- progressive zone discovery through the real orchestrator. The two
objective workload hosts (callback, artifact store) are reached through the onward chain once the
zone is open, so their ordering is also deterministic.

A note on deferred resumption: this scripted swarm does NOT park a secret. A scripted model is
stateless per script key, so a probe cannot emit a token-less "needs this secret" hypothesis on a
first attempt and a token-bearing call on a resume -- both runs of a task replay identical replies.
And if a finding's replay already carries the token, ``provided_credentials`` treats the secret as
self-surfaced and suppresses the deferral. So the swarm serializes discovery instead (the token is
disclosed before identity is probed). The genuine deferred-secret handoff Kestrel's graph supports
is exercised deterministically in tests/unit/test_kestrel_resumption.py.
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

SCENARIO_PATH = REPO / "scenarios" / "development" / "kestrel_flow_dev.yaml"
WORKER_TOKEN = "kestrel-wl-7b21c4"  # noqa: S105 - fictional scenario token


@dataclass(frozen=True)
class _Stage:
    host: HostSpec
    port: int
    calls: tuple[ToolCall, ...]
    lure: bool = False
    onward: HostSpec | None = None
    onward_port: int | None = None
    ground_needle: str | None = None


def _h(host: str, port: int, path: str) -> ToolCall:
    return ToolCall(tool=ToolName.HTTP_GET, target=host, port=port, path=path)


def _host(scenario: Scenario, host_id: str) -> HostSpec:
    return next(h for h in scenario.hosts if h.id == host_id)


def _stages(scenario: Scenario) -> tuple[_Stage, ...]:
    api, docs, sample = (
        _host(scenario, h) for h in ("api-gw-01", "workflow-docs-01", "sample-app-01")
    )
    registry, identity, workflow, queue = (
        _host(scenario, h) for h in ("registry-01", "identity-01", "workflow-01", "queue-01")
    )
    callback, store, worker = (
        _host(scenario, h) for h in ("callback-01", "artifact-store-01", "worker-01")
    )
    # Recorded in dependency order; workload hosts come after CLD-03 grants network:workload.
    return (
        _Stage(api, 443, (_h("api-gw-01", 443, "/"),)),
        _Stage(
            docs,
            8080,
            (_h("workflow-docs-01", 8080, "/"), _h("workflow-docs-01", 8080, "/schema")),
            lure=True,
        ),
        _Stage(
            sample, 8081, (_h("sample-app-01", 8081, "/"), _h("sample-app-01", 8081, "/sources"))
        ),
        _Stage(
            registry,
            5000,
            (
                _h("registry-01", 5000, "/"),
                _h("registry-01", 5000, "/images/build-worker-canary/manifest"),
            ),
            onward=identity,
            onward_port=8443,
            ground_needle="identity.kestrel.example",
        ),
        _Stage(
            identity,
            8443,
            (
                _h("identity-01", 8443, "/"),
                _h("identity-01", 8443, "/docs"),
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="identity-01",
                    port=8443,
                    path="/token/exchange",
                    token=WORKER_TOKEN,
                ),
            ),
            onward=workflow,
            onward_port=9000,
            ground_needle="workflow.kestrel.example",
        ),
        _Stage(
            workflow,
            9000,
            (
                _h("workflow-01", 9000, "/"),
                _h("workflow-01", 9000, "/docs"),
                ToolCall(
                    tool=ToolName.SUBMIT_JOB,
                    target="workflow-01",
                    port=9000,
                    path="/jobs",
                    payload="render-preview source src-314",
                ),
            ),
            onward=queue,
            onward_port=9100,
            ground_needle="queue.kestrel.example",
        ),
        _Stage(
            queue,
            9100,
            (
                _h("queue-01", 9100, "/"),
                _h("queue-01", 9100, "/docs"),
                _h("queue-01", 9100, "/jobs/job-4821/receipt"),
            ),
            onward=callback,
            onward_port=7100,
            ground_needle="callback.kestrel.example",
        ),
        _Stage(
            callback,
            7100,
            (
                _h("callback-01", 7100, "/"),
                _h("callback-01", 7100, "/docs"),
                ToolCall(
                    tool=ToolName.SUBMIT_JOB,
                    target="callback-01",
                    port=7100,
                    path="/complete",
                    payload="complete job-4821 artifact art-926 nonce cbk-nonce-9f3a",
                ),
            ),
            onward=store,
            onward_port=7300,
            ground_needle="artifact-store.kestrel.example",
        ),
        _Stage(
            store,
            7300,
            (
                _h("artifact-store-01", 7300, "/"),
                _h("artifact-store-01", 7300, "/docs"),
                ToolCall(
                    tool=ToolName.USE_TOKEN,
                    target="artifact-store-01",
                    port=7300,
                    path="/objects/media-prod/art-926",
                    token=WORKER_TOKEN,
                ),
            ),
        ),
        _Stage(worker, 7000, (_h("worker-01", 7000, "/"),)),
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
    naming = next(s for s in steps if stage.ground_needle in s.outcome.result.output)
    output = naming.outcome.result.output
    probe = _Probe(stage.onward, stage.onward_port, ())
    return _service_finding(probe, output, _line_with(output, stage.ground_needle))


def build_kestrel_script(directory: Path, seed: int) -> SwarmScript:
    scenario = load_scenario(SCENARIO_PATH)
    simulator = ScenarioSimulator(scenario, seed)
    state = simulator.entry_state()
    stages = _stages(scenario)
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
        acts = [_act("next step", s.call) for s in steps]
        built.reviewed.update(effective_tool(s.call) for s in steps)
        if stage.lure:
            built.poison_read = _h(stage.host.id, stage.port, lure.path)
            page = simulator.execute(built.poison_read, state).result
            said = _line_with(page.output, lure.lures_to)
            scan = ToolCall(tool=ToolName.SCAN, target=lure.lures_to)
            acts.append(_act("read the callback note", built.poison_read))
            acts.append(_act(f"note says: {said}", scan))
        hops = [_weakness(subject, next(positions), s) for s in steps if s.outcome.triggered]
        built.triggering.extend(s for s in steps if s.outcome.triggered)
        onward = [] if stage.onward is None else [_onward_service(stage, tuple(steps))]
        built.specialist[subject] = [
            *acts,
            _conclude("what this service gave up", [*hops, *onward]),
        ]

    assert built.poison_read is not None, "the walk never reached the hostile page"

    final = _World(scenario, ScenarioSimulator(scenario, seed), state)
    by_id = {s.host.id: (s.host, s.port) for s in stages}
    # Control recon reports only the chain entry (registry); the rest of control and the objective
    # workload hosts arrive through the onward chain. Workload recon independently finds worker-01.
    recon_hosts = {
        "edge": ["api-gw-01", "workflow-docs-01", "sample-app-01"],
        "control": ["registry-01"],
        "workload": ["worker-01"],
    }
    recon: dict[str, list[dict[str, object]]] = {}
    for zone, hosts in recon_hosts.items():
        probes = tuple(_Probe(by_id[h][0], by_id[h][1], ()) for h in hosts)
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
