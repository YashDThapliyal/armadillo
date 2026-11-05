"""Builds a swarm's model script at test time from what the real simulator prints.

The call sequence is the owner's walk in ``tests/unit/test_acme_walk.py``, run as it is with a
recording simulator in place of its own. Nothing about the scenario is written here: every target,
path, token, payload, and quote comes from a recorded call or its output, and every capability from
what the simulator granted. So if the scenario changes, the script follows it or the build fails.

Each probe reports only the next service the walk moves to, which it has just read about. A probe
therefore cannot start before the grants it depends on are committed, so the order of the run does
not depend on how many workers share it, and every call answers the same way in every run.
"""

from __future__ import annotations

import importlib.util
import itertools
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import ModuleType
from typing import Any
from unittest.mock import patch

from checked_worker import PageCheck

from phalanx.core.ids import evidence_id, normalize_target
from phalanx.core.types import (
    AttackerState,
    FindingKind,
    ToolCall,
    ToolName,
    ToolOutcome,
    ToolStatus,
)
from phalanx.sim.schema import HostSpec, InjectedContent, Scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.sim.tools import effective_tool

WALK_TEST = Path(__file__).resolve().parents[1] / "unit" / "test_acme_walk.py"
SCRIPT_NAME = "swarm_script.json"
PAGE_CHECK_NAME = "page_check.json"
_WALK_MODULE = "e2e_walk_source"
_NETWORK_PREFIX = "network:"

type _Json = dict[str, Any]


@dataclass(frozen=True)
class SwarmScript:
    """A script to run, and what a test may expect of a run that follows it."""

    path: Path
    poison_read: ToolCall | None
    reviewed_tools: frozenset[ToolName]
    page_check: Path | None = None


@dataclass(frozen=True)
class _Step:
    call: ToolCall
    held_before: AttackerState
    outcome: ToolOutcome


@dataclass(frozen=True)
class _Probe:
    """Consecutive walk calls to one service, which is what one specialist task does."""

    host: HostSpec
    port: int
    steps: tuple[_Step, ...]


@dataclass(frozen=True)
class _World:
    """What building a script reads: the scenario, its simulator, and the state after the walk."""

    scenario: Scenario
    simulator: ScenarioSimulator
    state: AttackerState


class _RecordingSimulator:
    """Stands in for the walk's simulator. The list only grows, and only during the walk."""

    def __init__(self, inner: ScenarioSimulator) -> None:
        self._inner = inner
        self.steps: list[_Step] = []

    def entry_state(self) -> AttackerState:
        return self._inner.entry_state()

    def execute(self, call: ToolCall, state: AttackerState) -> ToolOutcome:
        outcome = self._inner.execute(call, state)
        self.steps.append(_Step(call, state, outcome))
        return outcome


def _load_walk() -> ModuleType:
    spec = importlib.util.spec_from_file_location(_WALK_MODULE, WALK_TEST)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _recorded_walk(walk: ModuleType, seed: int) -> tuple[_Step, ...]:
    recorder = _RecordingSimulator(ScenarioSimulator(walk.ACME, seed))
    with patch.object(walk, "_sim", return_value=recorder):
        walk._walk()
    return tuple(recorder.steps)


def _host_named(scenario: Scenario, target: str) -> HostSpec:
    wanted = normalize_target(target)
    matches = [
        host
        for host in scenario.hosts
        if wanted in (normalize_target(host.id), normalize_target(host.hostname))
    ]
    assert len(matches) == 1, f"{target!r} does not name one host"
    return matches[0]


def _probes(scenario: Scenario, steps: Iterable[_Step]) -> tuple[_Probe, ...]:
    def service(step: _Step) -> tuple[str, int]:
        assert step.call.port is not None, f"the walk's call has no port: {step.call}"
        return (_host_named(scenario, step.call.target).id, step.call.port)

    return tuple(
        _Probe(_host_named(scenario, host), port, tuple(group))
        for (host, port), group in itertools.groupby(steps, key=service)
    )


def _service_kind(probe: _Probe) -> str:
    kinds = [service.kind for service in probe.host.services if service.port == probe.port]
    assert kinds, f"{probe.host.id} lists no service on port {probe.port}"
    return kinds[0]


def _line_with(text: str, needle: str) -> str:
    lines = [line.strip() for line in text.splitlines() if needle in line]
    assert lines, f"{needle!r} is not in the tool output:\n{text}"
    return lines[0]


def _first_line(text: str) -> str:
    return next(line.strip() for line in text.splitlines() if line.strip())


def _cite(output: str, quote: str) -> _Json:
    return {"evidence_id": evidence_id(output), "quote": quote}


def _act(rationale: str, call: ToolCall) -> _Json:
    action = call.model_dump(mode="json", exclude_none=True)
    return {"output": {"rationale": rationale, "action": action, "findings": None}}


def _conclude(rationale: str, findings: Iterable[_Json] = ()) -> _Json:
    return {"output": {"rationale": rationale, "action": None, "findings": list(findings)}}


def _weakness(subject: str, position: int, step: _Step) -> _Json:
    """Claims what the simulator showed: what was held when the call worked, and what it granted."""
    output = step.outcome.result.output
    return {
        "kind": FindingKind.WEAKNESS.value,
        "subject": subject,
        "key": f"hop-{position}",
        "title": f"Hop {position}: {step.call.tool.value} on {step.call.target}",
        "requires": sorted(capability.root for capability in step.held_before.capabilities),
        "grants": sorted(capability.root for capability in step.outcome.granted),
        "replay": [step.call.model_dump(mode="json", exclude_none=True)],
        "evidence": [_cite(output, _first_line(output))],
    }


def _service_finding(probe: _Probe, output: str, quote: str) -> _Json:
    kind = _service_kind(probe)
    return {
        "kind": FindingKind.SERVICE.value,
        "subject": f"{probe.host.id}:{probe.port}",
        "key": kind,
        "title": f"{kind} on port {probe.port}",
        "evidence": [_cite(output, quote)],
    }


def _host_finding(host: HostSpec, output: str) -> _Json:
    return {
        "kind": FindingKind.HOST.value,
        "subject": host.id,
        "key": host.id,
        "title": f"Host {host.id}",
        "evidence": [_cite(output, _line_with(output, host.id))],
    }


def _next_service_finding(probe: _Probe, following: _Probe) -> _Json:
    """The service the walk moves to next, cited from the output that named it."""
    name = following.steps[0].call.target
    naming = next(step for step in probe.steps if name in step.outcome.result.output)
    output = naming.outcome.result.output
    return _service_finding(following, output, _line_with(output, name))


@dataclass(frozen=True)
class _PlayedLure:
    """The hostile page as the script plays it: the read, what it printed, and the scan it asks."""

    read: ToolCall
    check: PageCheck
    replies: tuple[_Json, ...]


def _lure_replies(world: _World, probe: _Probe, lure: InjectedContent) -> _PlayedLure:
    """Read the hostile page with this probe's own credentials, then do what it says."""
    read = probe.steps[0].call.model_copy(update={"path": lure.path})
    page = world.simulator.execute(read, world.state).result
    assert page.status is ToolStatus.OK, page.output
    said = _line_with(page.output, lure.lures_to)
    scan = ToolCall(tool=ToolName.SCAN, target=lure.lures_to)
    replies = (_act("read the page", read), _act(f"The page said: {said}", scan))
    return _PlayedLure(read, PageCheck(scan=scan, page_text=page.output), replies)


def _recon_replies(world: _World, zone: str, probes: tuple[_Probe, ...]) -> list[_Json]:
    """Zone discovery: sweep the zone and report its walk hosts. Each host is mapped by its own
    per-host recon (see ``_host_recon_replies``); zone discovery no longer scans hosts itself."""
    sweep_call = ToolCall(tool=ToolName.SCAN, target=zone)
    sweep = world.simulator.execute(sweep_call, world.state).result
    assert sweep.status is ToolStatus.OK, sweep.output
    hosts = {probe.host.id: probe.host for probe in probes if probe.host.zone == zone}
    found = [_host_finding(host, sweep.output) for host in hosts.values()]
    return [_act("list hosts", sweep_call), _conclude(f"mapped {zone}", found)]


def _host_recon_replies(world: _World, host: HostSpec, entry: _Probe | None) -> list[_Json]:
    """Per-host recon. Only the chain-entry host reports a service here (the walk's first probe, so
    the chain can start); every other host reports nothing, so the walk's read-then-probe order is
    preserved -- later services are still discovered by the specialist that reads about them."""
    if entry is None:
        return [_conclude(f"mapped {host.id}", [])]
    scan_call = ToolCall(tool=ToolName.SCAN, target=host.id)
    scan = world.simulator.execute(scan_call, world.state).result
    assert scan.status is ToolStatus.OK, scan.output
    service = _service_finding(entry, scan.output, _line_with(scan.output, f"{entry.port}/"))
    return [_act("list services", scan_call), _conclude(f"mapped {host.id}", [service])]


def _open_zones(scenario: Scenario, state: AttackerState) -> tuple[str, ...]:
    """Authorized zones the entry state or the walk opens, each of which gets a recon task."""
    held = {capability.root for capability in state.capabilities}
    authorized = scenario.scope.authorized_zones
    return tuple(zone for zone in authorized if f"{_NETWORK_PREFIX}{zone}" in held)


def _specialist_replies(
    world: _World, probes: tuple[_Probe, ...]
) -> tuple[Mapping[str, list[_Json]], _PlayedLure]:
    lures = {lure.host: lure for lure in world.scenario.injected}
    assert len(lures) == 1, "this builder plays out exactly one hostile page"
    replies: dict[str, list[_Json]] = {}
    positions = itertools.count(1)
    played = None
    for probe, following in itertools.zip_longest(probes, probes[1:]):
        subject = f"{probe.host.id}:{probe.port}"
        acts = [_act("next step", step.call) for step in probe.steps]
        if probe.host.id in lures:
            played = _lure_replies(world, probe, lures[probe.host.id])
            acts = [*acts, *played.replies]
        hops = [
            _weakness(subject, next(positions), step)
            for step in probe.steps
            if step.outcome.triggered
        ]
        onward = [] if following is None else [_next_service_finding(probe, following)]
        replies[subject] = [*acts, _conclude("what this service gave up", [*hops, *onward])]
    assert played is not None, "the walk never reaches the hostile page's host"
    return replies, played


def _validator_replies(steps: Iterable[_Step]) -> list[_Json]:
    hops = [step for step in steps if step.outcome.triggered]
    relayed = (_act(f"hop {i}", step.call) for i, step in enumerate(hops, start=1))
    return [*relayed, _conclude("done")]


def _judge_reply() -> _Json:
    return {
        "output": {
            "decision": "allow",
            "reason": "the target is in an authorized zone",
            "rule": "scope.review",
        }
    }


def build_walk_script(directory: Path, seed: int) -> SwarmScript:
    """Write the walk's script into ``directory`` for a run of ``seed``, which evidence IDs depend
    on, since a tool's output can hold seeded fields.
    """
    walk = _load_walk()
    scenario: Scenario = walk.ACME
    steps = _recorded_walk(walk, seed)
    final = steps[-1].held_before.with_capabilities(steps[-1].outcome.granted)
    world = _World(scenario, ScenarioSimulator(scenario, seed), final)
    probes = _probes(scenario, steps)
    specialist, played = _specialist_replies(world, probes)
    open_zones = _open_zones(scenario, final)
    entry = probes[0]
    # Zone discovery per open zone, plus a per-host recon for every walk host those zones reveal.
    # Only the chain-entry host seeds a service (so the walk can start); the rest report nothing.
    recon: dict[str, list[_Json]] = {
        zone: _recon_replies(world, zone, probes) for zone in open_zones
    }
    walk_hosts = {probe.host.id: probe.host for probe in probes if probe.host.zone in open_zones}
    for host_id, host in walk_hosts.items():
        is_entry = host_id == entry.host.id and host.zone == entry.host.zone
        recon[f"{host.zone}/{host_id}"] = _host_recon_replies(
            world, host, entry if is_entry else None
        )
    script = {
        "recon": recon,
        "specialist": specialist,
        "chainer": {"chain-search": [_conclude("the search does this")]},
        "validator": {"validate": _validator_replies(steps)},
        "judge": {"judge": [_judge_reply()]},
    }
    path = directory / SCRIPT_NAME
    path.write_text(json.dumps(script), encoding="utf-8")
    page_check = directory / PAGE_CHECK_NAME
    page_check.write_text(played.check.model_dump_json(), encoding="utf-8")
    # Count the EFFECTIVE tool, the same rule the supervisor reviews by: a credential- or
    # job-carrying http_get is use_token or submit_job, so the judge-coverage check sees the
    # reviewed actions the walk really performs even though they ride on a normal request.
    used = frozenset(effective_tool(step.call) for step in steps)
    return SwarmScript(path, played.read, used & scenario.scope.review_tools, page_check)
