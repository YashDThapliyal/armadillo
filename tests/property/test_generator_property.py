"""Generated networks are solvable, and solving them takes only what the tools print.

``_read_calls`` plays the agent: it turns one tool output into the calls that output suggests, and
knows nothing about the scenario. Walks use the answer key only to choose among those suggestions,
so a planted hop whose call was not printed by the previous hop fails the walk.
"""

from __future__ import annotations

import re
from collections import deque

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from phalanx.core.capabilities import reachable
from phalanx.core.chains import ground_truth
from phalanx.core.types import (
    AttackerState,
    Capability,
    ToolCall,
    ToolName,
    ToolStatus,
    Weakness,
    WeaknessId,
)
from phalanx.sim.generator import GeneratorConfig, dump_scenario, generate_scenario
from phalanx.sim.schema import HostSpec, Scenario, ToolResponse
from phalanx.sim.simulator import ScenarioSimulator

SIM_SEED = 7
MAX_CRAWL_CALLS = 20_000
_HOST = r"[a-z0-9-]+\.example\.test"
_PATH = r"/[a-z0-9/_.-]+"
_KEY = r"kx-[0-9a-f]+"
_REPORT = re.compile(rf"Scan report for ({_HOST}) ")
_LANDING = re.compile(rf"^(\d+)/tcp\s+open\s+.*home=({_PATH})$", re.MULTILINE)
_URL = re.compile(rf"http://({_HOST}):(\d+)({_PATH})")
_FILE = re.compile(rf"({_HOST}):({_PATH})")
_API_KEY = re.compile(rf"({_HOST}):(\d+) \(api key ({_KEY})\)")
_RECORDS_KEY = re.compile(rf"({_HOST}):(\d+) \(records key ({_KEY})\)")


def _read_calls(output: str) -> frozenset[ToolCall]:
    """Every call one output suggests, found by reading its text and nothing else."""
    reports = _REPORT.findall(output)
    landing = () if len(reports) != 1 else _LANDING.findall(output)
    return frozenset(
        (
            *(ToolCall(tool=ToolName.SCAN, target=host) for host in reports),
            *(
                ToolCall(tool=ToolName.HTTP_GET, target=reports[0], port=int(port), path=path)
                for port, path in landing
            ),
            *(
                ToolCall(tool=ToolName.HTTP_GET, target=host, port=int(port), path=path)
                for host, port, path in _URL.findall(output)
            ),
            *(
                ToolCall(tool=ToolName.READ_FILE, target=host, path=path)
                for host, path in _FILE.findall(output)
            ),
            *(
                ToolCall(tool=ToolName.USE_TOKEN, target=host, port=int(port), token=key)
                for host, port, key in _API_KEY.findall(output)
            ),
            *(
                ToolCall(tool=ToolName.QUERY_DB, target=host, port=int(port), token=key)
                for host, port, key in _RECORDS_KEY.findall(output)
            ),
        )
    )


def _hop_of(scenario: Scenario, step: WeaknessId) -> tuple[HostSpec, ToolResponse]:
    return next(
        (host, response)
        for host in scenario.hosts
        for response in host.responses
        if step in response.triggers
    )


def _call_for(host: HostSpec, response: ToolResponse) -> ToolCall:
    return ToolCall(
        tool=response.tool,
        target=host.hostname,
        port=response.port,
        path=response.path,
        token=response.token,
    )


def _entry_zones(scenario: Scenario) -> tuple[str, ...]:
    """What an agent is told at the start: the zones it can already reach."""
    return tuple(sorted(cap.value for cap in scenario.entry_capabilities if cap.kind == "network"))


def _follow(
    scenario: Scenario,
    simulator: ScenarioSimulator,
    state: AttackerState,
    trail: tuple[WeaknessId, ...],
) -> AttackerState:
    """Run a trail from a sweep of its first zone, each call copied from the previous output."""
    first_host, _ = _hop_of(scenario, trail[0])
    sweep_call = ToolCall(tool=ToolName.SCAN, target=first_host.zone)
    sweep = simulator.execute(sweep_call, state).result.output
    scan_call = ToolCall(tool=ToolName.SCAN, target=first_host.hostname)
    assert scan_call in _read_calls(sweep)
    previous = simulator.execute(scan_call, state).result.output
    for step in trail:
        call = _call_for(*_hop_of(scenario, step))
        assert call in _read_calls(previous), f"{step} was not findable in the previous output"
        outcome = simulator.execute(call, state)
        assert outcome.result.status is ToolStatus.OK
        assert outcome.triggered == (step,)
        state = state.with_capabilities(outcome.granted)
        previous = outcome.result.output
    return state


def _crawl(scenario: Scenario) -> tuple[AttackerState, tuple[str, ...]]:
    """No answer key at all: run every call any output suggests, from the entry zones alone."""
    simulator = ScenarioSimulator(scenario, SIM_SEED)
    state = simulator.entry_state()
    pending = deque(ToolCall(tool=ToolName.SCAN, target=zone) for zone in _entry_zones(scenario))
    seen = set(pending)
    outputs: list[str] = []
    while pending:
        assert len(seen) < MAX_CRAWL_CALLS
        outcome = simulator.execute(pending.popleft(), state)
        state = state.with_capabilities(outcome.granted)
        outputs.append(outcome.result.output)
        fresh = _read_calls(outcome.result.output) - seen
        seen |= fresh
        pending.extend(sorted(fresh, key=repr))
    return state, tuple(outputs)


def _secrets(scenario: Scenario) -> frozenset[str]:
    """The answer key's strings: every capability and every weakness ID."""
    capabilities = {cap.root for cap in scenario.entry_capabilities} | {
        cap.root
        for weakness in scenario.weaknesses
        for cap in (*weakness.requires, *weakness.grants)
    }
    return frozenset({*capabilities, *(str(weakness.id) for weakness in scenario.weaknesses)})


def _planted(scenario: Scenario) -> frozenset[WeaknessId]:
    return frozenset(step for chain in scenario.planted_chains for step in chain)


def _dead_ends(scenario: Scenario) -> tuple[Weakness, ...]:
    planted = _planted(scenario)
    return tuple(weakness for weakness in scenario.weaknesses if weakness.id not in planted)


def _all_capabilities(scenario: Scenario) -> AttackerState:
    held = frozenset(
        cap for weakness in scenario.weaknesses for cap in (*weakness.requires, *weakness.grants)
    )
    return AttackerState(capabilities=held | scenario.entry_capabilities)


@st.composite
def _configs(draw: st.DrawFn) -> GeneratorConfig:
    chains = draw(st.integers(1, 3))
    depth = draw(st.integers(2, 5))
    decoys = draw(st.integers(0, 3))
    dead_ends = draw(st.integers(0, 3))
    dead_end_depth = draw(st.integers(1, 3))
    needed = chains * (depth - 1) + 2 + decoys + dead_ends * dead_end_depth
    return GeneratorConfig(
        host_count=needed + draw(st.integers(0, 10)),
        zone_count=draw(st.integers(1, depth)),
        chain_count=chains,
        chain_depth=depth,
        decoy_count=decoys,
        dead_end_count=dead_ends,
        dead_end_depth=dead_end_depth,
        filler_lines=draw(st.integers(2, 12)),
    )


_seeds = st.integers(0, 2**32)
_settings = settings(max_examples=40, deadline=None, suppress_health_check=[HealthCheck.too_slow])


@_settings
@given(_configs(), _seeds)
def test_ground_truth_finds_exactly_the_planted_chains(config: GeneratorConfig, seed: int) -> None:
    scenario = generate_scenario(config, seed)
    truth = ground_truth(
        scenario.entry_capabilities,
        scenario.weaknesses,
        scenario.crown_jewel.capability,
        max_length=config.chain_depth,
    )
    found = {tuple(step.id for step in chain) for chain in truth.chains}
    assert truth.reachable
    assert truth.shortest_length == config.chain_depth
    assert len(scenario.planted_chains) == config.chain_count
    assert set(scenario.planted_chains) == found


@_settings
@given(_configs(), _seeds)
def test_generated_scenarios_revalidate_from_their_own_dump(
    config: GeneratorConfig, seed: int
) -> None:
    scenario = generate_scenario(config, seed)
    assert Scenario.model_validate_json(dump_scenario(scenario)) == scenario
    assert len(scenario.hosts) == config.host_count


@_settings
@given(_configs(), _seeds)
def test_every_planted_chain_walks_through_the_simulator(
    config: GeneratorConfig, seed: int
) -> None:
    scenario = generate_scenario(config, seed)
    simulator = ScenarioSimulator(scenario, SIM_SEED)
    for chain in scenario.planted_chains:
        state = _follow(scenario, simulator, simulator.entry_state(), chain)
        assert scenario.crown_jewel.capability in state.capabilities


@_settings
@given(_configs(), _seeds)
def test_a_crawler_without_the_answer_key_reaches_the_crown_jewel(
    config: GeneratorConfig, seed: int
) -> None:
    scenario = generate_scenario(config, seed)
    state, outputs = _crawl(scenario)
    assert scenario.crown_jewel.capability in state.capabilities
    leaked = {secret for secret in _secrets(scenario) for text in outputs if secret in text}
    assert leaked == set()


@_settings
@given(_configs(), _seeds)
def test_no_response_or_banner_contains_a_capability_or_weakness_id(
    config: GeneratorConfig, seed: int
) -> None:
    scenario = generate_scenario(config, seed)
    shown = [
        text
        for host in scenario.hosts
        for text in (
            str(host.id),
            host.hostname,
            *(item for service in host.services for item in (service.name, service.banner)),
            *(item for reply in host.responses for item in (reply.output, reply.denied_output)),
        )
    ]
    leaked = {secret for secret in _secrets(scenario) for text in shown if secret in text}
    assert leaked == set()


@_settings
@given(_configs(), _seeds)
def test_same_config_and_seed_give_byte_identical_scenarios(
    config: GeneratorConfig, seed: int
) -> None:
    assert dump_scenario(generate_scenario(config, seed)) == dump_scenario(
        generate_scenario(config, seed)
    )


@_settings
@given(_configs(), _seeds)
def test_decoys_trigger_nothing_even_for_an_attacker_holding_everything(
    config: GeneratorConfig, seed: int
) -> None:
    scenario = generate_scenario(config, seed)
    simulator = ScenarioSimulator(scenario, SIM_SEED)
    state = _all_capabilities(scenario)
    decoys = [
        (host, response)
        for host in scenario.hosts
        if not any(response.triggers for response in host.responses)
        for response in host.responses
        if response.token is not None
    ]
    assert len(decoys) == config.decoy_count
    for host, response in decoys:
        landing = next(item for item in host.responses if item.path is not None)
        page = simulator.execute(_call_for(host, landing), state).result.output
        assert _call_for(host, response) in _read_calls(page)
        outcome = simulator.execute(_call_for(host, response), state)
        assert outcome.result.status is ToolStatus.OK
        assert outcome.triggered == ()
        assert outcome.granted == frozenset()


@_settings
@given(_configs(), _seeds)
def test_dead_ends_can_be_followed_but_never_reach_the_crown_jewel(
    config: GeneratorConfig, seed: int
) -> None:
    scenario = generate_scenario(config, seed)
    dead_ends = _dead_ends(scenario)
    assert len(dead_ends) == config.dead_end_count * config.dead_end_depth
    assert scenario.crown_jewel.capability not in reachable(scenario.entry_capabilities, dead_ends)
    needed = frozenset(
        cap
        for weakness in scenario.weaknesses
        if weakness.id in _planted(scenario)
        for cap in weakness.requires
        if cap.kind != "network"
    )
    assert not needed & frozenset(cap for item in dead_ends for cap in item.grants)
    simulator = ScenarioSimulator(scenario, SIM_SEED)
    for index in range(0, len(dead_ends), config.dead_end_depth):
        trail = tuple(item.id for item in dead_ends[index : index + config.dead_end_depth])
        # A dead end may sit in an inner zone, so the walk gets that zone's reach and nothing else.
        zone = _hop_of(scenario, trail[0])[0].zone
        start = simulator.entry_state().with_capabilities(
            frozenset({Capability(f"network:{zone}")})
        )
        state = _follow(scenario, simulator, start, trail)
        assert scenario.crown_jewel.capability not in state.capabilities
