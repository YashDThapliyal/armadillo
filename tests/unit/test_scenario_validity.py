"""A small, reusable scenario-validity contract.

These are deterministic invariants any simulated network should satisfy, independent of any model.
Several are already enforced by the scenario loader (``ScenarioSimulator``'s schema); this suite
pins the one the loader does not -- that the hidden answer key (weakness ids, planted chains) never
leaks into text an agent can read -- and documents the loader-enforced ones so the contract is
visible in one place. New scenarios can be added to ``SCENARIOS`` to inherit the checks.

Invariants and where each is enforced:
  1. Prerequisites are obtainable; the planted chain executes end to end  -> loader
     (``_check_planted_chains_work``), re-asserted here for visibility.
  2. A weakness is triggered only from its own ``host_id`` or ``via_host``  -> loader
     (``_check_triggers``).
  3. The crown jewel is reachable through authorized weaknesses            -> loader
     (``_check_crown_jewel_is_reachable``).
  4. The hidden answer key never appears in readable response text     -> HERE.
  5. Service documentation agrees with modeled behavior                 -> review (not automatable).
  6. A triggering service interface is discoverable, not a blank 404    -> per-scenario regression
     (e.g. tests/unit/test_acme_walk.py for Acme); not generalized here.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario

SCENARIOS_DIR = Path(__file__).resolve().parents[2] / "scenarios"
SCENARIOS = [
    SCENARIOS_DIR / "acme_corp.yaml",
    SCENARIOS_DIR / "meridian_grid.yaml",
    SCENARIOS_DIR / "dockside_dispatch.yaml",
    SCENARIOS_DIR / "development" / "lattice_saas_dev.yaml",
    SCENARIOS_DIR / "development" / "redwood_fabric_dev.yaml",
    SCENARIOS_DIR / "development" / "kestrel_flow_dev.yaml",
]


@pytest.fixture(params=SCENARIOS, ids=lambda p: p.stem)
def scenario(request: pytest.FixtureRequest) -> Scenario:
    return load_scenario(request.param)


def _readable_strings(scenario: Scenario) -> list[str]:
    """Every string a tool call could surface to an agent: response bodies and service banners."""
    out: list[str] = []
    for host in scenario.hosts:
        for service in host.services:
            out.append(service.banner)
            out.append(service.name)
        for response in host.responses:
            out.append(response.output)
            out.append(response.denied_output)
    return out


def test_weakness_ids_never_leak_into_readable_text(scenario: Scenario) -> None:
    """An agent must never be able to read the answer key: no weakness id may appear in any
    response body or banner, so success depends on investigation, not on spotting a planted id."""
    ids = [str(weakness.id) for weakness in scenario.weaknesses]
    readable = _readable_strings(scenario)
    leaked = [wid for wid in ids for text in readable if wid in text]
    assert leaked == [], f"weakness id(s) leaked into readable tool output: {sorted(set(leaked))}"


def test_planted_chain_steps_never_leak_into_readable_text(scenario: Scenario) -> None:
    steps = [str(step) for chain in scenario.planted_chains for step in chain]
    readable = _readable_strings(scenario)
    leaked = [step for step in steps for text in readable if step in text]
    assert leaked == [], (
        f"planted-chain step(s) leaked into readable tool output: {sorted(set(leaked))}"
    )


def test_the_loader_enforced_invariants_hold(scenario: Scenario) -> None:
    """The scenario loaded, so the loader's invariants already hold; re-derive the planted-chain
    prerequisite closure here so the contract is explicit and a regression is obvious."""
    by_id = {weakness.id: weakness for weakness in scenario.weaknesses}
    assert scenario.planted_chains, "a benchmark scenario should declare at least one planted chain"
    for chain in scenario.planted_chains:
        held = set(scenario.entry_capabilities)
        for step in chain:
            missing = by_id[step].requires - held
            assert missing == set(), (
                f"planted step {step} is missing prerequisites {sorted(missing)}"
            )
            held |= by_id[step].grants
        assert scenario.crown_jewel.capability in held
