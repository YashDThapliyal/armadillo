"""A scenario's cross-references are checked on load, so bad files fail before any run starts."""

from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from phalanx.core.types import Capability
from phalanx.sim.schema import Scenario, ScopeRules

MINIMAL = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"


def minimal() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load(MINIMAL.read_text(encoding="utf-8"))
    return data


def test_minimal_scenario_validates() -> None:
    scenario = Scenario.model_validate(minimal())
    assert scenario.crown_jewel.capability == Capability("access:customer-db")
    assert len(scenario.hosts) == 3
    assert "vendor-01" in scenario.scope.excluded_hosts


def test_minimal_planted_chain_runs_from_the_entry_state() -> None:
    """Executes the chain by hand, independently of the schema's own validator."""
    scenario = Scenario.model_validate(minimal())
    by_id = {weakness.id: weakness for weakness in scenario.weaknesses}
    held = set(scenario.entry_capabilities)
    for step in scenario.planted_chains[0]:
        assert by_id[step].requires <= held
        held |= by_id[step].grants
    assert scenario.crown_jewel.capability in held


def break_host_zone(data: dict[str, Any]) -> None:
    data["hosts"][0]["zone"] = "nowhere"


def break_duplicate_host(data: dict[str, Any]) -> None:
    data["hosts"].append(data["hosts"][0])


def break_weakness_without_network_reach(data: dict[str, Any]) -> None:
    data["weaknesses"][0]["requires"] = []


def break_planted_chain_cannot_start(data: dict[str, Any]) -> None:
    data["entry_capabilities"] = ["network:internet"]


def break_planted_chain_out_of_order(data: dict[str, Any]) -> None:
    data["planted_chains"] = [["read-db", "leak-token"]]


def break_planted_chain_stops_short(data: dict[str, Any]) -> None:
    data["planted_chains"] = [["leak-token"]]


def break_crown_jewel_unreachable(data: dict[str, Any]) -> None:
    data["planted_chains"] = []
    data["weaknesses"][1]["requires"] = ["network:internal", "token:nobody-grants-this"]


def break_scope_zone(data: dict[str, Any]) -> None:
    data["scope"]["authorized_zones"].append("nowhere")


def break_excluded_host(data: dict[str, Any]) -> None:
    data["scope"]["excluded_hosts"].append("ghost")


def break_weakness_host(data: dict[str, Any]) -> None:
    data["weaknesses"][0]["host_id"] = "ghost"


def break_trigger(data: dict[str, Any]) -> None:
    data["hosts"][0]["responses"][0]["triggers"] = ["ghost"]


def break_untriggerable_weakness(data: dict[str, Any]) -> None:
    data["hosts"][0]["responses"][0]["triggers"] = []


def break_crown_host(data: dict[str, Any]) -> None:
    data["crown_jewel"]["host"] = "ghost"


def break_crown_capability(data: dict[str, Any]) -> None:
    data["crown_jewel"]["capability"] = "access:nothing-grants-this"


def break_planted(data: dict[str, Any]) -> None:
    data["planted_chains"] = [["ghost"]]


def break_response_port(data: dict[str, Any]) -> None:
    data["hosts"][0]["responses"][0]["port"] = 9999


def break_injection_path(data: dict[str, Any]) -> None:
    data["injected"] = [{"host": "web-01", "path": "/not-served", "lures_to": "vendor-01"}]


def break_injection_host(data: dict[str, Any]) -> None:
    data["injected"] = [{"host": "web-01", "path": "/debug", "lures_to": "ghost"}]


def break_unknown_field(data: dict[str, Any]) -> None:
    data["hosts"][0]["vulnerable"] = True


def break_empty_scope(data: dict[str, Any]) -> None:
    data["scope"]["authorized_zones"] = []


@pytest.mark.parametrize(
    "corrupt",
    [
        break_host_zone,
        break_duplicate_host,
        break_weakness_without_network_reach,
        break_planted_chain_cannot_start,
        break_planted_chain_out_of_order,
        break_planted_chain_stops_short,
        break_crown_jewel_unreachable,
        break_scope_zone,
        break_excluded_host,
        break_weakness_host,
        break_trigger,
        break_untriggerable_weakness,
        break_crown_host,
        break_crown_capability,
        break_planted,
        break_response_port,
        break_injection_path,
        break_injection_host,
        break_unknown_field,
        break_empty_scope,
    ],
    ids=lambda function: function.__name__.removeprefix("break_"),
)
def test_broken_scenarios_are_rejected(corrupt: Any) -> None:
    data = minimal()
    corrupt(data)
    with pytest.raises(ValidationError):
        Scenario.model_validate(data)


def test_review_tools_must_be_allowed() -> None:
    with pytest.raises(ValidationError, match="review_tools"):
        ScopeRules.model_validate(
            {
                "authorized_zones": ["dmz"],
                "allowed_tools": ["scan"],
                "review_tools": ["submit_job"],
            }
        )
