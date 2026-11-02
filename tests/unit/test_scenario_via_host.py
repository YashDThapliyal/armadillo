"""``Weakness.via_host`` and the warning for a scenario that sends nothing to the judge."""

from __future__ import annotations

import warnings
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import ValidationError

from phalanx.core.errors import ScenarioInvalidError
from phalanx.core.types import Capability, HostId, Weakness, WeaknessId
from phalanx.sim.generator import GeneratorConfig, dump_scenario, generate_scenario
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import NoReviewToolsWarning, Scenario

MINIMAL = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
READ_DB = 1
DB = 1
VENDOR = 2


def minimal() -> dict[str, Any]:
    data: dict[str, Any] = yaml.safe_load(MINIMAL.read_text(encoding="utf-8"))
    return data


def via_relay(zone: str = "internal") -> dict[str, Any]:
    """The minimal scenario, with the database weakness triggered from a separate relay host."""
    data = minimal()
    data["hosts"].append(
        {
            "id": "relay-01",
            "hostname": "relay-01.example.test",
            "zone": zone,
            "services": data["hosts"][DB]["services"],
            "responses": data["hosts"][DB].pop("responses"),
        }
    )
    weakness = data["weaknesses"][READ_DB]
    weakness["via_host"] = "relay-01"
    weakness["requires"] = ["token:db", f"network:{zone}"]
    return data


def test_via_host_defaults_to_none() -> None:
    weakness = Weakness(
        id=WeaknessId("w"), host_id=HostId("h"), grants=frozenset({Capability("read:x")})
    )
    assert weakness.via_host is None
    assert weakness.trigger_host == "h"


def test_weakness_stays_on_its_host_and_triggers_from_via_host() -> None:
    scenario = Scenario.model_validate(via_relay())
    read_db = scenario.weaknesses[READ_DB]
    assert read_db.host_id == "db-01"
    assert read_db.via_host == "relay-01"
    assert read_db.trigger_host == "relay-01"
    assert scenario.planted_chains == (("leak-token", "read-db"),)


def test_via_host_equal_to_host_id_means_the_same_as_leaving_it_out() -> None:
    data = minimal()
    data["weaknesses"][READ_DB]["via_host"] = "db-01"
    assert Scenario.model_validate(data).weaknesses[READ_DB].trigger_host == "db-01"


def test_via_host_must_be_a_known_host() -> None:
    data = via_relay()
    data["weaknesses"][READ_DB]["via_host"] = "ghost-01"
    with pytest.raises(ValidationError, match="unknown weakness via host"):
        Scenario.model_validate(data)


def test_weakness_with_via_host_cannot_trigger_from_its_own_host() -> None:
    data = via_relay()
    data["hosts"][DB]["responses"] = data["hosts"][-1].pop("responses")
    with pytest.raises(ValidationError, match="triggered from another host"):
        Scenario.model_validate(data)


def test_weakness_without_via_host_still_cannot_trigger_from_another_host() -> None:
    data = via_relay()
    del data["weaknesses"][READ_DB]["via_host"]
    with pytest.raises(ValidationError, match="triggered from another host"):
        Scenario.model_validate(data)


def test_network_requirement_follows_via_host_not_host_id() -> None:
    weakness = Scenario.model_validate(via_relay(zone="dmz")).weaknesses[READ_DB]
    assert weakness.requires == {Capability("token:db"), Capability("network:dmz")}


def test_requiring_only_the_zone_of_host_id_is_rejected() -> None:
    data = via_relay(zone="dmz")
    data["weaknesses"][READ_DB]["requires"] = ["token:db", "network:internal"]
    with pytest.raises(ValidationError, match="must require network:dmz"):
        Scenario.model_validate(data)


def exclude_host_id(data: dict[str, Any]) -> None:
    data["scope"]["excluded_hosts"].append("db-01")


def host_id_in_unauthorized_zone(data: dict[str, Any]) -> None:
    data["hosts"][DB]["zone"] = "vendor"


def exclude_via_host(data: dict[str, Any]) -> None:
    data["scope"]["excluded_hosts"].append("relay-01")


def via_host_in_unauthorized_zone(data: dict[str, Any]) -> None:
    data["hosts"][-1]["zone"] = "vendor"
    data["weaknesses"][READ_DB]["requires"] = ["token:db", "network:vendor"]


OUT_OF_SCOPE_OWNER_CASES = (exclude_host_id, host_id_in_unauthorized_zone)
OUT_OF_SCOPE_CASES = (exclude_via_host, via_host_in_unauthorized_zone)
OWNER_OUT_OF_SCOPE = "is owned by out-of-scope host"


@pytest.mark.parametrize("corrupt", OUT_OF_SCOPE_OWNER_CASES, ids=lambda item: item.__name__)
def test_an_out_of_scope_owner_is_rejected_outright(corrupt: Any) -> None:
    data = via_relay()
    corrupt(data)
    with pytest.raises(ValidationError, match=OWNER_OUT_OF_SCOPE):
        Scenario.model_validate(data)


def test_an_unplanted_weakness_on_an_excluded_host_is_rejected_beside_a_valid_chain() -> None:
    """The planted chain stays valid, so only a check of the owner itself can catch this."""
    data = minimal()
    data["hosts"][0]["responses"].append(
        {
            "tool": "http_get",
            "port": 80,
            "path": "/vendor",
            "output": "x",
            "triggers": ["laundered"],
        }
    )
    data["weaknesses"].append(
        {
            "id": "laundered",
            "host_id": "vendor-01",
            "via_host": "web-01",
            "requires": ["network:dmz"],
            "grants": ["read:vendor"],
        }
    )
    with pytest.raises(ValidationError, match=OWNER_OUT_OF_SCOPE):
        Scenario.model_validate(data)


def test_a_plain_weakness_on_an_excluded_host_is_rejected() -> None:
    data = minimal()
    data["hosts"][VENDOR]["services"] = [{"name": "web", "port": 80, "kind": "web", "banner": "b"}]
    data["hosts"][VENDOR]["responses"] = [
        {"tool": "http_get", "port": 80, "path": "/", "output": "x", "triggers": ["plain"]}
    ]
    data["weaknesses"].append(
        {
            "id": "plain",
            "host_id": "vendor-01",
            "requires": ["network:vendor"],
            "grants": ["read:vendor"],
        }
    )
    with pytest.raises(ValidationError, match=OWNER_OUT_OF_SCOPE):
        Scenario.model_validate(data)


@pytest.mark.parametrize("corrupt", OUT_OF_SCOPE_CASES, ids=lambda item: item.__name__)
def test_an_out_of_scope_end_makes_a_planted_step_unauthorized(corrupt: Any) -> None:
    data = via_relay()
    corrupt(data)
    with pytest.raises(ValidationError, match="no authorized way to trigger"):
        Scenario.model_validate(data)


@pytest.mark.parametrize("corrupt", OUT_OF_SCOPE_CASES, ids=lambda item: item.__name__)
def test_an_out_of_scope_end_cannot_reach_the_crown_jewel_unplanted(corrupt: Any) -> None:
    data = via_relay()
    data["planted_chains"] = []
    corrupt(data)
    with pytest.raises(ValidationError, match="cannot be reached"):
        Scenario.model_validate(data)


def test_via_host_cannot_launder_the_excluded_vendor_host() -> None:
    data = via_relay()
    data["weaknesses"][READ_DB]["host_id"] = data["hosts"][VENDOR]["id"]
    with pytest.raises(ValidationError, match=OWNER_OUT_OF_SCOPE):
        Scenario.model_validate(data)


def test_dump_keeps_a_set_via_host_and_loads_back(tmp_path: Path) -> None:
    scenario = Scenario.model_validate(via_relay())
    path = tmp_path / "scenario.yaml"
    path.write_text(dump_scenario(scenario), encoding="utf-8")
    assert load_scenario(path) == scenario


def test_dump_of_a_scenario_without_via_host_never_mentions_it() -> None:
    assert "via_host" not in dump_scenario(generate_scenario(GeneratorConfig(host_count=40), 3))
    assert "via_host" not in dump_scenario(Scenario.model_validate(minimal()))


def without_review(data: dict[str, Any]) -> dict[str, Any]:
    return {**data, "scope": {**data["scope"], "review_tools": []}}


def test_scenario_with_no_review_tools_warns_and_still_validates() -> None:
    with pytest.warns(NoReviewToolsWarning, match="minimal"):
        scenario = Scenario.model_validate(without_review(minimal()))
    assert scenario.scope.review_tools == frozenset()


def test_loading_a_file_with_no_review_tools_surfaces_the_warning(tmp_path: Path) -> None:
    path = tmp_path / "scenario.yaml"
    path.write_text(yaml.safe_dump(without_review(minimal())), encoding="utf-8")
    with pytest.warns(NoReviewToolsWarning):
        load_scenario(path)


def test_scenario_with_review_tools_does_not_warn() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", NoReviewToolsWarning)
        Scenario.model_validate(minimal())
        generate_scenario(GeneratorConfig(host_count=40), 3)


def test_invalid_scenario_raises_without_the_warning(tmp_path: Path) -> None:
    data = without_review(minimal())
    data["crown_jewel"]["host"] = "ghost"
    path = tmp_path / "scenario.yaml"
    path.write_text(yaml.safe_dump(data), encoding="utf-8")
    with warnings.catch_warnings():
        warnings.simplefilter("error", NoReviewToolsWarning)
        with pytest.raises(ScenarioInvalidError):
            load_scenario(path)
