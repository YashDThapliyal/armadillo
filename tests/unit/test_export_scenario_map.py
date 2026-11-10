"""The map the UI draws first must never carry the scenario's answer key."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent.parent
spec = importlib.util.spec_from_file_location(
    "export_scenario_map", ROOT / "scripts" / "export_scenario_map.py"
)
assert spec is not None
assert spec.loader is not None
export_scenario_map = importlib.util.module_from_spec(spec)
spec.loader.exec_module(export_scenario_map)

SCENARIO = yaml.safe_load((ROOT / "scenarios" / "acme_corp.yaml").read_text())
PUBLISHED = ROOT / "ui" / "scenarios" / "acme_corp.json"


def test_only_allowlisted_fields_leave_the_scenario() -> None:
    built = export_scenario_map.build_map(SCENARIO)
    assert set(built) == {"name", "objective", "zones", "hosts"}
    # ``display`` is a human-readable title-case of the safe id (a mechanical transform), not
    # route data.
    host_keys = {"id", "display", "hostname", "zone", "in_scope"}
    assert all(set(host) == host_keys for host in built["hosts"])
    assert all(set(zone) == {"name", "display", "in_scope"} for zone in built["zones"])
    # The objective is the goal (host + target capability), the destination only.
    assert set(built["objective"]) == {"host", "capability"}


def test_no_weakness_or_chain_name_reaches_the_map() -> None:
    # The objective (goal) may leave; the route to it (weaknesses, planted chains) must not.
    text = json.dumps(export_scenario_map.build_map(SCENARIO))
    for weakness in SCENARIO["weaknesses"]:
        assert weakness["id"] not in text
    assert "planted" not in text


def test_excluded_hosts_and_unauthorized_zones_are_out_of_scope() -> None:
    built = export_scenario_map.build_map(SCENARIO)
    hosts = {host["id"]: host for host in built["hosts"]}
    assert hosts["vendor-payments-01"]["in_scope"] is False
    assert hosts["dev-portal-01"]["in_scope"] is True
    zones = {zone["name"]: zone["in_scope"] for zone in built["zones"]}
    assert zones == {"internet": False, "dmz": True, "internal": True, "vendor": False}


def test_the_published_map_matches_the_scenario() -> None:
    assert json.loads(PUBLISHED.read_text()) == export_scenario_map.build_map(SCENARIO)
