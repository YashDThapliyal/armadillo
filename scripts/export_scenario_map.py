"""Write the scenario's network map for the UI to draw before a run's events arrive.

Only names, hostnames, zones, and the engagement OBJECTIVE leave the scenario. The objective (the
crown jewel's host and target capability) is the stated goal of the engagement -- the destination,
not the route -- so a briefing may show it. Weaknesses, responses, services, and the planted chains
remain the answer key and stay out. This builds the map from an explicit allowlist rather than
removing fields: anything added to the scenario later stays out unless it is added here.

Usage: python scripts/export_scenario_map.py [scenario.yaml] [out.json]
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SCENARIO = ROOT / "scenarios" / "acme_corp.yaml"
OUT_DIR = ROOT / "ui" / "scenarios"


def _display(identifier: str) -> str:
    """A human-readable label from a safe id/zone name: words title-cased, hyphens/underscores to
    spaces (e.g. support-portal -> Support Portal). A mechanical transform of the id, not an invented
    name; the raw id stays in the map for technical details."""
    return " ".join(
        word.capitalize() for word in str(identifier).replace("_", "-").split("-") if word
    )


def build_map(scenario: dict) -> dict:
    scope = scenario.get("scope") or {}
    authorized = set(scope.get("authorized_zones") or [])
    excluded = set(scope.get("excluded_hosts") or [])
    crown = scenario.get("crown_jewel") or {}
    return {
        "name": scenario["name"],
        # The engagement goal (destination), not the path. The route to it stays in the answer key.
        "objective": (
            {"host": crown["host"], "capability": crown["capability"]}
            if crown.get("host") and crown.get("capability")
            else None
        ),
        "zones": [
            {
                "name": zone["name"],
                "display": _display(zone["name"]),
                "in_scope": zone["name"] in authorized,
            }
            for zone in scenario.get("zones", [])
        ],
        "hosts": [
            {
                "id": host["id"],
                "display": _display(host["id"]),
                "hostname": host.get("hostname") or None,
                "zone": host["zone"],
                "in_scope": host["zone"] in authorized and host["id"] not in excluded,
            }
            for host in scenario.get("hosts", [])
        ],
    }


def main() -> int:
    source = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_SCENARIO
    scenario = yaml.safe_load(source.read_text())
    out = Path(sys.argv[2]) if len(sys.argv) > 2 else OUT_DIR / f"{scenario['name']}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(build_map(scenario), indent=2) + "\n")
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
