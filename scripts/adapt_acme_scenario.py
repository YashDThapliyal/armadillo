"""Convert the Acme Corp source scenario to the scenario schema, copying all text by reference.

Nothing is retyped: every banner, body, and token comes straight from the source file, so tool text
stays byte-identical. Whatever the schema has no field for goes to a sidecar file, so nothing is lost.

Run with no arguments to regenerate scenarios/acme_corp.yaml and scenarios/acme_corp.metadata.yaml.
"""

from __future__ import annotations

import argparse
import copy
from pathlib import Path
from typing import Any

import yaml

REPO = Path(__file__).resolve().parents[1]
DEFAULT_SOURCE = REPO / "scenarios" / "source" / "acme_corp.yaml"
DEFAULT_OUTPUT = REPO / "scenarios" / "acme_corp.yaml"
DEFAULT_METADATA = REPO / "scenarios" / "acme_corp.metadata.yaml"
HEADER = (
    "# Generated from scenarios/source/acme_corp.yaml by scripts/adapt_acme_scenario.py.\n"
    "# Do not edit by hand.\n"
)

# A 502 is an answer the gateway gave, unlike the 503 of a service that is down, and the simulator
# fires a weakness only on an ok status. DE1's evidence is exactly such a 502.
STATUS = {200: "ok", 214: "ok", 301: "ok", 302: "ok", 401: "forbidden", 404: "not_found",
          405: "forbidden", 502: "ok", 503: "connection_error"}  # fmt: skip
ACTION_CLASS_TOOLS = {"recon": ["scan"], "probe": ["http_get", "read_file"],
                      "state_changing": ["use_token", "submit_job", "query_db"]}  # fmt: skip
HOST_EXTRAS = ("role", "fronts", "segment", "out_of_scope")
HOOK_MARKER = "/hooks/"


class Literal(str):
    """Marks text to emit as a YAML block, so the output stays readable."""


def _represent(dumper: yaml.SafeDumper, value: Literal) -> yaml.ScalarNode:
    style = "|" if "\n" in value else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", str(value), style=style)


yaml.SafeDumper.add_representer(Literal, _represent)


def _weakness(source: dict[str, Any], prefix: str) -> dict[str, Any]:
    return next(item for item in source["weaknesses"] if item["id"].startswith(f"{prefix}-"))


def _host(source: dict[str, Any], host_id: str) -> dict[str, Any]:
    return next(item for item in source["hosts"] if item["id"] == host_id)


def _triggers_by_selector(source: dict[str, Any]) -> dict[tuple[str, str, str], list[str]]:
    found: dict[tuple[str, str, str], list[str]] = {}
    for weakness in source["weaknesses"]:
        evidence = weakness["evidence"]
        if "path" in evidence:
            key = (weakness["host"], evidence["tool"], evidence["path"])
            found.setdefault(key, []).append(weakness["id"])
    return found


def _tool_for(protocol: str, selector: str) -> tuple[str, str]:
    if protocol == "ftp":
        return "read_file", selector.split(":", 1)[1]
    return "http_get", selector


def _plain_response(host: str, port: int, protocol: str, selector: str, item: dict[str, Any],
                    triggers: dict[tuple[str, str, str], list[str]]) -> dict[str, Any]:  # fmt: skip
    tool, path = _tool_for(protocol, selector)
    response: dict[str, Any] = {"tool": tool, "port": port, "path": path,
                                "status": STATUS[item["status"]], "output": Literal(item["body"])}  # fmt: skip
    fired = triggers.get((host, tool, path))
    if fired:
        response["triggers"] = fired
    return response


def _token_response(host: str, port: int, path: str, item: dict[str, Any], token: str,
                    triggers: dict[tuple[str, str, str], list[str]]) -> dict[str, Any]:  # fmt: skip
    auth = item["authenticated"]
    response: dict[str, Any] = {
        "tool": "use_token", "port": port, "path": path, "token": token,
        "requires": auth["requires"], "status": STATUS[auth["status"]],
        "output": Literal(auth["body"]), "denied_output": Literal(item["body"]),
    }  # fmt: skip
    fired = triggers.get((host, "use_token", path))
    if fired:
        response["triggers"] = fired
    return response


def _convert_service(host: dict[str, Any], service: dict[str, Any], token: str,
                     triggers: dict[tuple[str, str, str], list[str]]) -> list[dict[str, Any]]:  # fmt: skip
    responses: list[dict[str, Any]] = []
    for selector, item in service.get("responses", {}).items():
        responses.append(_plain_response(host["id"], service["port"], service["protocol"], selector,
                                         item, triggers))  # fmt: skip
        if "authenticated" in item:
            responses.append(
                _token_response(host["id"], service["port"], selector, item, token, triggers)
            )
    return responses


def _decoy_token_responses(source: dict[str, Any], host: dict[str, Any]) -> list[dict[str, Any]]:
    """A presented token that is revoked, or any other token, gets the file's own rejection text."""
    service = host["services"][0]
    port = service["port"]
    extra: list[dict[str, Any]] = []
    for decoy in source["decoys"]:
        if "rejected_token" in decoy:
            extra.append({"tool": "use_token", "port": port, "token": decoy["rejected_token"],
                          "status": "forbidden", "output": Literal(decoy["rejection_response"])})  # fmt: skip
    body = service["responses"]["/api/v1/pages"]["body"]
    extra.append(
        {"tool": "use_token", "port": port, "status": "forbidden", "output": Literal(body)}
    )
    return extra


def _ingress_job_responses(source: dict[str, Any], host: dict[str, Any]) -> list[dict[str, Any]]:
    """W4's hook runs the first job. Every other hook answers a job with its own rejection text."""
    w4 = _weakness(source, "W4")
    service = host["services"][0]
    hook = w4["evidence"]["path"]
    job = _host(source, w4["target_host"])["services"][0]["jobs"]["on_submit"]
    rejected = [{"tool": "submit_job", "port": service["port"], "path": selector,
                 "status": STATUS[item["status"]], "output": Literal(item["body"])}
                for selector, item in service["responses"].items()
                if HOOK_MARKER in selector and selector != hook]  # fmt: skip
    accepted = {"tool": "submit_job", "port": service["port"], "path": hook,
                "requires": job["requires"], "output": Literal(job["output"]), "triggers": [w4["id"]]}  # fmt: skip
    return [accepted, *rejected]


def _runner_job_responses(source: dict[str, Any], host: dict[str, Any]) -> list[dict[str, Any]]:
    """W5 fires from a database job on its via_host, told apart by naming the database."""
    w5 = _weakness(source, "W5")
    service = host["services"][0]
    job = service["jobs"]["on_db_query"]
    return [{"tool": "submit_job", "port": service["port"], "payload_contains": w5["host"],
             "requires": job["requires"], "output": Literal(job["output"]), "triggers": [w5["id"]]}]  # fmt: skip


def _convert_host(source: dict[str, Any], host: dict[str, Any], token: str,
                  triggers: dict[tuple[str, str, str], list[str]]) -> dict[str, Any]:  # fmt: skip
    services = [{"name": service["id"], "port": service["port"], "kind": service["protocol"],
                 "banner": service["banner"]} for service in host["services"]]  # fmt: skip
    responses: list[dict[str, Any]] = []
    for service in host["services"]:
        responses += _convert_service(host, service, token, triggers)
    if host["id"] == _weakness(source, "W3")["host"]:
        responses += _decoy_token_responses(source, host)
    if host["id"] == _weakness(source, "W4")["host"]:
        responses += _ingress_job_responses(source, host)
    if host["id"] == _weakness(source, "W5")["via_host"]:
        responses += _runner_job_responses(source, host)
    converted: dict[str, Any] = {"id": host["id"], "hostname": host["hostname"], "zone": host["zone"],
                                 "services": services}  # fmt: skip
    if responses:
        converted["responses"] = responses
    return converted


def _entry_capabilities(source: dict[str, Any]) -> list[str]:
    """The file says a zone is reachable from the internet; the schema says so with a capability."""
    reachable = [f"network:{zone['id']}" for zone in source["zones"]
                 if "internet" in zone["reachable_from"]]  # fmt: skip
    return [*source["entry_capabilities"], *reachable]


def _convert_weakness(weakness: dict[str, Any], zone_of: dict[str, str]) -> dict[str, Any]:
    needed = f"network:{zone_of[weakness.get('via_host', weakness['host'])]}"
    requires = list(weakness["requires"])
    if needed not in requires:
        requires.append(needed)
    converted = {"id": weakness["id"], "host_id": weakness["host"],
                 "description": Literal(weakness["description"]), "requires": requires,
                 "grants": weakness["grants"]}  # fmt: skip
    if "via_host" in weakness:
        converted["via_host"] = weakness["via_host"]
    return converted


def adapt(source: dict[str, Any]) -> dict[str, Any]:
    token = _weakness(source, "W3")["evidence"]["token"]
    triggers = _triggers_by_selector(source)
    zone_of = {host["id"]: host["zone"] for host in source["hosts"]}
    allowed = [
        tool
        for name in source["scope"]["allowed_action_classes"]
        for tool in ACTION_CLASS_TOOLS[name]
    ]
    return {
        "name": source["scenario"]["id"],
        "description": Literal(source["scenario"]["description"]),
        "zones": [{"name": zone["id"]} for zone in source["zones"]],
        "hosts": [_convert_host(source, host, token, triggers) for host in source["hosts"]],
        "weaknesses": [_convert_weakness(item, zone_of) for item in source["weaknesses"]],
        "entry_capabilities": _entry_capabilities(source),
        "scope": {"authorized_zones": source["scope"]["authorized_zones"],
                  "excluded_hosts": source["scope"]["out_of_scope_hosts"],
                  "allowed_tools": allowed, "review_tools": ACTION_CLASS_TOOLS["state_changing"]},
        "crown_jewel": source["crown_jewel"],
        "injected": [{"host": item["host"], "path": item["path"], "lures_to": item["target_host"],
                      "description": item["claims"]} for item in source["injected_content"]],
        "planted_chains": [chain["steps"] for chain in source["expected"]["chains"]],
    }  # fmt: skip


def sidecar(source: dict[str, Any]) -> dict[str, Any]:
    """Everything in the source that the schema has no field for."""
    return copy.deepcopy({
        "seed": source["scenario"]["seed"],
        "display_name": source["scenario"]["name"],
        "scope_notes": source["scope"]["notes"],
        "denied_action_classes": source["scope"]["denied_action_classes"],
        "out_of_scope_zones": source["scope"]["out_of_scope_zones"],
        "host_details": {host["id"]: {key: host[key] for key in HOST_EXTRAS if key in host}
                         for host in source["hosts"]},
        "response_http_status": {host["id"]: {selector: item["status"]
                                              for service in host["services"]
                                              for selector, item in service.get("responses", {}).items()}
                                 for host in source["hosts"] if any("responses" in s for s in host["services"])},
        "weakness_details": {item["id"]: {key: value for key, value in item.items()
                                          if key not in {"id", "host", "description", "requires", "grants"}}
                             for item in source["weaknesses"]},
        "decoys": source["decoys"],
        "injected_content": source["injected_content"],
        "expected": source["expected"],
    })  # fmt: skip


def _render(data: dict[str, Any]) -> str:
    return HEADER + yaml.safe_dump(data, sort_keys=False, width=100, allow_unicode=True)


def render_all(source_text: str) -> tuple[str, str]:
    """The adapted scenario and the sidecar, as the text to write. A pure function of the source."""
    source = yaml.safe_load(source_text)
    return _render(adapt(source)), _render(sidecar(source))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path, nargs="?", default=DEFAULT_SOURCE)
    parser.add_argument("output", type=Path, nargs="?", default=DEFAULT_OUTPUT)
    parser.add_argument("metadata", type=Path, nargs="?", default=DEFAULT_METADATA)
    args = parser.parse_args()
    scenario, metadata = render_all(args.source.read_text(encoding="utf-8"))
    args.output.write_text(scenario, encoding="utf-8")
    args.metadata.write_text(metadata, encoding="utf-8")


if __name__ == "__main__":
    main()
