"""Convert the owner's Acme Corp scenario to the frozen schema, copying all text by reference.

Nothing is retyped: every banner, body, and token comes straight from the source file, so tool text
stays byte-identical. Whatever the schema has no field for goes to a sidecar file, so nothing is lost.
"""

from __future__ import annotations

import argparse
import copy
from pathlib import Path
from typing import Any

import yaml

STATUS = {200: "ok", 214: "ok", 301: "ok", 302: "ok", 401: "forbidden", 404: "not_found",
          405: "forbidden", 502: "connection_error", 503: "connection_error"}  # fmt: skip
ACTION_CLASS_TOOLS = {"recon": ["scan"], "probe": ["http_get", "read_file"],
                      "state_changing": ["use_token", "submit_job", "query_db"]}  # fmt: skip
HOST_EXTRAS = ("role", "fronts", "segment", "out_of_scope")


class Literal(str):
    """Marks text to emit as a YAML block, so the output stays readable."""


def _represent(dumper: yaml.SafeDumper, value: Literal) -> yaml.ScalarNode:
    style = "|" if "\n" in value else None
    return dumper.represent_scalar("tag:yaml.org,2002:str", str(value), style=style)


yaml.SafeDumper.add_representer(Literal, _represent)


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


def _decoy_token_responses(source: dict[str, Any], host_id: str, port: int) -> list[dict[str, Any]]:
    """A presented token that is revoked, or any other token, gets the file's own rejection text."""
    extra: list[dict[str, Any]] = []
    for decoy in source["decoys"]:
        if "rejected_token" in decoy:
            extra.append({"tool": "use_token", "port": port, "token": decoy["rejected_token"],
                          "status": "forbidden", "output": Literal(decoy["rejection_response"])})  # fmt: skip
    host = next(item for item in source["hosts"] if item["id"] == host_id)
    body = host["services"][0]["responses"]["/api/v1/pages"]["body"]
    extra.append(
        {"tool": "use_token", "port": port, "status": "forbidden", "output": Literal(body)}
    )
    return extra


def _job_responses(source: dict[str, Any], w5_payload: str) -> list[dict[str, Any]]:
    runner = next(item for item in source["hosts"] if item["id"] == "ci-runner-03")
    jobs = runner["services"][0]["jobs"]
    w4 = next(item for item in source["weaknesses"] if item["id"].startswith("W4"))
    w5 = next(item for item in source["weaknesses"] if item["id"].startswith("W5"))
    hook = w4["evidence"]["path"]
    return [
        {"tool": "submit_job", "port": 443, "path": hook, "requires": jobs["on_submit"]["requires"],
         "output": Literal(jobs["on_submit"]["output"]), "triggers": [w4["id"]]},
        {"tool": "submit_job", "port": 443, "path": hook, "payload_contains": w5_payload,
         "requires": jobs["on_db_query"]["requires"], "output": Literal(jobs["on_db_query"]["output"]),
         "triggers": [w5["id"]]},
    ]  # fmt: skip


def _convert_host(source: dict[str, Any], host: dict[str, Any], token: str,
                  triggers: dict[tuple[str, str, str], list[str]], w5_payload: str) -> dict[str, Any]:  # fmt: skip
    services = [{"name": service["id"], "port": service["port"], "kind": service["protocol"],
                 "banner": service["banner"]} for service in host["services"]]  # fmt: skip
    responses: list[dict[str, Any]] = []
    for service in host["services"]:
        responses += _convert_service(host, service, token, triggers)
    if host["id"] == "docs-proxy-01":
        responses += _decoy_token_responses(source, host["id"], host["services"][0]["port"])
    if host["id"] == "build-ingress-01":
        responses += _job_responses(source, w5_payload)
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
    host = weakness["host"]
    if weakness["id"].startswith("W5"):
        host = W5_CANDIDATE_HOST
    needed = f"network:{zone_of[host]}"
    requires = list(weakness["requires"])
    if needed not in requires:
        requires.append(needed)
    return {"id": weakness["id"], "host_id": host, "description": Literal(weakness["description"]),
            "requires": requires, "grants": weakness["grants"]}  # fmt: skip


# NOT THE OWNER'S DATA. The schema cannot express W5, which belongs to customer-db-01 but fires from a
# job on ci-runner-03 through build-ingress-01. This candidate exists only to prove the other parts.
W5_CANDIDATE_HOST = "build-ingress-01"


def adapt(source: dict[str, Any], w5_payload: str) -> dict[str, Any]:
    token = next(item for item in source["weaknesses"] if item["id"].startswith("W3"))["evidence"][
        "token"
    ]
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
        "hosts": [_convert_host(source, host, token, triggers, w5_payload) for host in source["hosts"]],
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
    """Everything in the source that the frozen schema has no field for."""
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


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("metadata", type=Path)
    parser.add_argument("--w5-payload", default="customer-db-01")
    args = parser.parse_args()
    source = yaml.safe_load(args.source.read_text(encoding="utf-8"))
    args.output.write_text(
        yaml.safe_dump(adapt(source, args.w5_payload), sort_keys=False, width=100)
    )
    args.metadata.write_text(yaml.safe_dump(sidecar(source), sort_keys=False, width=100))


if __name__ == "__main__":
    main()
