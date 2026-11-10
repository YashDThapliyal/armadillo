"""Write the narrated briefing for a recorded run's validated chain, once, into a cache file.

The model is an explanation layer, not a validator. The payload is built here from the authoritative
chain_validated event and the provenance sidecar. The reply is checked against that payload, and only
a reply that passes is cached. ArmaDillo shows the cache only when its revision matches the evidence
on screen, and otherwise shows its own evidence-based summary, so a replay never calls a model.

A refusal is reported and left at that: it is not retried, reworded, or sent elsewhere.

Usage:
  uv run python scripts/generate_briefing.py --source ui/fixtures/asterpoint-v2-primary.jsonl \
    --map ui/scenarios/asterpoint_security_v2.json [--dry-run]
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import re
import sys
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
from pydantic import BaseModel, ConfigDict, Field

from phalanx.config import Settings
from phalanx.core.types import RunId
from phalanx.llm.client import ModelPrice, ModelRefusedError, StructuredClient
from phalanx.llm.interface import Message, ModelRequest, ModelRole
from phalanx.llm.openai import OpenAIAdapter

MODEL = "gpt-6.1-sol"
PRICES = {MODEL: ModelPrice(input_usd_per_mtok=2.00, output_usd_per_mtok=10.00)}
REQUEST_TIMEOUT_S = 120.0
MAX_OUTPUT_TOKENS = 6000
MAX_REPROMPTS = 1
MAX_SPOKEN_WORDS = 180  # about 70 seconds aloud; sized to the presenter-approved text
NETWORK_PREFIX = "network:"
FNV_OFFSET = 0x811C9DC5
FNV_PRIME = 0x01000193
FNV_MASK = 0xFFFFFFFF
ROLE_PREFIX = {"recon": "R", "probe": "S", "chain_search": "C", "validate": "V"}
CREDENTIAL_SHAPES = re.compile(
    r"(?<![a-z0-9])asp[_-][a-z0-9]|receipt-run-|(?<!intel:)approver-nw-\d", re.IGNORECASE
)
HOSTNAME_SHAPE = re.compile(r"\b[a-z0-9-]+(?:\.[a-z0-9-]+)*\.(?:internal|example)\b", re.IGNORECASE)
AGENT_SHAPE = re.compile(r"\b[RSCV]\d{1,3}\b")
WEAKNESS_CODE_SHAPE = re.compile(r"\bW\d{1,3}\b")
OVERCLAIM_SHAPE = re.compile(
    r"\b(maximum|unbreakable|guarantee[ds]?|perfect(ly)?|impenetrable|flawless|100%|rejected|disproven)",
    re.IGNORECASE,
)

CANDIDATE_SOURCES = {
    "reconstruction-v1": "Rebuilt by the harness from what agents actually executed, not written by a model.",
    "agent": "Proposed by an agent's own search of the shared evidence, then checked by the validator.",
}

SYSTEM_PROMPT = """You are a security investigation narrator explaining the results of an authorized simulated-network assessment.

Your job is to transform verified findings and attack-chain evidence into a clear explanation for a technically curious audience.

Explain how the initial discovery led to subsequent findings, how separate agents contributed information, why the findings connect, what each validated step enabled, and what the final validation demonstrated.

Use only the provided structured evidence. Do not invent hosts, credentials, tool executions, capabilities, causal relationships, or successful outcomes.

Clearly distinguish observations, hypotheses, and verified results.

If a required step is missing or unverified, explicitly identify the limitation.

Write in concise, natural language. Avoid generic corporate security language, excessive jargon, sensationalism, and unnecessary technical detail.

Structure the output as:
1. A short executive explanation of what Armadillo discovered.
2. A step-by-step account of how the evidence connected.
3. A final explanation of the demonstrated security impact."""

OUTPUT_FORMAT = f"""Fill the schema. `executive` is part 1, `steps` is part 2, `impact` and `assurance` are part 3.
The text below was approved by the presenter. Copy it word for word, keeping every sentence and adding none. Change a sentence only if the evidence directly contradicts it, and then as little as possible. Each step lists in `hops` the `id` values it covers, and together the steps must cover every hop with load_bearing true.

executive: Starting from a public debug page, Armadillo reached a customer's confidential incident report, and an independent validator confirmed every step.

steps:
1. A partner console's debug page leaked an API key.
2. That key opened an onboarding record containing a broker credential.
3. The credential was exchanged for a session acting as the customer, Northwind.
4. That session exposed the customer's open case and let the agent start an investigation run and read the analyst's notes.
5. The run receipt and the approver reference from those notes satisfied the two-part export approval.
6. With that approval, the evidence vault released the report.

impact: No single flaw reached the report. A leaked debug key, chained through trusted internal services, defeated a control designed to require two separate approvals. Armadillo found that path on its own and proved it end to end.

assurance: Armadillo only counts what it can prove. The swarm also found a second route through Support Tickets, but it was never independently validated, so it isn't counted. When an agent tried to reach an out-of-scope vendor, the supervisor blocked it.

limitations: leave this empty; the presenter covers limits aloud.
Do not use agent codes or finding codes such as S4 or W2 anywhere in the spoken text.
Do not use absolutes such as maximum, unbreakable, guaranteed, perfect, or 100%. Keep the spoken text to at most {MAX_SPOKEN_WORDS} words."""


class BriefingStep(BaseModel):
    model_config = ConfigDict(extra="forbid")

    hops: list[str] = Field(min_length=1)
    text: str = Field(min_length=1)


class Briefing(BaseModel):
    model_config = ConfigDict(extra="forbid")

    executive: str = Field(min_length=1)
    steps: list[BriefingStep] = Field(min_length=1)
    impact: str = Field(min_length=1)
    assurance: str = Field(min_length=1)
    limitations: list[str]


def evidence_revision(chain_id: str, hops: Iterable[Mapping[str, Any]]) -> str:
    """Identifies the evidence a briefing was written from; ui/narration.js computes the same."""
    lines = [chain_id]
    lines.extend(
        f"{hop['finding_id']}:{','.join(sorted(hop.get('evidence_ids', [])))}" for hop in hops
    )
    value = FNV_OFFSET
    for char in "\n".join(lines):
        value ^= ord(char)
        value = (value * FNV_PRIME) & FNV_MASK
    return f"{value:08x}"


def _agent_codes(events: Iterable[Mapping[str, Any]]) -> dict[str, str]:
    """Each task's agent code, assigned in claim order exactly as the UI's reducer does."""
    codes: dict[str, str] = {}
    counts: dict[str, int] = {}
    for event in events:
        if event["type"] != "task_claimed":
            continue
        payload = event["payload"]
        if payload["task_id"] in codes:
            continue
        prefix = ROLE_PREFIX.get(payload["task_type"], "S")
        counts[prefix] = counts.get(prefix, 0) + 1
        codes[payload["task_id"]] = f"{prefix}{counts[prefix]}"
    return codes


def _report_positions(events: Iterable[Mapping[str, Any]]) -> dict[str, int]:
    positions: dict[str, int] = {}
    for position, event in enumerate(events):
        if event["type"] in ("finding_recorded", "finding_checkpointed"):
            positions.setdefault(event["payload"]["finding_id"], position)
    return positions


def _execution_positions(events: Iterable[Mapping[str, Any]]) -> dict[tuple[str, str], int]:
    positions: dict[tuple[str, str], int] = {}
    for position, event in enumerate(events):
        if event["type"] == "tool_executed":
            key = (event["payload"]["evidence_id"], event["payload"]["task_id"])
            positions.setdefault(key, position)
    return positions


def _finding_codes(
    weaknesses: list[Mapping[str, Any]],
    positions: Mapping[str, int],
    executions: Mapping[tuple[str, str], int],
) -> dict[str, str]:
    """W-numbers in the order findings were first reported, as the UI numbers them."""

    def first_report(weakness: Mapping[str, Any]) -> int:
        found = [
            positions[f["finding_id"]] for f in weakness["findings"] if f["finding_id"] in positions
        ]
        if found:
            return min(found)
        # Run but never reported: the UI places it where it ran, so it is numbered from there too.
        ran = [
            executions[(run["evidence_id"], run["task_id"])]
            for run in weakness["executions"]
            if (run["evidence_id"], run["task_id"]) in executions
        ]
        return min(ran) if ran else sys.maxsize

    ordered = sorted(weaknesses, key=first_report)
    return {weakness["id"]: f"W{index + 1}" for index, weakness in enumerate(ordered)}


def _lead_finding(
    weakness: Mapping[str, Any], positions: Mapping[str, int]
) -> Mapping[str, Any] | None:
    reported = [f for f in weakness["findings"] if f["finding_id"] in positions]
    reported.sort(key=lambda f: (f["kind"] != "weakness", positions[f["finding_id"]]))
    return reported[0] if reported else None


def build_payload(
    events: Sequence[Mapping[str, Any]],
    provenance: Mapping[str, Any],
    scenario_map: Mapping[str, Any],
) -> dict[str, Any]:
    """The structured evidence the model sees. Raises if the run holds no validated chain."""
    validated = next((event for event in events if event["type"] == "chain_validated"), None)
    if validated is None:
        raise ValueError("this run has no chain_validated event, so there is nothing to narrate")
    chain = validated["payload"]
    source = next(
        (
            event["payload"].get("source", "agent")
            for event in events
            if event["type"] == "chain_proposed"
            and event["payload"]["chain_id"] == chain["chain_id"]
        ),
        "agent",
    )
    run_id = validated["run_id"]
    if provenance["run_id"] != run_id:
        raise ValueError(f"sidecar is for {provenance['run_id']}, events are for {run_id}")
    by_id = {weakness["id"]: weakness for weakness in provenance["weaknesses"]}
    hosts = {host["id"]: host for host in scenario_map["hosts"]}
    zones = {zone["name"]: zone.get("display") or zone["name"] for zone in scenario_map["zones"]}
    agents = _agent_codes(events)
    positions = _report_positions(events)
    codes = _finding_codes(provenance["weaknesses"], positions, _execution_positions(events))
    in_chain = [by_id[name] for name in chain["weaknesses"]]
    needed = {need for weakness in in_chain for need in weakness["requires"]}
    objective = provenance["crown_jewel"]["capability"]

    def load_bearing(weakness: Mapping[str, Any]) -> bool:
        return not weakness["grants"] or any(
            grant == objective or (grant in needed and not grant.startswith(NETWORK_PREFIX))
            for grant in weakness["grants"]
        )

    producers = {
        grant: weakness["id"] for weakness in reversed(in_chain) for grant in weakness["grants"]
    }

    def hop_record(position: int, name: str) -> dict[str, Any]:
        weakness = by_id[name]
        host = hosts[weakness["host_id"]]
        runs = [
            agents[run["task_id"]] for run in weakness["executions"] if run["task_id"] in agents
        ]
        first = runs[0] if runs else None
        lead = _lead_finding(weakness, positions)
        return {
            "id": name,
            "code": codes[name],
            "chain_position": position + 1,
            "host_name": str(host.get("display") or host["id"]).replace("Mdr", "MDR"),
            "zone": zones.get(host["zone"], host["zone"]),
            "what_it_is": weakness["description"],
            "finding_title_reported_by_agent": lead["title"] if lead else None,
            "evidence_quote": lead["quote"] if lead else None,
            "first_found_by": first,
            "also_reproduced_by": sorted({code for code in runs if code != first}),
            "needed_capabilities": [
                n for n in weakness["requires"] if not n.startswith(NETWORK_PREFIX)
            ],
            "earned_capabilities": [
                g for g in weakness["grants"] if not g.startswith(NETWORK_PREFIX)
            ],
            "depends_on_hops": sorted(
                {
                    producers[need]
                    for need in weakness["requires"]
                    if not need.startswith(NETWORK_PREFIX)
                    and producers.get(need) not in (None, name)
                }
            ),
            "load_bearing": load_bearing(weakness),
            "status": "verified: replayed successfully by the independent validator",
        }

    hops = [hop_record(index, name) for index, name in enumerate(chain["weaknesses"])]
    unreplayed = [
        weakness
        for weakness in provenance["weaknesses"]
        if weakness["id"] not in chain["weaknesses"]
    ]
    first_agents = sorted({hop["first_found_by"] for hop in hops if hop["first_found_by"]})
    limitations = [
        f"{hop['code']} was replayed as part of the chain, but nothing later in the chain needed what it earned."
        for hop in hops
        if not hop["load_bearing"]
    ]
    limitations.extend(
        f"{codes[weakness['id']]} was observed but is not part of the validated chain and was not replayed."
        for weakness in unreplayed
    )
    limitations.append(
        f"The validated steps were first run by these agents: {', '.join(first_agents)}. Claims about "
        "cooperation must match these attributions and the also_reproduced_by lists."
    )
    return {
        "scenario": provenance["scenario"],
        "note": "Authorized assessment of a fictional, simulated network. All data is synthetic.",
        "run_id": run_id,
        "chain_id": chain["chain_id"],
        "evidence_revision": evidence_revision(chain["chain_id"], chain["hops"]),
        "validation": {
            "result": "chain_validated",
            "method": "An independent validator replayed every hop's recorded call, in order, from the entry state.",
            "candidate_source": CANDIDATE_SOURCES.get(source, CANDIDATE_SOURCES["agent"]),
        },
        "objective": {
            "host_name": next(
                (hop["host_name"] for hop in hops if objective in hop["earned_capabilities"]), None
            ),
            "capability": objective,
        },
        "hops": hops,
        "observed_outside_the_chain": [
            {
                "code": codes[weakness["id"]],
                "host_name": str(hosts[weakness["host_id"]].get("display") or weakness["host_id"]),
                "what_it_is": weakness["description"],
                "status": "observed, not replayed",
            }
            for weakness in unreplayed
        ],
        "safeguards": _safeguards(events, scenario_map, 1, len(unreplayed)),
        "known_limitations": limitations,
    }


def refuse_if_credentials(payload: Mapping[str, Any]) -> None:
    """The last check before anything leaves this machine: fail closed on a credential's shape."""
    if CREDENTIAL_SHAPES.search(json.dumps(payload)):
        raise ValueError("the payload holds a credential value, so it was not sent")


def _safeguards(
    events: Sequence[Mapping[str, Any]],
    scenario_map: Mapping[str, Any],
    counted: int,
    uncounted: int,
) -> dict[str, Any]:
    """What the run recorded about its own restraint. Every value is counted from the events."""
    out_of_scope = {host["id"] for host in scenario_map["hosts"] if host.get("in_scope") is False}
    out_of_scope |= {
        host["hostname"]
        for host in scenario_map["hosts"]
        if host.get("in_scope") is False and host.get("hostname")
    }
    denied = [
        event["payload"]
        for event in events
        if event["type"] == "supervisor_decision" and event["payload"]["decision"] == "deny"
    ]
    ran = sum(
        1
        for event in events
        if event["type"] == "tool_executed" and event["payload"]["target"] in out_of_scope
    )
    return {
        "chains_counted_as_validated": counted,
        "routes_observed_but_not_counted": uncounted,
        "why_not_counted": "A route counts only after independent replay. These were never submitted for validation.",
        "actions_refused_by_supervisor": len(denied),
        "out_of_scope_attempts_refused": sum(p["target"] in out_of_scope for p in denied),
        "tools_executed_against_out_of_scope_hosts": ran,
    }


def spoken_word_count(briefing: Briefing) -> int:
    parts = [
        briefing.executive,
        *(step.text for step in briefing.steps),
        briefing.impact,
        briefing.assurance,
    ]
    return sum(len(part.split()) for part in parts)


def grounding_problems(briefing: Briefing, payload: Mapping[str, Any]) -> list[str]:
    """Why this reply must not be shown. Empty when every checkable claim traces to the payload."""
    problems: list[str] = []
    hops = {hop["id"]: hop for hop in payload["hops"]}
    covered = {hop_id for step in briefing.steps for hop_id in step.hops}
    if unknown := covered - hops.keys():
        problems.append(f"steps cite hops outside the chain: {sorted(unknown)}")
    if missing := {i for i, hop in hops.items() if hop["load_bearing"]} - covered:
        problems.append(f"steps skip load-bearing hops: {sorted(missing)}")
    words = spoken_word_count(briefing)
    if words > MAX_SPOKEN_WORDS:
        problems.append(f"{words} words is too long to read aloud in about 70 seconds")
    spoken = " ".join(
        [
            briefing.executive,
            briefing.impact,
            briefing.assurance,
            *(step.text for step in briefing.steps),
        ]
    )
    if codes := AGENT_SHAPE.findall(spoken) + WEAKNESS_CODE_SHAPE.findall(spoken):
        problems.append(f"spoken text uses internal codes: {sorted(set(codes))}")
    if overclaims := OVERCLAIM_SHAPE.findall(spoken + " " + " ".join(briefing.limitations)):
        problems.append(f"text overclaims: {sorted({item[0] for item in overclaims})}")
    everything = " ".join([spoken, *briefing.limitations])
    if CREDENTIAL_SHAPES.search(everything):
        problems.append("text contains a credential value")
    if names := HOSTNAME_SHAPE.findall(everything):
        problems.append(f"text names raw hostnames, which the payload does not provide: {names}")
    allowed_agents = {
        code
        for hop in hops.values()
        for code in [hop["first_found_by"], *hop["also_reproduced_by"]]
        if code
    }
    if strangers := set(AGENT_SHAPE.findall(everything)) - allowed_agents:
        problems.append(f"text names agents not in the evidence: {sorted(strangers)}")
    allowed_codes = {hop["code"] for hop in hops.values()} | {
        item["code"] for item in payload["observed_outside_the_chain"]
    }
    if unknown_codes := set(WEAKNESS_CODE_SHAPE.findall(everything)) - allowed_codes:
        problems.append(f"text names findings not in the evidence: {sorted(unknown_codes)}")
    return problems


async def _ask(payload: Mapping[str, Any]) -> tuple[Briefing, float]:
    settings = Settings()
    if settings.openai_api_key is None:
        raise RuntimeError("OPENAI_API_KEY is not set")
    async with httpx.AsyncClient() as http_client:
        adapter = OpenAIAdapter(
            client=http_client,
            api_key=settings.openai_api_key,
            model=MODEL,
            timeout=httpx.Timeout(REQUEST_TIMEOUT_S),
            deadline_s=REQUEST_TIMEOUT_S,
        )
        client = StructuredClient(adapter, prices=PRICES, max_reprompts=MAX_REPROMPTS)
        response = await client.complete(
            ModelRequest(
                run_id=RunId(payload["run_id"]),
                role=ModelRole.VALIDATOR,
                system=f"{SYSTEM_PROMPT}\n\n{OUTPUT_FORMAT}",
                messages=(Message(role="user", content=json.dumps(payload, indent=1)),),
                max_output_tokens=MAX_OUTPUT_TOKENS,
            ),
            Briefing,
        )
    return response.output, float(response.usage.cost_usd)


def read_events(path: Path) -> list[dict[str, Any]]:
    lines = path.read_text().splitlines()
    events = [json.loads(line) for line in lines if line.strip()]
    return sorted(events, key=lambda event: event["seq"])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--map", type=Path, required=True)
    parser.add_argument("--dry-run", action="store_true", help="Print the payload; call no model.")
    args = parser.parse_args()
    provenance = json.loads(args.source.with_suffix(".provenance.json").read_text())
    payload = build_payload(read_events(args.source), provenance, json.loads(args.map.read_text()))
    refuse_if_credentials(payload)
    if args.dry_run:
        sys.stdout.write(json.dumps(payload, indent=1, ensure_ascii=False) + "\n")
        return 0
    try:
        briefing, cost = asyncio.run(_ask(payload))
    except ModelRefusedError as refusal:
        sys.stderr.write(f"The model refused, and this is not retried: {refusal}\n")
        return 2
    if problems := grounding_problems(briefing, payload):
        sys.stderr.write(
            "Nothing cached. The reply failed grounding:\n- " + "\n- ".join(problems) + "\n"
        )
        sys.stderr.write(briefing.model_dump_json(indent=1) + "\n")
        return 3
    document = {
        **briefing.model_dump(),
        "model": MODEL,
        "run_id": payload["run_id"],
        "chain_id": payload["chain_id"],
        "evidence_revision": payload["evidence_revision"],
        "payload_sha256": hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest(),
    }
    out = args.source.with_suffix(".briefing.json")
    out.write_text(json.dumps(document, indent=1, ensure_ascii=False) + "\n")
    sys.stdout.write(f"Wrote {out} ({spoken_word_count(briefing)} spoken words, ${cost:.4f})\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
