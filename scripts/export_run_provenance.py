"""Export a recorded run's trusted provenance as a sanitized sidecar for ArmaDillo's replay.

The event stream says what happened but not why one finding enabled another: it carries no grants,
no shared capabilities, and no evidence-quoted relationships. Those live in the run's database. This
script reads them in a READ ONLY transaction and writes one JSON file beside the event fixture.

Authority of each field:
  weaknesses[].requires/description  the scenario file (what the simulator enforces)
  weaknesses[].grants/executions     tool_executions.granted/triggered (trusted execution records)
  weaknesses[].findings              findings citing that evidence (model-written text)
  capabilities                       attacker_capabilities (the swarm's shared state)
  relations                          findings.relations (model-reported, with a quoted evidence line)

Credential values and planted weakness-id prefixes are removed, as in the event fixture.

Usage:
  uv run python scripts/export_run_provenance.py \
    --database phalanx_run_asterpoint_v2_mixed_fina_05a4eaed503d \
    --scenario scenarios/demo-network/asterpoint_security_v2.yaml \
    --out ui/fixtures/asterpoint-v2-primary.provenance.json
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import re
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import Any

import asyncpg
import yaml

SCHEMA_VERSION = 1
DEFAULT_DSN = "postgresql://phalanx:phalanx@localhost:5432/{database}"
PLANTED_PREFIX = re.compile(r"^[A-Z]+-\d+-")
# Credential literals as they appear in model-written text. Capability names such as
# "receipt:run-nw-2240" and "intel:approver-nw-2240" stay; the values below are what an agent would
# present. ui/state.js redactEvidence applies the same patterns to whatever a run puts on screen.
_SCRUBS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"(?<![a-z0-9])asp[_-][a-z0-9_-]+", re.IGNORECASE), "⟨redacted⟩"),
    (re.compile(r"receipt-run-[a-z0-9-]+", re.IGNORECASE), "⟨receipt⟩"),
    (re.compile(r"(?<!intel:)approver-nw-[a-z0-9-]+", re.IGNORECASE), "⟨approver⟩"),
)


def scrub(text: str) -> str:
    """Remove credential values from model-written or simulator text."""
    cleaned = text
    for pattern, replacement in _SCRUBS:
        cleaned = pattern.sub(replacement, cleaned)
    return cleaned


def public_weakness_id(raw: str) -> str:
    """The id the sanitized event stream uses: the planted ``ASP-NN-`` prefix removed."""
    return PLANTED_PREFIX.sub("", raw)


def _as_list(value: Any) -> list[Any]:
    """asyncpg hands jsonb back as text."""
    parsed = json.loads(value) if isinstance(value, str) else value
    return list(parsed or [])


def build_weaknesses(
    scenario: Mapping[str, Any],
    executions: Iterable[Mapping[str, Any]],
    findings_by_evidence: Mapping[str, list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """One record per scenario weakness that a productive execution actually triggered."""
    runs: dict[str, list[dict[str, Any]]] = {}
    grants: dict[str, set[str]] = {}
    for row in executions:
        for raw_id in _as_list(row["triggered"]):
            runs.setdefault(raw_id, []).append(
                {
                    "task_id": row["task_id"],
                    "task_type": row["task_type"],
                    "evidence_id": row["evidence_id"],
                    "at": row["created_at"].isoformat(),
                }
            )
            grants.setdefault(raw_id, set()).update(_as_list(row["granted"]))
    records = []
    for weakness in scenario["weaknesses"]:
        raw_id = weakness["id"]
        if raw_id not in runs:
            continue
        evidence = {run["evidence_id"] for run in runs[raw_id]}
        seen: dict[str, dict[str, Any]] = {}
        for evidence_id in sorted(evidence):
            for finding in findings_by_evidence.get(evidence_id, []):
                seen.setdefault(finding["finding_id"], finding)
        records.append(
            {
                "id": public_weakness_id(raw_id),
                "host_id": weakness["host_id"],
                "description": scrub(weakness["description"].strip()),
                "requires": sorted(weakness["requires"]),
                "grants": sorted(grants[raw_id]),
                "executions": runs[raw_id],
                "findings": sorted(seen.values(), key=lambda item: item["finding_id"]),
            }
        )
    return records


def build_relations(rows: Iterable[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Agent-reported connections between services, each anchored to a quoted evidence line."""
    relations: dict[tuple[str, str, str], dict[str, Any]] = {}
    for row in rows:
        for relation in _as_list(row["relations"]):
            evidence = relation.get("evidence") or {}
            key = (row["id"], relation.get("source", ""), relation.get("destination", ""))
            relations.setdefault(
                key,
                {
                    "finding_id": row["id"],
                    "source": scrub(relation.get("source", "")),
                    "destination": scrub(relation.get("destination", "")),
                    "relation": scrub(relation.get("relation", "")),
                    "quote": scrub(str(evidence.get("quote", ""))),
                    "evidence_id": evidence.get("evidence_id", ""),
                },
            )
    return sorted(relations.values(), key=lambda item: (item["finding_id"], item["destination"]))


async def _read(database: str) -> dict[str, list[Any]]:
    connection = await asyncpg.connect(DEFAULT_DSN.format(database=database))
    try:
        async with connection.transaction(readonly=True):
            return {
                "executions": await connection.fetch(
                    """SELECT e.task_id, t.type AS task_type, e.evidence_id, e.granted, e.triggered,
                              e.created_at
                       FROM tool_executions e JOIN tasks t ON t.id = e.task_id
                       WHERE e.outcome = 'productive' ORDER BY e.created_at, e.task_id, e.step"""
                ),
                "findings": await connection.fetch(
                    """SELECT f.id, f.kind, f.title, f.detail, f.relations, f.reported_by,
                              fe.evidence_id, fe.quote
                       FROM findings f JOIN finding_evidence fe ON fe.finding_id = f.id
                       ORDER BY f.id, fe.evidence_id"""
                ),
                "capabilities": await connection.fetch(
                    "SELECT capability, created_at FROM attacker_capabilities "
                    "ORDER BY created_at, capability"
                ),
                "runs": await connection.fetch("SELECT id FROM runs"),
            }
    finally:
        await connection.close()


def assemble(scenario_text: str, rows: Mapping[str, list[Any]]) -> dict[str, Any]:
    """The sidecar document, pure over its inputs so it can be tested without a database."""
    scenario = yaml.safe_load(scenario_text)
    findings_by_evidence: dict[str, list[dict[str, Any]]] = {}
    for row in rows["findings"]:
        findings_by_evidence.setdefault(row["evidence_id"], []).append(
            {
                "finding_id": row["id"],
                "kind": row["kind"],
                "title": scrub(row["title"]),
                "detail": scrub(row["detail"]),
                "quote": scrub(row["quote"]),
                "reported_by": row["reported_by"],
            }
        )
    unique_findings = {row["id"]: row for row in rows["findings"]}
    entry = set(scenario.get("entry_capabilities") or [])
    return {
        "schema": SCHEMA_VERSION,
        "run_id": rows["runs"][0]["id"],
        "scenario": scenario["name"],
        "scenario_sha256": hashlib.sha256(scenario_text.encode()).hexdigest(),
        "crown_jewel": {
            "host": scenario["crown_jewel"]["host"],
            "capability": scenario["crown_jewel"]["capability"],
        },
        "weaknesses": build_weaknesses(
            scenario,
            [row for row in rows["executions"] if row["task_type"] != "validate"],
            findings_by_evidence,
        ),
        "capabilities": [
            {
                "name": row["capability"],
                "first_at": row["created_at"].isoformat(),
                "entry": row["capability"] in entry,
            }
            for row in rows["capabilities"]
        ],
        "relations": build_relations(unique_findings.values()),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True)
    parser.add_argument("--scenario", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    rows = asyncio.run(_read(args.database))
    document = assemble(args.scenario.read_text(), rows)
    args.out.write_text(json.dumps(document, indent=1, ensure_ascii=False) + "\n")


if __name__ == "__main__":
    main()
