"""The provenance sidecar is what lets ArmaDillo draw real relationships, so its sanitizing and its
authority rules are pinned here: no credential value may survive, validator replays never count as
discovery, and a weakness no execution triggered never appears."""

from __future__ import annotations

import importlib.util
import json
import re
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "export_run_provenance", REPO / "scripts" / "export_run_provenance.py"
)
assert _spec is not None
assert _spec.loader is not None
_module = importlib.util.module_from_spec(_spec)
sys.modules["export_run_provenance"] = _module
_spec.loader.exec_module(_module)
assemble = _module.assemble
public_weakness_id = _module.public_weakness_id
scrub = _module.scrub

SIDECAR = REPO / "ui" / "fixtures" / "asterpoint-v2-primary.provenance.json"
AT = datetime(2026, 11, 9, 1, 16, tzinfo=UTC)
SCENARIO = """
name: demo
entry_capabilities: [network:edge]
crown_jewel: {host: vault, capability: 'read:vault'}
weaknesses:
- id: ASP-01-leak
  host_id: portal
  description: Leaks a key.
  requires: [network:edge]
  grants: [secret:key]
- id: ASP-02-unused
  host_id: other
  description: Never fired.
  requires: [secret:key]
  grants: [x:y]
"""


def _rows(task_type: str = "probe") -> dict[str, list[dict[str, object]]]:
    return {
        "runs": [{"id": "run-1"}],
        "executions": [
            {
                "task_id": "t1",
                "task_type": task_type,
                "evidence_id": "e1",
                "granted": json.dumps(["secret:key"]),
                "triggered": json.dumps(["ASP-01-leak"]),
                "created_at": AT,
            }
        ],
        "findings": [
            {
                "id": "f1",
                "kind": "weakness",
                "title": "Key asp_partner_9b4e1d06 leaks",
                "detail": "secret:asp-enroll-8c5a2f10 and receipt-run-nw-2240",
                "relations": json.dumps(
                    [
                        {
                            "source": "portal:443",
                            "destination": "tickets.internal",
                            "relation": "connects_to",
                            "evidence": {"quote": "upstream asp_x_1", "evidence_id": "e1"},
                        }
                    ]
                ),
                "reported_by": "t1",
                "evidence_id": "e1",
                "quote": "approver-nw-2240",
            }
        ],
        "capabilities": [{"capability": "network:edge", "created_at": AT}],
    }


@pytest.mark.parametrize(
    ("text", "forbidden"),
    [
        ("PARTNER_API_KEY=asp_partner_9b4e1d06", "asp_partner"),
        ("secret:asp-enroll-8c5a2f10", "asp-enroll"),
        ("receipt receipt-run-nw-2240", "receipt-run"),
        ("reference approver-nw-2240", "approver-nw"),
        ("X-Receipt:receipt-run-nw-2240-ab12", "receipt-run"),
        ("approver:approver-nw-4421-xy", "approver-nw"),
        ("x_asp_abc123", "asp_abc"),
        ("ASP_TOKEN=ASP_abc", "ASP_abc"),
        ("asp-1234abcd", "asp-1234"),
    ],
)
def test_scrub_removes_credential_values(text: str, forbidden: str) -> None:
    assert forbidden not in scrub(text)


def test_scrub_keeps_capability_names_and_case_ids() -> None:
    text = "receipt:run-nw-2240 and intel:approver-nw-2240 for case-nw-2240"
    assert scrub(text) == text


def test_planted_prefix_is_removed() -> None:
    assert public_weakness_id("ASP-09-export-dual-control") == "export-dual-control"


def test_assemble_keeps_only_triggered_weaknesses_and_scrubs_text() -> None:
    document = assemble(SCENARIO, _rows())
    assert [weakness["id"] for weakness in document["weaknesses"]] == ["leak"]
    leak = document["weaknesses"][0]
    assert leak["grants"] == ["secret:key"]
    assert leak["requires"] == ["network:edge"]
    rendered = json.dumps(document)
    for literal in ("asp_partner", "asp-enroll", "receipt-run", "approver-nw", "asp_x"):
        assert literal not in rendered
    assert document["relations"][0]["destination"] == "tickets.internal"


def test_a_validator_replay_alone_is_not_a_discovery() -> None:
    assert assemble(SCENARIO, _rows(task_type="validate"))["weaknesses"] == []


def test_committed_sidecar_has_no_credential_values_and_covers_the_run() -> None:
    text = SIDECAR.read_text()
    assert not re.search(
        r"asp_[a-z]|asp-[a-z]+-|ASP-\d\d|(?<![:\w-])receipt-run-|(?<![:\w-])approver-nw-\d", text
    )
    document = json.loads(text)
    assert document["run_id"] == "run-asterpoint-v2-mixed-final-1337"
    assert len(document["weaknesses"]) == 10
    assert document["crown_jewel"]["host"] == "incident-evidence-vault"
