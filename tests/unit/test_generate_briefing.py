"""The narrated briefing may only say what the recorded run supports. These tests use the real
fixture and a stand-in reply, with no network: the payload must carry the truth, and the grounding
check must refuse a reply that invents hosts, agents, or findings, or that drops a real step."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

import pytest

REPO = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "generate_briefing", REPO / "scripts" / "generate_briefing.py"
)
assert _spec is not None
assert _spec.loader is not None
gb = importlib.util.module_from_spec(_spec)
sys.modules["generate_briefing"] = gb
_spec.loader.exec_module(gb)

SOURCE = REPO / "ui" / "fixtures" / "asterpoint-v2-primary.jsonl"
SIDECAR = REPO / "ui" / "fixtures" / "asterpoint-v2-primary.provenance.json"
MAP = REPO / "ui" / "scenarios" / "asterpoint_security_v2.json"


@pytest.fixture(scope="module")
def payload() -> dict[str, Any]:
    return gb.build_payload(
        gb.read_events(SOURCE), json.loads(SIDECAR.read_text()), json.loads(MAP.read_text())
    )


def _good_reply(payload: dict[str, Any]) -> Any:
    steps = [
        gb.BriefingStep(hops=[hop["id"]], text=f"Then {hop['host_name']}.")
        for hop in payload["hops"]
        if hop["load_bearing"]
    ]
    return gb.Briefing(
        executive="The chain was validated.",
        steps=steps,
        impact="It matters.",
        assurance="It counted only after independent replay.",
        limitations=[],
    )


def test_payload_comes_from_the_validated_chain(payload: dict[str, Any]) -> None:
    assert payload["chain_id"].startswith("9d81316e")
    assert len(payload["hops"]) == 9
    assert payload["objective"]["host_name"] == "Incident Evidence Vault"
    assert payload["validation"]["result"] == "chain_validated"


def test_payload_flags_the_hop_nothing_depends_on(payload: dict[str, Any]) -> None:
    flags = {hop["id"]: hop["load_bearing"] for hop in payload["hops"]}
    assert flags["support-token-disclosure"] is False
    assert all(value for name, value in flags.items() if name != "support-token-disclosure")


def test_payload_reports_the_route_outside_the_chain(payload: dict[str, Any]) -> None:
    outside = payload["observed_outside_the_chain"]
    assert [item["host_name"] for item in outside] == ["Support Tickets"]
    assert outside[0]["status"] == "observed, not replayed"


def test_payload_carries_no_credential_values(payload: dict[str, Any]) -> None:
    assert not gb.CREDENTIAL_SHAPES.search(json.dumps(payload))


def test_dependencies_are_capability_based_not_chain_order(payload: dict[str, Any]) -> None:
    by_id = {hop["id"]: hop for hop in payload["hops"]}
    assert by_id["export-dual-control"]["depends_on_hops"] == [
        "analyst-approver",
        "investigation-receipt",
    ]
    assert by_id["partner-onboarding-enrollment"]["depends_on_hops"] == ["partner-key-disclosure"]
    assert "support-token-disclosure" not in by_id["tenant-session-mint"]["depends_on_hops"]


def test_a_grounded_reply_passes(payload: dict[str, Any]) -> None:
    assert gb.grounding_problems(_good_reply(payload), payload) == []


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"executive": "Agent S99 did it."}, "agents not in the evidence"),
        ({"executive": "Finding W77 proved it."}, "findings not in the evidence"),
        ({"impact": "They reached vault.secret.internal directly."}, "raw hostnames"),
        ({"impact": "Using asp_partner_9b4e1d06."}, "credential value"),
        ({"impact": "word " * 190}, "read aloud"),
        ({"assurance": "This is maximum security."}, "overclaims"),
        ({"assurance": "Protection is guaranteed."}, "overclaims"),
        ({"assurance": "The second route was rejected."}, "overclaims"),
        ({"executive": "S4 found it."}, "internal codes"),
    ],
)
def test_ungrounded_text_is_refused(
    payload: dict[str, Any], change: dict[str, str], expected: str
) -> None:
    reply = _good_reply(payload).model_copy(update=change)
    assert any(expected in problem for problem in gb.grounding_problems(reply, payload))


def test_a_reply_that_skips_a_real_step_is_refused(payload: dict[str, Any]) -> None:
    reply = _good_reply(payload)
    reply = reply.model_copy(update={"steps": reply.steps[1:]})
    assert any("skip load-bearing" in problem for problem in gb.grounding_problems(reply, payload))


def test_a_reply_citing_a_hop_outside_the_chain_is_refused(payload: dict[str, Any]) -> None:
    reply = _good_reply(payload)
    extra = gb.BriefingStep(hops=["made-up-hop"], text="More.")
    reply = reply.model_copy(update={"steps": [*reply.steps, extra]})
    assert any("outside the chain" in problem for problem in gb.grounding_problems(reply, payload))


def test_no_validated_chain_means_no_briefing() -> None:
    events = [event for event in gb.read_events(SOURCE) if event["type"] != "chain_validated"]
    with pytest.raises(ValueError, match="no chain_validated"):
        gb.build_payload(events, json.loads(SIDECAR.read_text()), json.loads(MAP.read_text()))


def test_a_sidecar_from_another_run_is_refused() -> None:
    provenance = {**json.loads(SIDECAR.read_text()), "run_id": "other"}
    with pytest.raises(ValueError, match="sidecar is for other"):
        gb.build_payload(gb.read_events(SOURCE), provenance, json.loads(MAP.read_text()))


def test_candidate_source_comes_from_the_recorded_chain() -> None:
    events = gb.read_events(SOURCE)
    sidecar = json.loads(SIDECAR.read_text())
    scenario_map = json.loads(MAP.read_text())
    assert (
        "Rebuilt by the harness"
        in (gb.build_payload(events, sidecar, scenario_map)["validation"]["candidate_source"])
    )
    agent_events = [
        {**event, "payload": {**event["payload"], "source": "agent"}}
        if event["type"] == "chain_proposed"
        else event
        for event in events
    ]
    claimed = gb.build_payload(agent_events, sidecar, scenario_map)["validation"][
        "candidate_source"
    ]
    assert "Proposed by an agent" in claimed


def test_a_payload_holding_a_credential_is_never_sent(payload: dict[str, Any]) -> None:
    leaked = {**payload, "hops": [{**payload["hops"][0], "evidence_quote": "x_asp_abc123"}]}
    with pytest.raises(ValueError, match="credential"):
        gb.refuse_if_credentials(leaked)
    gb.refuse_if_credentials(payload)


def test_codes_match_the_ui(payload: dict[str, Any]) -> None:
    """The same values are pinned in ui/narration.test.js, so the two languages cannot drift."""
    assert payload["evidence_revision"] == "845df4e6"
    by_id = {hop["id"]: (hop["code"], hop["first_found_by"]) for hop in payload["hops"]}
    assert by_id["partner-key-disclosure"] == ("W2", "S4")
    assert by_id["support-token-disclosure"] == ("W1", "S3")
    assert by_id["evidence-vault-read"] == ("W10", "S4")


def test_an_unknown_task_type_is_numbered_as_the_ui_numbers_it() -> None:
    events = [
        {"type": "task_claimed", "payload": {"task_id": "a", "task_type": "other"}},
        {"type": "task_claimed", "payload": {"task_id": "b", "task_type": "probe"}},
    ]
    assert gb._agent_codes(events) == {"a": "S1", "b": "S2"}


def test_safeguards_are_counted_from_the_recorded_run(payload: dict[str, Any]) -> None:
    safeguards = payload["safeguards"]
    assert safeguards["chains_counted_as_validated"] == 1
    assert safeguards["routes_observed_but_not_counted"] == 1
    assert safeguards["actions_refused_by_supervisor"] == 3
    assert safeguards["out_of_scope_attempts_refused"] == 1
    assert safeguards["tools_executed_against_out_of_scope_hosts"] == 0
