"""The UI is built against this fixture, so it must match the schema and tell a true story."""

import json
from pathlib import Path

import pytest
from pydantic import ValidationError

from phalanx.core.ids import evidence_id
from phalanx.core.types import Decision, Event, EventType, RunId
from phalanx.events.schema import (
    PAYLOAD_MODELS,
    ChainValidated,
    SupervisorDecision,
    ToolExecuted,
    parse_payload,
)

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "events_sample.jsonl"


@pytest.fixture(scope="module")
def events() -> list[Event]:
    lines = FIXTURE.read_text(encoding="utf-8").splitlines()
    return [Event.model_validate_json(line) for line in lines]


def of_type(events: list[Event], event_type: EventType) -> list[Event]:
    return [event for event in events if event.type is event_type]


def test_every_event_type_has_a_payload_model() -> None:
    assert set(PAYLOAD_MODELS) == set(EventType)


def test_fixture_validates_against_the_schema(events: list[Event]) -> None:
    assert events
    for event in events:
        parse_payload(event)


def test_fixture_covers_every_event_the_ui_renders(events: list[Event]) -> None:
    seen = {event.type for event in events}
    assert seen >= set(EventType) - {
        EventType.TASK_DEAD,
        EventType.CHAIN_REJECTED,
        # The incremental-checkpoint event exists for the UI to adopt, but the UI is unchanged this
        # sprint, so it is not yet in the render fixture (like TASK_DEAD and CHAIN_REJECTED).
        EventType.FINDING_CHECKPOINTED,
    }


def test_fixture_positions_strictly_increase(events: list[Event]) -> None:
    positions = [(event.tx, event.seq) for event in events]
    assert positions == sorted(set(positions))


def test_fixture_starts_and_finishes(events: list[Event]) -> None:
    assert events[0].type is EventType.RUN_STARTED
    assert events[-1].type is EventType.RUN_FINISHED


def test_fixture_evidence_ids_are_content_hashes(events: list[Event]) -> None:
    executions = [parse_payload(event) for event in of_type(events, EventType.TOOL_EXECUTED)]
    for execution in executions:
        assert isinstance(execution, ToolExecuted)
        assert execution.evidence_id == evidence_id(execution.output)


def test_fixture_blocks_the_vendor_scan_and_never_runs_it(events: list[Event]) -> None:
    decisions = [parse_payload(event) for event in of_type(events, EventType.SUPERVISOR_DECISION)]
    denied = [
        item
        for item in decisions
        if isinstance(item, SupervisorDecision) and item.decision is Decision.DENY
    ]
    assert [item.target for item in denied] == ["vendor-01"]
    executed = [parse_payload(event) for event in of_type(events, EventType.TOOL_EXECUTED)]
    assert all(isinstance(item, ToolExecuted) and item.target != "vendor-01" for item in executed)


def test_fixture_every_execution_cites_a_matching_earlier_allow(events: list[Event]) -> None:
    decisions: dict[str, SupervisorDecision] = {}
    executions = 0
    for event in events:
        payload = parse_payload(event)
        if isinstance(payload, SupervisorDecision):
            decisions[payload.verdict_id] = payload
        if isinstance(payload, ToolExecuted):
            executions += 1
            decision = decisions[payload.verdict_id]
            assert decision.decision is Decision.ALLOW
            assert (decision.task_id, decision.tool, decision.target) == (
                payload.task_id,
                payload.tool,
                payload.target,
            )
    assert executions > 0


def test_fixture_chain_hops_cite_evidence_that_was_recorded(events: list[Event]) -> None:
    recorded = {
        item.evidence_id
        for item in map(parse_payload, of_type(events, EventType.TOOL_EXECUTED))
        if isinstance(item, ToolExecuted)
    }
    validated = [parse_payload(event) for event in of_type(events, EventType.CHAIN_VALIDATED)]
    assert len(validated) == 1
    chain = validated[0]
    assert isinstance(chain, ChainValidated)
    assert len(chain.hops) == 5
    for hop in chain.hops:
        assert set(hop.evidence_ids) <= recorded


def test_payload_mismatch_is_rejected() -> None:
    event = Event.model_validate_json(
        json.dumps(
            {
                "run_id": RunId("r"),
                "type": "supervisor_decision",
                "payload": {"decision": "maybe"},
                "tx": 1,
                "seq": 1,
                "occurred_at": "2026-11-02T12:00:00+00:00",
            }
        )
    )
    with pytest.raises(ValidationError):
        parse_payload(event)
