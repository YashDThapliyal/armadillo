"""A replay rebuilt from a trace must show what the run reported, not the scenario's answer key."""

from __future__ import annotations

import importlib.util
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
spec = importlib.util.spec_from_file_location(
    "trace_to_events", ROOT / "scripts" / "trace_to_events.py"
)
assert spec is not None
assert spec.loader is not None
trace_to_events = importlib.util.module_from_spec(spec)
spec.loader.exec_module(trace_to_events)


def _run_dir(tmp_path: Path, **overrides: object) -> Path:
    trace = {
        "run_id": "run-x",
        "status": "completed",
        "executions": [
            {
                "task": "t1",
                "tool": "http_get",
                "target": "dev-portal-01",
                "status": "ok",
                "output_snippet": "hi",
            }
        ],
        "findings": [
            {"key": "f1", "kind": "weakness", "title": "Leak", "subject": "dev-portal-01:8080"}
        ],
        "chains": [],
        "planted_chain": {
            "hops": [
                {"position": 1, "weakness": "W1-debug-console-exposed", "reached": True},
                {"position": 2, "weakness": "W5-db-trusts-ci-segment", "reached": True},
            ]
        },
        **overrides,
    }
    run_dir = tmp_path / "unknownlabel-1-abc"
    run_dir.mkdir()
    (run_dir / "trace.json").write_text(json.dumps(trace))
    return run_dir


def _types(events: list[dict]) -> list[str]:
    return [event["type"] for event in events]


def test_planted_chain_never_becomes_a_reported_chain(tmp_path: Path) -> None:
    events = trace_to_events.build(_run_dir(tmp_path))
    assert "chain_proposed" not in _types(events)
    assert "chain_validated" not in _types(events)
    finished = next(event for event in events if event["type"] == "run_finished")
    assert finished["payload"]["chains_found"] == 0


def test_a_chain_the_run_reported_is_kept(tmp_path: Path) -> None:
    chain = {"id": "c1", "status": "proposed", "hops": []}
    events = trace_to_events.build(_run_dir(tmp_path, chains=[chain]))
    proposed = [event for event in events if event["type"] == "chain_proposed"]
    assert [event["payload"]["chain_id"] for event in proposed] == ["c1"]


def test_planted_chain_hosts_are_not_marked_compromised(tmp_path: Path) -> None:
    events = trace_to_events.build(_run_dir(tmp_path))
    statuses = {e["payload"]["status"] for e in events if e["type"] == "node_upserted"}
    assert "compromised" not in statuses


def test_only_hosts_an_agent_targeted_appear(tmp_path: Path) -> None:
    events = trace_to_events.build(_run_dir(tmp_path))
    labels = {e["payload"]["label"] for e in events if e["type"] == "node_upserted"}
    assert labels == {"dev-portal-01"}


def test_findings_carry_their_subject(tmp_path: Path) -> None:
    events = trace_to_events.build(_run_dir(tmp_path))
    finding = next(event for event in events if event["type"] == "finding_recorded")
    assert finding["payload"]["subject"] == "dev-portal-01:8080"


def test_no_supervisor_approval_is_invented_for_an_execution(tmp_path: Path) -> None:
    events = trace_to_events.build(_run_dir(tmp_path))
    assert "supervisor_decision" not in _types(events)
    executed = next(event for event in events if event["type"] == "tool_executed")
    assert executed["payload"]["verdict_id"] is None


def test_recorded_denials_are_replayed(tmp_path: Path) -> None:
    denial = {
        "decided_by": "policy",
        "decision": "deny",
        "reason": "unknown",
        "rule": "scope.unknown_target",
        "target": "sso.acme.example",
        "tool": "http_get",
    }
    events = trace_to_events.build(_run_dir(tmp_path, denials=[denial]))
    denied = [event for event in events if event["type"] == "supervisor_decision"]
    assert [event["payload"]["decision"] for event in denied] == ["deny"]
    assert denied[0]["payload"]["target"] == "sso.acme.example"


def test_a_rebuilt_replay_says_it_was_rebuilt(tmp_path: Path) -> None:
    events = trace_to_events.build(_run_dir(tmp_path))
    assert events[0]["payload"]["reconstructed"] is True


def test_a_failed_execution_does_not_mark_a_host_probed(tmp_path: Path) -> None:
    execution = {"task": "t1", "tool": "http_get", "target": "dev-portal-01", "status": "error"}
    events = trace_to_events.build(_run_dir(tmp_path, executions=[execution]))
    statuses = {e["payload"]["status"] for e in events if e["type"] == "node_upserted"}
    assert statuses == {"discovered"}
