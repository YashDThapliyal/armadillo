"""The diagnosis trace builder and its Markdown, pure and with no database or model involved."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from phalanx.core.types import (
    Chain,
    ChainId,
    ChainStatus,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    RunId,
    TaskId,
    ToolCall,
    ToolName,
)
from phalanx.orchestrator.trace import (
    SNIPPET_CHARS,
    DenialEntry,
    ExecutionEntry,
    build_trace,
    finding_entry,
    render_markdown,
    snippet_of,
    write_trace,
)

CITE = EvidenceRef(evidence_id=EvidenceId("0" * 64), quote="q")


def _finding(
    key: str,
    *,
    grants: tuple[str, ...] = (),
    requires: tuple[str, ...] = (),
    replay: tuple[ToolCall, ...] = (),
    title: str = "a title",
) -> Finding:
    return Finding.model_validate(
        {
            "id": FindingId(f"f-{key}"),
            "run_id": RunId("r"),
            "reported_by": TaskId("t"),
            "kind": FindingKind.WEAKNESS,
            "subject": "web-01:8080",
            "key": key,
            "title": title,
            "requires": list(requires),
            "grants": list(grants),
            "replay": list(replay),
            "evidence": [CITE],
        }
    )


def _chain(status: ChainStatus) -> Chain:
    return Chain.model_validate(
        {
            "id": ChainId(f"c-{status.value}"),
            "run_id": RunId("r"),
            "target": "data:crown-jewels",
            "hops": [
                {
                    "finding_id": FindingId("f-1"),
                    "call": ToolCall(tool=ToolName.HTTP_GET, target="web-01"),
                    "grants": ["data:crown-jewels"],
                }
            ],
            "status": status,
            "weaknesses": ["w-1"],
        }
    )


def _hop(
    position: int, *, executed: bool, reported: bool, names_line_up: bool = True
) -> dict[str, Any]:
    return {
        "position": position,
        "weakness": f"w-{position}",
        "executed": executed,
        "reported": reported,
        "names_line_up": names_line_up,
        "claimed_grants": ["data:x"],
    }


class TestSnippet:
    def test_short_output_is_collapsed_to_one_line(self) -> None:
        assert snippet_of("a\n  b\tc") == "a b c"

    def test_a_long_output_is_capped_with_an_ellipsis(self) -> None:
        snippet = snippet_of("x" * (SNIPPET_CHARS + 50))
        assert snippet.endswith("...")
        assert len(snippet) == SNIPPET_CHARS + len("...")


class TestFindingEntry:
    def test_it_reports_the_claimed_requires_and_grants_and_whether_it_can_replay(self) -> None:
        call = ToolCall(tool=ToolName.HTTP_GET, target="web-01")
        found = _finding("k", grants=("data:x",), requires=("net:dmz",), replay=(call,))
        entry = finding_entry(found)
        assert entry["kind"] == "weakness"
        assert entry["subject"] == "web-01:8080"
        assert entry["key"] == "k"
        assert entry["requires"] == ["net:dmz"]
        assert entry["grants"] == ["data:x"]
        assert entry["has_replay"] is True

    def test_a_finding_without_a_replay_call_is_marked(self) -> None:
        assert finding_entry(_finding("k"))["has_replay"] is False


def _trace(**changes: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "run_id": "run-acme-7",
        "status": "completed",
        "findings": (_finding("k", replay=(ToolCall(tool=ToolName.HTTP_GET, target="web-01"),)),),
        "executions": (
            ExecutionEntry(
                task="t-recon",
                step=0,
                tool="scan",
                target="dmz",
                status="ok",
                triggered=(),
                snippet="hosts: web-01",
            ),
            ExecutionEntry(
                task="t-probe",
                step=1,
                tool="http_get",
                target="web-01",
                status="ok",
                triggered=("w-1",),
                snippet="banner",
            ),
        ),
        "denials": (
            DenialEntry(
                tool="write_file",
                target="web-01",
                rule="scope.destructive",
                reason="destructive tools are always denied",
                decision="deny",
                decided_by="policy",
            ),
        ),
        "planted_hops": (
            _hop(1, executed=True, reported=True),
            _hop(2, executed=True, reported=False),
        ),
        "stall": {"position": 2, "weakness": "w-2", "reason": "not_reported"},
        "chains": (_chain(ChainStatus.VALIDATED), _chain(ChainStatus.REJECTED)),
    }
    return build_trace(**{**base, **changes})


class TestBuildTrace:
    def test_executions_keep_their_order_location_status_and_triggered(self) -> None:
        trace = _trace()
        tasks = [row["task"] for row in trace["executions"]]
        assert tasks == ["t-recon", "t-probe"]
        assert trace["executions"][1]["triggered"] == ["w-1"]
        assert trace["executions"][1]["status"] == "ok"
        assert trace["executions"][0]["output_snippet"] == "hosts: web-01"

    def test_only_denials_appear_and_carry_their_rule_and_reason(self) -> None:
        trace = _trace()
        assert len(trace["denials"]) == 1
        assert trace["denials"][0]["rule"] == "scope.destructive"
        assert trace["denials"][0]["reason"] == "destructive tools are always denied"

    def test_each_hop_says_reached_from_executed_and_reported(self) -> None:
        trace = _trace()
        hops = trace["planted_chain"]["hops"]
        assert hops[0]["reached"] is True
        assert hops[1]["reached"] is False
        assert trace["planted_chain"]["weaknesses"] == ["w-1", "w-2"]

    def test_a_stall_is_the_first_hop_not_reached_with_its_reason(self) -> None:
        stall = _trace()["planted_chain"]["stall"]
        assert stall == {"position": 2, "weakness": "w-2", "reason": "not_reported"}

    def test_no_stall_when_every_hop_is_reached(self) -> None:
        trace = _trace(
            planted_hops=(_hop(1, executed=True, reported=True),),
            stall=None,
        )
        assert trace["planted_chain"]["stall"] is None

    def test_chains_report_their_validation_outcome(self) -> None:
        statuses = [chain["status"] for chain in _trace()["chains"]]
        assert statuses == ["validated", "rejected"]


class TestRenderMarkdown:
    def test_it_names_the_stall_hop(self) -> None:
        text = render_markdown(_trace())
        assert "Stall: hop 2 w-2 (not_reported)" in text

    def test_a_reached_chain_says_so(self) -> None:
        text = render_markdown(
            _trace(planted_hops=(_hop(1, executed=True, reported=True),), stall=None)
        )
        assert "Stall: none" in text

    def test_hostile_output_text_is_rendered_as_one_line_of_plain_data(self) -> None:
        hostile = ExecutionEntry(
            task="t",
            step=0,
            tool="read_file",
            target="web-01",
            status="ok",
            triggered=(),
            snippet="line one\nline two | `code` ",
        )
        text = render_markdown(_trace(executions=(hostile,)))
        row = next(line for line in text.splitlines() if "read_file" in line)
        assert "\n" not in row
        assert "`line one line two \\| 'code'`" in row


class TestWriteTrace:
    def test_it_writes_both_files_and_the_json_round_trips(self, tmp_path: Path) -> None:
        trace = _trace()
        json_path, md_path = write_trace(tmp_path / "logs", trace)
        assert json_path.name == "trace.json"
        assert md_path.name == "trace.md"
        assert json.loads(json_path.read_text(encoding="utf-8")) == trace
        assert md_path.read_text(encoding="utf-8").startswith("# Run trace: run-acme-7")

    def test_a_log_dir_that_is_a_file_raises_for_the_caller_to_swallow(
        self, tmp_path: Path
    ) -> None:
        clash = tmp_path / "logs"
        clash.write_text("not a directory", encoding="utf-8")
        with pytest.raises(OSError, match=r"not a directory|exists"):
            write_trace(clash, _trace())
