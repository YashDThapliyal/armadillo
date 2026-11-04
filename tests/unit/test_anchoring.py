"""Trigger-to-finding anchoring: a hop is credited the grant its PRODUCTIVE execution recorded,
linked to the finding by shared evidence, regardless of how the model named it."""

from __future__ import annotations

from phalanx.core.anchoring import anchored_grants
from phalanx.core.ids import finding_id
from phalanx.core.types import (
    Capability,
    EvidenceId,
    EvidenceRef,
    ExecutionOutcome,
    Finding,
    FindingKind,
    RunId,
    TaskId,
    ToolCall,
    ToolCallFingerprint,
    ToolExecution,
    ToolName,
    VerdictId,
    WeaknessId,
)

RUN = RunId("run-anchor")
TASK = TaskId("task-anchor")
EV = EvidenceId("ev-debug-console")
REAL = Capability("read:dev-portal-config")
WRONG = Capability("access:made-up-name")


def _finding(key: str, grants: set[Capability], evidence_ids: list[str]) -> Finding:
    return Finding(
        id=finding_id(RUN, FindingKind.WEAKNESS, "dev-portal-01:8080", key),
        run_id=RUN,
        reported_by=TASK,
        kind=FindingKind.WEAKNESS,
        subject="dev-portal-01:8080",
        key=key,
        title=key,
        requires=frozenset(),
        grants=frozenset(grants),
        replay=(ToolCall(tool=ToolName.HTTP_GET, target="dev-portal-01", port=8080, path="/x"),),
        evidence=tuple(EvidenceRef(evidence_id=EvidenceId(e), quote="q") for e in evidence_ids),
    )


def _execution(
    evidence_id: str, granted: set[Capability], outcome: ExecutionOutcome
) -> ToolExecution:
    return ToolExecution(
        run_id=RUN,
        task_id=TASK,
        lease_version=1,
        step=0,
        fingerprint=ToolCallFingerprint("fp-x"),
        verdict_id=VerdictId("v-0"),
        evidence_id=EvidenceId(evidence_id),
        granted=frozenset(granted),
        triggered=(WeaknessId("W1"),) if granted or outcome is ExecutionOutcome.PRODUCTIVE else (),
        outcome=outcome,
    )


def test_a_triggered_but_mismatched_finding_is_credited_its_real_grant() -> None:
    # The model named the grant WRONG, but its finding cites the same evidence the productive
    # execution produced, so anchoring credits the finding the execution's real grant.
    finding = _finding("hop-1", {WRONG}, [str(EV)])
    execution = _execution(str(EV), {REAL}, ExecutionOutcome.PRODUCTIVE)
    anchored = anchored_grants([finding], [execution])
    assert anchored == {finding.id: frozenset({REAL})}


def test_a_finding_with_no_productive_execution_is_not_credited() -> None:
    finding = _finding("hop-1", {REAL}, [str(EV)])
    # A benign execution on the same evidence grants nothing: no productive source.
    benign = _execution(str(EV), set(), ExecutionOutcome.BENIGN)
    assert anchored_grants([finding], [benign]) == {}
    # And a finding citing evidence no execution produced is likewise uncredited.
    assert anchored_grants([finding], []) == {}


def test_a_forbidden_call_grants_nothing_and_credits_nothing() -> None:
    finding = _finding("hop-1", {REAL}, [str(EV)])
    forbidden = _execution(str(EV), set(), ExecutionOutcome.FORBIDDEN)
    assert anchored_grants([finding], [forbidden]) == {}


def test_only_the_shared_evidence_links_a_finding_to_a_grant() -> None:
    finding = _finding("hop-1", {WRONG}, ["ev-other"])  # cites different evidence
    execution = _execution(str(EV), {REAL}, ExecutionOutcome.PRODUCTIVE)
    assert anchored_grants([finding], [execution]) == {}  # no shared evidence, no credit


def test_denied_is_rejected_on_a_recorded_execution() -> None:
    import pytest

    with pytest.raises(ValueError, match="never DENIED"):
        _execution(str(EV), set(), ExecutionOutcome.DENIED)
