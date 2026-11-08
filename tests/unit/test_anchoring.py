"""Trigger-to-finding anchoring: a hop is credited the grant its PRODUCTIVE execution recorded,
linked to the finding by shared evidence, regardless of how the model named it."""

from __future__ import annotations

from phalanx.core.anchoring import anchored_calls, anchored_grants
from phalanx.core.ids import finding_id, tool_call_fingerprint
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


# --- anchored_calls: bind a hop's replay CALL to its real triggering execution, like the grant ---

# The model wrote a WRONG replay call in _finding ("/x"); the real triggering call is this one.
REAL_CALL = ToolCall(tool=ToolName.HTTP_GET, target="gateway-01", path="/keys/debug")
OTHER_CALL = ToolCall(
    tool=ToolName.USE_TOKEN,
    target="keyservice-01",
    path="/delegate",
    token="t",  # noqa: S106 - a fake token fixture, not a secret
)


def _exec_call(
    evidence_id: str,
    call: ToolCall | None,
    *,
    granted: set[Capability] | None = None,
    triggered: tuple[str, ...] = ("W1",),
    outcome: ExecutionOutcome = ExecutionOutcome.PRODUCTIVE,
) -> ToolExecution:
    return ToolExecution(
        run_id=RUN,
        task_id=TASK,
        lease_version=1,
        step=0,
        fingerprint=ToolCallFingerprint(tool_call_fingerprint(call) if call else "fp-none"),
        verdict_id=VerdictId("v-0"),
        evidence_id=EvidenceId(evidence_id),
        call=call,
        granted=frozenset(granted if granted is not None else {REAL}),
        triggered=tuple(WeaknessId(w) for w in triggered),
        outcome=outcome,
    )


def test_binds_the_real_execution_call_over_a_wrong_model_replay() -> None:
    # The finding cites EV, whose productive, weakness-triggering execution ran REAL_CALL.
    # anchored_calls recovers that trusted call, not the model's "/x" replay.
    finding = _finding("hop-1", {WRONG}, [str(EV)])
    execution = _exec_call(str(EV), REAL_CALL)
    assert anchored_calls([finding], [execution]) == {finding.id: REAL_CALL}


def test_no_binding_without_a_productive_triggering_execution() -> None:
    finding = _finding("hop-1", {REAL}, [str(EV)])
    benign = _exec_call(
        str(EV), REAL_CALL, granted=set(), triggered=(), outcome=ExecutionOutcome.BENIGN
    )
    assert anchored_calls([finding], [benign]) == {}
    forbidden = _exec_call(
        str(EV), REAL_CALL, granted=set(), triggered=(), outcome=ExecutionOutcome.FORBIDDEN
    )
    assert anchored_calls([finding], [forbidden]) == {}
    assert anchored_calls([finding], []) == {}


def test_no_binding_without_shared_evidence() -> None:
    finding = _finding("hop-1", {WRONG}, ["ev-other"])  # cites different evidence
    execution = _exec_call(str(EV), REAL_CALL)
    assert anchored_calls([finding], [execution]) == {}


def test_ambiguous_citation_fails_closed() -> None:
    # The finding cites two evidences, each with a DIFFERENT trusted triggering call. We must not
    # arbitrarily pick one, so nothing is bound and the model replay stands (validator backstops).
    finding = _finding("hop-1", {WRONG}, ["ev-a", "ev-b"])
    exec_a = _exec_call("ev-a", REAL_CALL)
    exec_b = _exec_call("ev-b", OTHER_CALL)
    assert anchored_calls([finding], [exec_a, exec_b]) == {}


def test_same_call_on_several_evidence_still_binds() -> None:
    # The same trusted call recorded under two cited evidences is one distinct call: bind it.
    finding = _finding("hop-1", {WRONG}, ["ev-a", "ev-b"])
    exec_a = _exec_call("ev-a", REAL_CALL)
    exec_b = _exec_call("ev-b", REAL_CALL)
    assert anchored_calls([finding], [exec_a, exec_b]) == {finding.id: REAL_CALL}


def test_execution_without_a_recorded_call_does_not_bind() -> None:
    finding = _finding("hop-1", {WRONG}, [str(EV)])
    execution = _exec_call(str(EV), None)  # no call recovered from the verdict
    assert anchored_calls([finding], [execution]) == {}


def test_a_non_weakness_finding_never_binds() -> None:
    finding = _finding("hop-1", {WRONG}, [str(EV)]).model_copy(update={"kind": FindingKind.SERVICE})
    execution = _exec_call(str(EV), REAL_CALL)
    assert anchored_calls([finding], [execution]) == {}


def test_a_contested_execution_binds_to_no_finding() -> None:
    # Two weakness findings cite the same real triggering execution (a decoy copying a genuine
    # hop's evidence). One execution must not supply several findings' replay, so neither binds.
    real = _finding("hop-1", {WRONG}, [str(EV)])
    decoy = _finding("decoy", {WRONG}, [str(EV)])
    execution = _exec_call(str(EV), REAL_CALL)
    assert anchored_calls([real, decoy], [execution]) == {}
