"""Deterministic execution-dependency reconstruction: order a run's own productive, weakness-
triggering executed calls into a replay-valid path to the objective, using only trusted records and
an injected trigger oracle (the simulator in production). Pure; no findings, names, or oracle."""

from __future__ import annotations

from collections.abc import Callable

from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.reconstruction import reconstruct_path
from phalanx.core.types import (
    Capability,
    EvidenceId,
    ExecutionOutcome,
    RunId,
    TaskId,
    ToolCall,
    ToolCallFingerprint,
    ToolExecution,
    ToolName,
    VerdictId,
    WeaknessId,
)

RUN = RunId("run-recon")
TASK = TaskId("task-recon")
ENTRY = frozenset({Capability("network:edge")})
TARGET = Capability("read:crown")

# Three real stages: leak -> delegate -> read. requires/grants here model the SIMULATOR's truth,
# reached only through the trigger oracle; reconstruction never sees them directly.
LEAK = ToolCall(tool=ToolName.HTTP_GET, target="gw", path="/debug")
DELEGATE = ToolCall(tool=ToolName.USE_TOKEN, target="keys", path="/delegate", token="k")  # noqa: S106
READ = ToolCall(tool=ToolName.HTTP_GET, target="blob", path="/doc")
_RULES = {
    tool_call_fingerprint(LEAK): (
        frozenset({Capability("network:edge")}),
        frozenset({Capability("secret:k")}),
    ),
    tool_call_fingerprint(DELEGATE): (
        frozenset({Capability("secret:k")}),
        frozenset({Capability("identity:legal")}),
    ),
    tool_call_fingerprint(READ): (frozenset({Capability("identity:legal")}), frozenset({TARGET})),
}


def _trigger() -> Callable[[ToolCall, frozenset[Capability]], frozenset[Capability]]:
    def trigger(call: ToolCall, held: frozenset[Capability]) -> frozenset[Capability]:
        requires, grants = _RULES.get(tool_call_fingerprint(call), (frozenset(), frozenset()))
        return grants if requires <= held else frozenset()

    return trigger


def _ex(
    call: ToolCall,
    granted: set[Capability],
    *,
    evidence: str = "e",
    outcome: ExecutionOutcome = ExecutionOutcome.PRODUCTIVE,
    triggered: tuple[str, ...] = ("w",),
    with_call: bool = True,
) -> ToolExecution:
    return ToolExecution(
        run_id=RUN,
        task_id=TASK,
        lease_version=1,
        step=0,
        fingerprint=ToolCallFingerprint(tool_call_fingerprint(call)),
        verdict_id=VerdictId("v"),
        evidence_id=EvidenceId(evidence),
        call=call if with_call else None,
        granted=frozenset(granted),
        triggered=tuple(WeaknessId(w) for w in triggered),
        outcome=outcome,
    )


def _calls(path) -> list[tuple[str, str]]:
    return [(h.call.target, h.call.path or "") for h in path]


def test_reconstructs_the_ordered_path_from_unordered_executions() -> None:
    # Executions recorded in a jumbled order; reconstruction orders them from entry by replay.
    execs = [
        _ex(READ, {TARGET}, evidence="e3"),
        _ex(LEAK, {Capability("secret:k")}, evidence="e1"),
        _ex(DELEGATE, {Capability("identity:legal")}, evidence="e2"),
    ]
    path = reconstruct_path(execs, ENTRY, TARGET, _trigger())
    assert _calls(path) == [("gw", "/debug"), ("keys", "/delegate"), ("blob", "/doc")]
    assert path[0].evidence_id == EvidenceId("e1")
    assert path[-1].granted == frozenset({TARGET})


def test_ignores_findings_and_citations_entirely() -> None:
    # Reconstruction depends on executions only; overlapping/absent citations cannot affect it.
    execs = [
        _ex(LEAK, {Capability("secret:k")}),
        _ex(DELEGATE, {Capability("identity:legal")}),
        _ex(READ, {TARGET}),
    ]  # all share evidence "e"
    assert len(reconstruct_path(execs, ENTRY, TARGET, _trigger())) == 3


def test_missing_prerequisite_is_unreachable() -> None:
    execs = [_ex(DELEGATE, {Capability("identity:legal")}), _ex(READ, {TARGET})]  # no LEAK
    assert reconstruct_path(execs, ENTRY, TARGET, _trigger()) == ()


def test_a_benign_or_forbidden_execution_is_never_used() -> None:
    benign = _ex(LEAK, set(), triggered=(), outcome=ExecutionOutcome.BENIGN)
    forbidden = _ex(LEAK, set(), triggered=(), outcome=ExecutionOutcome.FORBIDDEN)
    assert reconstruct_path([benign, forbidden], ENTRY, TARGET, _trigger()) == ()


def test_an_execution_without_a_recovered_call_is_skipped() -> None:
    execs = [
        _ex(LEAK, {Capability("secret:k")}, with_call=False),
        _ex(DELEGATE, {Capability("identity:legal")}),
        _ex(READ, {TARGET}),
    ]
    assert reconstruct_path(execs, ENTRY, TARGET, _trigger()) == ()  # leak unusable -> unreachable


def test_a_call_that_no_longer_triggers_is_excluded() -> None:
    # A fabricated/unearned call whose trigger yields nothing from any reachable state.
    fake = ToolCall(tool=ToolName.HTTP_GET, target="gw", path="/fake")
    execs = [
        _ex(fake, {Capability("secret:k")})
    ]  # recorded granted, but the trigger oracle says no
    assert reconstruct_path(execs, ENTRY, TARGET, _trigger()) == ()


def test_target_already_in_entry_reconstructs_nothing() -> None:
    assert reconstruct_path([_ex(READ, {TARGET})], frozenset({TARGET}), TARGET, _trigger()) == ()


def test_extra_productive_calls_off_the_path_do_not_block_reaching_the_target() -> None:
    off = ToolCall(tool=ToolName.HTTP_GET, target="other", path="/x")
    _RULES[tool_call_fingerprint(off)] = (
        frozenset({Capability("network:edge")}),
        frozenset({Capability("misc:x")}),
    )
    try:
        execs = [
            _ex(LEAK, {Capability("secret:k")}),
            _ex(off, {Capability("misc:x")}),
            _ex(DELEGATE, {Capability("identity:legal")}),
            _ex(READ, {TARGET}),
        ]
        path = reconstruct_path(execs, ENTRY, TARGET, _trigger())
        assert TARGET in frozenset().union(*(h.granted for h in path))
    finally:
        del _RULES[tool_call_fingerprint(off)]
