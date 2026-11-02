"""Deterministic IDs make duplicate writes merge, so their properties are tested directly."""

import hashlib

from hypothesis import given
from hypothesis import strategies as st

from phalanx.core.ids import (
    chain_id,
    evidence_id,
    finding_id,
    node_id,
    task_id,
    tool_call_fingerprint,
)
from phalanx.core.types import (
    Capability,
    ChainHop,
    FindingId,
    FindingKind,
    NodeKind,
    RunId,
    TaskType,
    ToolCall,
    ToolName,
)

RUN = RunId("run-1")


@given(st.text())
def test_evidence_id_equals_the_content_hash(content: str) -> None:
    try:
        expected = hashlib.sha256(content.encode("utf-8")).hexdigest()
    except UnicodeEncodeError:
        return  # lone surrogates cannot be stored or hashed; tool output is always valid text
    assert evidence_id(content) == expected


def test_evidence_id_known_answer() -> None:
    assert evidence_id("abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


@given(st.text(), st.text())
def test_finding_id_is_stable(subject: str, key: str) -> None:
    first = finding_id(RUN, FindingKind.WEAKNESS, subject, key)
    second = finding_id(RUN, FindingKind.WEAKNESS, subject, key)
    assert first == second


def test_finding_id_known_answer_guards_against_accidental_change() -> None:
    # Changing the derivation would orphan every stored ID, so it must be a deliberate decision.
    assert (
        finding_id(RUN, FindingKind.HOST, "web-01", "up")
        == hashlib.sha256(b'["finding","run-1","host","web-01","up"]').hexdigest()
    )


def test_finding_id_separates_every_part() -> None:
    base = finding_id(RUN, FindingKind.WEAKNESS, "web-01", "debug")
    assert base != finding_id(RunId("run-2"), FindingKind.WEAKNESS, "web-01", "debug")
    assert base != finding_id(RUN, FindingKind.SERVICE, "web-01", "debug")
    assert base != finding_id(RUN, FindingKind.WEAKNESS, "web-02", "debug")
    assert base != finding_id(RUN, FindingKind.WEAKNESS, "web-01", "other")


def test_finding_id_part_boundaries_cannot_be_confused() -> None:
    assert finding_id(RUN, FindingKind.HOST, "ab", "c") != finding_id(
        RUN, FindingKind.HOST, "a", "bc"
    )


def test_ids_of_different_types_do_not_collide() -> None:
    assert str(node_id(RUN, NodeKind.HOST, "x")) != str(task_id(RUN, TaskType.RECON, "x"))


def _hop(finding: str, path: str = "/x") -> ChainHop:
    return ChainHop(
        finding_id=FindingId(finding),
        call=ToolCall(tool=ToolName.HTTP_GET, target="web-01", path=path),
        grants=frozenset({Capability("read:x")}),
    )


def test_chain_id_depends_on_hop_order() -> None:
    a, b = _hop("a"), _hop("b")
    assert chain_id(RUN, [a, b]) == chain_id(RUN, [a, b])
    assert chain_id(RUN, [a, b]) != chain_id(RUN, [b, a])


def test_corrected_replay_is_a_different_chain() -> None:
    """A rejected proposal must not block a corrected one that reuses the same findings."""
    assert chain_id(RUN, [_hop("a", "/wrong")]) != chain_id(RUN, [_hop("a", "/right")])


def test_task_id_is_stable_for_the_same_follow_up() -> None:
    assert task_id(RUN, TaskType.PROBE, "web-01:80") == task_id(RUN, TaskType.PROBE, "web-01:80")
    assert task_id(RUN, TaskType.PROBE, "web-01:80") != task_id(RUN, TaskType.PROBE, "web-01:443")


def test_fingerprint_normalizes_target_but_not_content() -> None:
    base = ToolCall(tool=ToolName.SCAN, target="Vendor-01")
    assert tool_call_fingerprint(base) == tool_call_fingerprint(
        ToolCall(tool=ToolName.SCAN, target="  vendor-01 ")
    )
    assert tool_call_fingerprint(base) != tool_call_fingerprint(
        ToolCall(tool=ToolName.SCAN, target="vendor-01", port=80)
    )
    assert tool_call_fingerprint(
        ToolCall(tool=ToolName.READ_FILE, target="a", path="/A")
    ) != tool_call_fingerprint(ToolCall(tool=ToolName.READ_FILE, target="a", path="/a"))


def test_fingerprint_does_not_confuse_absent_with_empty() -> None:
    assert tool_call_fingerprint(
        ToolCall(tool=ToolName.HTTP_GET, target="a", path=None)
    ) != tool_call_fingerprint(ToolCall(tool=ToolName.HTTP_GET, target="a", path=""))
