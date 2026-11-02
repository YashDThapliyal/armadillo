"""Deterministic IDs. Two agents describing the same thing get the same ID, so writes merge.

Every ID is the SHA-256 of a domain tag plus a canonical JSON encoding of its parts. JSON gives
unambiguous boundaries between parts, so ``("ab", "c")`` and ``("a", "bc")`` cannot collide. The
domain tag stops an ID of one type from colliding with an ID of another. Evidence is the exception:
its ID is the plain hash of its content, which is what "content-addressed" promises.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable

from phalanx.core.types import (
    ChainHop,
    ChainId,
    EdgeId,
    EdgeKind,
    EvidenceId,
    FindingId,
    FindingKind,
    NodeId,
    NodeKind,
    RunId,
    TaskId,
    TaskType,
    ToolCall,
    ToolCallFingerprint,
    VerdictId,
)


def _derive(domain: str, *parts: str | None) -> str:
    encoded = json.dumps([domain, *parts], ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def evidence_id(content: str) -> EvidenceId:
    """The SHA-256 of the UTF-8 content, and nothing else."""
    return EvidenceId(hashlib.sha256(content.encode("utf-8")).hexdigest())


def finding_id(run_id: RunId, kind: FindingKind, subject: str, key: str) -> FindingId:
    """Identity of a finding: what it describes, independent of who found it or how they said it."""
    return FindingId(_derive("finding", run_id, kind.value, subject, key))


def task_id(run_id: RunId, task_type: TaskType, dedupe_key: str) -> TaskId:
    """Identity of a task. Re-emitting a follow-up with the same key resolves to the same task."""
    return TaskId(_derive("task", run_id, task_type.value, dedupe_key))


def chain_id(run_id: RunId, hops: Iterable[ChainHop]) -> ChainId:
    """Identity of a chain: each hop's finding and exact replay call, in order.

    The call is part of identity because the same findings replayed differently are a different
    candidate. A corrected proposal must not inherit the rejection of an earlier attempt.
    """
    parts = [part for hop in hops for part in (hop.finding_id, tool_call_fingerprint(hop.call))]
    return ChainId(_derive("chain", run_id, *parts))


def node_id(run_id: RunId, kind: NodeKind, label: str) -> NodeId:
    return NodeId(_derive("node", run_id, kind.value, label))


def edge_id(run_id: RunId, kind: EdgeKind, src: NodeId, dst: NodeId) -> EdgeId:
    return EdgeId(_derive("edge", run_id, kind.value, src, dst))


def normalize_target(target: str) -> str:
    """The one definition of when two written targets mean the same thing."""
    return target.strip().lower()


def tool_call_fingerprint(call: ToolCall) -> ToolCallFingerprint:
    """A normalized action key for the verdict cache: case and surrounding space do not matter.

    Safe only because a valid scenario cannot hold two names that normalize to the same target.
    """
    return ToolCallFingerprint(
        _derive(
            "tool_call",
            call.tool.value,
            normalize_target(call.target),
            None if call.port is None else str(call.port),
            call.path,
            call.token,
            call.payload,
        )
    )


def verdict_id(run_id: RunId, task: TaskId, lease_version: int, step: int) -> VerdictId:
    """Identity of one decision: a retried attempt gets a new lease version, so a new verdict."""
    return VerdictId(_derive("verdict", run_id, task, str(lease_version), str(step)))
