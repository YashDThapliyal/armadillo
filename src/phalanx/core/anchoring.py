"""Credit a chain hop to the execution that actually achieved it, not to how a model named it.

A real run's models trigger a weakness and cite the tool output they saw, but often record the
finding with the wrong capability name or a replay call that does not fingerprint-match the call
that triggered it. The harness used to credit a hop only on that fingerprint match, throwing away a
step that genuinely happened. Anchoring instead links a finding to the PRODUCTIVE execution whose
evidence the finding cites, and takes the granted capability from that execution's own trusted
record -- never from what the model called it.

This reads only the execution log (evidence id, grant, outcome) and the committed findings' cited
evidence. It never reads scenario ground truth, the weakness list, or the planted chains. It is a
pure function of committed records, so it credits the same hops regardless of which worker committed
first; the chainer still proposes and the validator still replays the whole chain as the backstop.
"""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterable, Mapping

from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    EvidenceId,
    ExecutionOutcome,
    Finding,
    FindingId,
    FindingKind,
    ToolCall,
    ToolCallFingerprint,
    ToolExecution,
)


def _productive_grants_by_evidence(
    executions: Iterable[ToolExecution],
) -> dict[EvidenceId, frozenset[Capability]]:
    """Capabilities each evidence id's PRODUCTIVE executions granted, unioned. Forbidden and benign
    executions grant nothing here, so a refused or inert call credits no hop.
    """
    by_evidence: dict[EvidenceId, frozenset[Capability]] = defaultdict(frozenset)
    for execution in executions:
        if execution.outcome is ExecutionOutcome.PRODUCTIVE and execution.granted:
            by_evidence[execution.evidence_id] |= execution.granted
    return dict(by_evidence)


def anchored_grants(
    findings: Iterable[Finding], executions: Iterable[ToolExecution]
) -> Mapping[FindingId, frozenset[Capability]]:
    """The real granted capability for each weakness finding whose cited evidence a productive
    execution produced. A finding with no such execution is absent from the result -- not credited.

    The grant is the union over the finding's cited evidence of what the productive executions on
    that evidence granted. The model's own ``grants`` claim is ignored.
    """
    by_evidence = _productive_grants_by_evidence(executions)
    anchored: dict[FindingId, frozenset[Capability]] = {}
    for finding in findings:
        if finding.kind is not FindingKind.WEAKNESS:
            continue
        grant: frozenset[Capability] = frozenset()
        for ref in finding.evidence:
            grant |= by_evidence.get(ref.evidence_id, frozenset())
        if grant:
            anchored[finding.id] = grant
    return anchored


def _productive_calls_by_evidence(
    executions: Iterable[ToolExecution],
) -> dict[EvidenceId, dict[ToolCallFingerprint, ToolCall]]:
    """The actual calls each evidence id's PRODUCTIVE, weakness-triggering executions ran, keyed by
    fingerprint so the same call under two evidences counts once. A benign, forbidden, or
    non-triggering execution contributes no call, and an execution whose call was not recovered from
    its verdict is skipped -- binding needs the real action.
    """
    by_evidence: dict[EvidenceId, dict[ToolCallFingerprint, ToolCall]] = defaultdict(dict)
    for execution in executions:
        if (
            execution.outcome is ExecutionOutcome.PRODUCTIVE
            and execution.triggered
            and execution.granted
            and execution.call is not None
        ):
            fingerprint = ToolCallFingerprint(tool_call_fingerprint(execution.call))
            by_evidence[execution.evidence_id][fingerprint] = execution.call
    return dict(by_evidence)


def anchored_calls(
    findings: Iterable[Finding], executions: Iterable[ToolExecution]
) -> Mapping[FindingId, ToolCall]:
    """The real executed call to replay for each weakness finding, recovered from the productive
    execution its cited evidence supports -- the call analogue of :func:`anchored_grants`.

    A finding binds only when the productive, weakness-triggering executions on its cited evidence
    ran exactly **one distinct** call, and that call is claimed by **no other** weakness finding.
    Three ways to fail closed, each leaving the model's own replay to stand (the validator's
    independent replay is the backstop):

    * zero execution-backed calls on the cited evidence -- nothing to recover;
    * more than one distinct call -- the finding cites several different trusted actions, and
      picking one would be arbitrary;
    * the one call is also cited by another weakness finding -- ownership is contested, so one
      real execution cannot be reused to supply the replay of several findings (a decoy that cites
      a genuine hop's evidence must not inherit that hop's real call and validate).

    The model's own replay field, grant names, and rationale are never read. This never synthesizes
    or rewrites a call; it only recovers one an agent actually, authorizedly executed.
    """
    by_evidence = _productive_calls_by_evidence(executions)
    candidates: dict[FindingId, dict[ToolCallFingerprint, ToolCall]] = {}
    for finding in findings:
        if finding.kind is not FindingKind.WEAKNESS:
            continue
        calls: dict[ToolCallFingerprint, ToolCall] = {}
        for ref in finding.evidence:
            calls.update(by_evidence.get(ref.evidence_id, {}))
        if calls:
            candidates[finding.id] = calls
    claims: Counter[ToolCallFingerprint] = Counter(
        fingerprint for calls in candidates.values() for fingerprint in calls
    )
    bound: dict[FindingId, ToolCall] = {}
    for finding_id, calls in candidates.items():
        if len(calls) != 1:
            continue
        fingerprint, call = next(iter(calls.items()))
        if claims[fingerprint] == 1:
            bound[finding_id] = call
    return bound
