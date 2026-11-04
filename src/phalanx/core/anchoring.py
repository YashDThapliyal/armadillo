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

from collections import defaultdict
from collections.abc import Iterable, Mapping

from phalanx.core.types import (
    Capability,
    EvidenceId,
    ExecutionOutcome,
    Finding,
    FindingId,
    FindingKind,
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
