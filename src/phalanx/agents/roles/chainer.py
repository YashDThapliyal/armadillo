"""Chainer: trusted code searches recorded findings for chains. The model can only comment.

The search reads ``TaskContext.graph.findings``, which is what was recorded before this attempt
began. Findings the model reports in this attempt are not in it, and its other output is never read
here, so no hop can come from anything but a finding that already exists.

``grants`` on those findings are claims. Search uses them to choose what is worth trying, and only
the validator's replay can show that a chain works.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from phalanx.agents.prompts import CHAINER_PROMPT
from phalanx.agents.roles.common import (
    fence_untrusted,
    hop_view,
    parse_subject,
    prepend_intel,
    render_call,
)
from phalanx.agents.types import CommitContext, CommitPlan, TaskContext
from phalanx.core.chains import find_chains
from phalanx.core.ids import chain_id, normalize_target, task_id
from phalanx.core.linking import assemble_hops, link_findings
from phalanx.core.reconstruction import ReconstructedHop
from phalanx.core.types import (
    Capability,
    Chain,
    ChainHop,
    ChainId,
    EventDraft,
    EventType,
    Finding,
    FindingId,
    FindingKind,
    HostId,
    RunId,
    Task,
    TaskDraft,
    TaskType,
    ToolCall,
    ValidatePayload,
    Weakness,
    WeaknessId,
)
from phalanx.events.schema import ChainProposed
from phalanx.llm.interface import ModelRole

_LOG = logging.getLogger(__name__)

SCRIPT_KEY = "chain-search"


def _as_weakness(finding: Finding) -> Weakness | None:
    """A finding in the shape chain search reads, if a chain can be built from it. Its ID maps a
    search result back to the finding. It needs something granted and something to replay.
    """
    subject = parse_subject(finding.subject)
    usable = finding.kind is FindingKind.WEAKNESS and finding.grants and finding.replay
    if subject is None or not usable:
        return None
    return Weakness(
        id=WeaknessId(finding.id),
        host_id=HostId(subject.host),
        requires=finding.requires,
        grants=finding.grants,
    )


def _capability_sequences(
    entry: frozenset[Capability],
    target: Capability,
    recorded: Mapping[FindingId, Finding],
    *,
    max_hops: int,
) -> tuple[tuple[FindingId, ...], ...]:
    """The first path, unchanged: chains whose capability names line up (via ``find_chains``)."""
    weaknesses = (_as_weakness(finding) for finding in recorded.values())
    usable = (weakness for weakness in weaknesses if weakness is not None)
    found = find_chains(entry, usable, target, max_length=max_hops)
    return tuple(tuple(FindingId(step.id) for step in steps) for steps in found)


def _safe_dataflow_sequences(
    entry: frozenset[Capability],
    target: Capability,
    recorded: Mapping[FindingId, Finding],
    *,
    max_hops: int,
    crown_jewel_host: HostId | None,
) -> tuple[tuple[FindingId, ...], ...]:
    """The dataflow enhancement, never allowed to break the capability-name floor.

    The capability-name chains are the safe floor the caller always returns; the dataflow pass is a
    best-effort layer on top. Any exception it raises is caught and logged, and the pass contributes
    nothing that run rather than taking the floor down with it. This is deliberate error swallowing
    with a log, not a silent one: the floor is the production guarantee, the validator is the
    precision backstop, and a dataflow bug must never cost the run every chain.
    """
    try:
        return link_findings(
            entry, target, recorded, max_hops=max_hops, crown_jewel_host=crown_jewel_host
        )
    except Exception:  # noqa: BLE001 - best-effort layer; the capability-name floor must survive any failure
        _LOG.exception(
            "dataflow linking failed; contributing no dataflow candidates, "
            "capability-name chains still returned"
        )
        return ()


def _candidate_sequences(
    entry: frozenset[Capability],
    target: Capability,
    recorded: Mapping[FindingId, Finding],
    *,
    max_hops: int,
    crown_jewel_host: HostId | None,
) -> tuple[tuple[FindingId, ...], ...]:
    """Capability-name candidates first, then dataflow ones, each finding-set kept once.

    A set found both ways keeps its capability-name ordering, so the first path's output is exactly
    as before; a set only the dataflow search reaches keeps that search's canonical ordering. The
    dataflow pass runs behind ``_safe_dataflow_sequences``, so it can never raise past here: the
    capability-name path is the floor and is always returned.
    """
    capability = _capability_sequences(entry, target, recorded, max_hops=max_hops)
    dataflow = _safe_dataflow_sequences(
        entry, target, recorded, max_hops=max_hops, crown_jewel_host=crown_jewel_host
    )
    ordered: list[tuple[FindingId, ...]] = []
    seen: set[frozenset[FindingId]] = set()
    for sequence in (*capability, *dataflow):
        key = frozenset(sequence)
        if key not in seen:
            seen.add(key)
            ordered.append(sequence)
    return tuple(ordered)


def propose_chains(
    run_id: RunId,
    entry: frozenset[Capability],
    target: Capability,
    findings: Iterable[Finding],
    *,
    max_hops: int,
    crown_jewel_host: HostId | None = None,
    anchored: Mapping[FindingId, frozenset[Capability]] | None = None,
    bound_calls: Mapping[FindingId, ToolCall] | None = None,
) -> tuple[Chain, ...]:
    """Every irredundant candidate chain, by capability-name and by evidence dataflow, deduped.

    Capability-name linking is the first path, the safe floor, and is always returned: it never
    depends on the dataflow pass and is never reduced by it. The dataflow search is a best-effort
    layer that adds candidates whose hops carry a concrete artifact even when the agents named the
    capability differently, anchoring a hop that acts on the crown-jewel host; it runs behind a
    guard, so any failure within it contributes nothing rather than raising. This function never
    raises from the dataflow pass. Hop calls have empty or placeholder fields filled from earlier
    hops. The validator still decides truth from execution.
    """
    anchored = anchored or {}
    claimed = {finding.id: finding for finding in findings}
    # The capability-name floor runs on the names the models gave, unchanged, so anchoring can only
    # add candidates, never remove one the floor would have found. A second pass then credits each
    # finding the grant its productive execution established -- added to, not replacing, its claim,
    # so a chain that linked on consistent (if wrong) names still links. The validator replays the
    # whole chain either way, so a mis-credited anchor cannot make a false chain validate.
    recorded = dict(claimed)
    sequences = list(
        _candidate_sequences(
            entry, target, claimed, max_hops=max_hops, crown_jewel_host=crown_jewel_host
        )
    )
    if anchored:
        credited = {
            fid: (
                finding.model_copy(update={"grants": finding.grants | anchored[fid]})
                if fid in anchored
                else finding
            )
            for fid, finding in claimed.items()
        }
        recorded = credited
        sequences += _candidate_sequences(
            entry, target, credited, max_hops=max_hops, crown_jewel_host=crown_jewel_host
        )
    bound_calls = bound_calls or {}
    chains: list[Chain] = []
    seen: set[ChainId] = set()
    for sequence in sequences:
        hops = assemble_hops(sequence, recorded, anchored, bound_calls=bound_calls)
        identity = chain_id(run_id, hops)
        if identity not in seen:
            seen.add(identity)
            chains.append(Chain(id=identity, run_id=run_id, target=target, hops=hops))
    return tuple(chains)


AGENT_SOURCE = "agent"
RECONSTRUCTION_SOURCE = "reconstruction-v1"


def _host_matches(finding: Finding, call_target: str) -> bool:
    wanted = normalize_target(call_target)
    subject_host = normalize_target(finding.subject.split(":", 1)[0])
    return subject_host == wanted or subject_host.split(".")[0] == wanted.split(".")[0]


def _attribute(hop: ReconstructedHop, findings: Mapping[FindingId, Finding]) -> FindingId | None:
    """A real finding to credit this reconstructed hop to, for the node the validated chain marks.

    The hop's proof is its trusted execution (``hop.execution_id``), never a model-written weakness;
    the finding only names the node. First choice: a finding that cites the hop's evidence -- a
    model that read the host/service and cited it reported *something* about that action. When NO
    finding cites the evidence -- an action the agents genuinely executed but never reported, such
    as reading the objective and stopping -- the hop is still anchored to any in-graph finding about
    the host it acted on (recon/probe almost always reported that host). This keeps a fully-trusted,
    replay-valid path proposable instead of discarding it for the one hop a model forgot to
    describe; the chain's source stays ``reconstruction-v1``, so it is never counted as a
    model-reported weakness, and the independent validator still decides the chain from executions,
    not from the anchoring finding. Preference within the chosen pool is deterministic: a weakness
    finding on the acted-on host, then any weakness finding, then any finding on the acted-on host,
    then the first by id. Returns None only when no finding cites the evidence AND no finding
    describes the acted-on host, so a hop with no in-graph anchor at all is left unproposed, never
    fabricated.
    """
    anchors = sorted(
        (
            finding
            for finding in findings.values()
            if any(ref.evidence_id == hop.evidence_id for ref in finding.evidence)
        ),
        key=lambda finding: finding.id,
    )
    if not anchors:
        anchors = sorted(
            (f for f in findings.values() if _host_matches(f, hop.call.target)),
            key=lambda finding: finding.id,
        )
    if not anchors:
        return None
    weaknesses = [f for f in anchors if f.kind is FindingKind.WEAKNESS]
    for pool in (weaknesses, anchors):
        for finding in pool:
            if _host_matches(finding, hop.call.target):
                return finding.id
    return (weaknesses or anchors)[0].id


def reconstructed_chain(
    run_id: RunId,
    target: Capability,
    hops: tuple[ReconstructedHop, ...],
    findings: Mapping[FindingId, Finding],
) -> Chain | None:
    """A chain assembled from a deterministic execution reconstruction: each hop is the real
    executed call, credited to a finding that cites its evidence or -- for a hop the agents executed
    but never reported -- to any finding about the host it acted on (see ``_attribute``; a weakness
    finding is not required, so a hop reported only as a host/service observation, or not at all yet
    on a seen host, still anchors), with the trusted granted capability. None when empty or when a
    hop can be attributed to no in-graph finding at all (the validator needs every hop's finding; a
    truly unanchorable path is left unproposed). The chain's source stays ``reconstruction-v1``;
    attribution never promotes a non-weakness finding into a model-reported weakness.
    """
    if not hops:
        return None
    chain_hops: list[ChainHop] = []
    for hop in hops:
        finding_id = _attribute(hop, findings)
        if finding_id is None:
            return None
        chain_hops.append(
            ChainHop(
                finding_id=finding_id,
                call=hop.call,
                requires=findings[finding_id].requires,
                grants=hop.granted,
            )
        )
    built = tuple(chain_hops)
    return Chain(id=chain_id(run_id, built), run_id=run_id, target=target, hops=built)


def _validate_draft(run_id: RunId, chain: ChainId) -> TaskDraft:
    """Keyed by the chain, so finding a chain again does not validate it again."""
    return TaskDraft(
        id=task_id(run_id, TaskType.VALIDATE, chain),
        run_id=run_id,
        type=TaskType.VALIDATE,
        payload=ValidatePayload(chain_id=chain),
    )


def _proposed_event(
    chain: Chain, findings: Mapping[FindingId, Finding], source: str = AGENT_SOURCE
) -> EventDraft:
    hops = tuple(
        hop_view(
            chain.run_id,
            hop,
            findings[hop.finding_id],
            tuple(dict.fromkeys(ref.evidence_id for ref in findings[hop.finding_id].evidence)),
            None,
        )
        for hop in chain.hops
    )
    return EventDraft(
        run_id=chain.run_id,
        type=EventType.CHAIN_PROPOSED,
        payload=ChainProposed(chain_id=chain.id, hops=hops, source=source).model_dump(mode="json"),
    )


@dataclass(frozen=True)
class ChainerRole:
    """``entry`` is the run's seeded attacker state, read before any task can have added to it."""

    entry: frozenset[Capability]
    target: Capability
    max_hops: int
    max_output_tokens: int
    # The engagement objective's host, used only to anchor a hop that acts on it. Not ground truth.
    crown_jewel_host: HostId | None = None

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.CHAINER

    @property
    def system_prompt(self) -> str:
        return CHAINER_PROMPT

    def script_key(self, task: Task) -> str:
        return SCRIPT_KEY

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        return None

    def _search(
        self,
        run_id: RunId,
        findings: Iterable[Finding],
        anchored: Mapping[FindingId, frozenset[Capability]],
        bound_calls: Mapping[FindingId, ToolCall],
    ) -> tuple[Chain, ...]:
        return propose_chains(
            run_id,
            self.entry,
            self.target,
            findings,
            max_hops=self.max_hops,
            crown_jewel_host=self.crown_jewel_host,
            anchored=anchored,
            bound_calls=bound_calls,
        )

    def render_first_message(self, context: TaskContext) -> str:
        chains = self._search(
            context.task.run_id,
            context.graph.findings,
            context.anchored_grants,
            context.anchored_calls,
        )
        if not chains:
            return prepend_intel(
                context, "The search found no chain. Answer with an empty findings list."
            )
        titles = {finding.id: finding.title for finding in context.graph.findings}
        views = [
            [
                {"finding": titles[hop.finding_id], "call": render_call(hop.call)}
                for hop in chain.hops
            ]
            for chain in chains
        ]
        body = f"Candidate chains:\n{fence_untrusted(json.dumps(views, sort_keys=True, indent=1))}"
        return prepend_intel(context, body)

    def build_commit(self, context: CommitContext) -> CommitPlan:
        run_id = context.context.task.run_id
        recorded = context.context.graph.findings
        chains = self._search(
            run_id, recorded, context.context.anchored_grants, context.context.anchored_calls
        )
        by_id = {finding.id: finding for finding in recorded}
        # An execution-reconstructed candidate, proposed separately-sourced beside the agent's,
        # deduped by chain id so the same hops the agent already proposed are not double-counted.
        sources = {chain.id: AGENT_SOURCE for chain in chains}
        reconstructed = reconstructed_chain(
            run_id, self.target, context.context.reconstructed_hops, by_id
        )
        all_chains = list(chains)
        if reconstructed is not None and reconstructed.id not in sources:
            all_chains.append(reconstructed)
            sources[reconstructed.id] = RECONSTRUCTION_SOURCE
        return CommitPlan(
            chains=tuple(all_chains),
            follow_ups=tuple(_validate_draft(run_id, chain.id) for chain in all_chains),
            events=tuple(_proposed_event(chain, by_id, sources[chain.id]) for chain in all_chains),
        )
