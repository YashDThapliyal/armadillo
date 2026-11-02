"""Chainer: trusted code searches recorded findings for chains. The model can only comment.

The search reads ``TaskContext.graph.findings``, which is what was recorded before this attempt
began. Findings the model reports in this attempt are not in it, and its other output is never read
here, so no hop can come from anything but a finding that already exists.

``grants`` on those findings are claims. Search uses them to choose what is worth trying, and only
the validator's replay can show that a chain works.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from phalanx.agents.prompts import CHAINER_PROMPT
from phalanx.agents.roles.common import fence_untrusted, hop_view, parse_subject, render_call
from phalanx.agents.types import CommitContext, CommitPlan, TaskContext
from phalanx.core.chains import find_chains
from phalanx.core.ids import chain_id, task_id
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
    ValidatePayload,
    Weakness,
    WeaknessId,
)
from phalanx.events.schema import ChainProposed
from phalanx.llm.interface import ModelRole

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


def _hops(finding: Finding) -> tuple[ChainHop, ...]:
    """One record per replay call, so a replay runs everything the finding says it takes.

    Nothing is trimmed: which calls truly trigger is ground truth, and this search reads only
    claims. So the validator judges these records as one hop per finding: see ``first_idle_hop``.
    """
    return tuple(
        ChainHop(finding_id=finding.id, call=call, requires=finding.requires, grants=finding.grants)
        for call in finding.replay
    )


def propose_chains(
    run_id: RunId,
    entry: frozenset[Capability],
    target: Capability,
    findings: Iterable[Finding],
    *,
    max_hops: int,
) -> tuple[Chain, ...]:
    """Every irredundant chain the findings claim to form, in the order the search returns them."""
    recorded = {finding.id: finding for finding in findings}
    weaknesses = (_as_weakness(finding) for finding in recorded.values())
    usable = (weakness for weakness in weaknesses if weakness is not None)
    found = find_chains(entry, usable, target, max_length=max_hops)
    hop_lists = (
        tuple(hop for step in steps for hop in _hops(recorded[FindingId(step.id)]))
        for steps in found
    )
    return tuple(
        Chain(id=chain_id(run_id, hops), run_id=run_id, target=target, hops=hops)
        for hops in hop_lists
    )


def _validate_draft(run_id: RunId, chain: ChainId) -> TaskDraft:
    """Keyed by the chain, so finding a chain again does not validate it again."""
    return TaskDraft(
        id=task_id(run_id, TaskType.VALIDATE, chain),
        run_id=run_id,
        type=TaskType.VALIDATE,
        payload=ValidatePayload(chain_id=chain),
    )


def _proposed_event(chain: Chain, findings: Mapping[FindingId, Finding]) -> EventDraft:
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
        payload=ChainProposed(chain_id=chain.id, hops=hops).model_dump(mode="json"),
    )


@dataclass(frozen=True)
class ChainerRole:
    """``entry`` is the run's seeded attacker state, read before any task can have added to it."""

    entry: frozenset[Capability]
    target: Capability
    max_hops: int
    max_output_tokens: int

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.CHAINER

    @property
    def system_prompt(self) -> str:
        return CHAINER_PROMPT

    @property
    def needs_every_decision(self) -> bool:
        return False

    def script_key(self, task: Task) -> str:
        return SCRIPT_KEY

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        return None

    def _search(self, run_id: RunId, findings: Iterable[Finding]) -> tuple[Chain, ...]:
        return propose_chains(run_id, self.entry, self.target, findings, max_hops=self.max_hops)

    def render_first_message(self, context: TaskContext) -> str:
        chains = self._search(context.task.run_id, context.graph.findings)
        if not chains:
            return "The search found no chain. Answer with an empty findings list."
        titles = {finding.id: finding.title for finding in context.graph.findings}
        views = [
            [
                {"finding": titles[hop.finding_id], "call": render_call(hop.call)}
                for hop in chain.hops
            ]
            for chain in chains
        ]
        return f"Candidate chains:\n{fence_untrusted(json.dumps(views, sort_keys=True, indent=1))}"

    def build_commit(self, context: CommitContext) -> CommitPlan:
        run_id = context.context.task.run_id
        recorded = context.context.graph.findings
        chains = self._search(run_id, recorded)
        by_id = {finding.id: finding for finding in recorded}
        return CommitPlan(
            chains=chains,
            follow_ups=tuple(_validate_draft(run_id, chain.id) for chain in chains),
            events=tuple(_proposed_event(chain, by_id) for chain in chains),
        )
