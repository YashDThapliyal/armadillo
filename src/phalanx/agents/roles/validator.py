"""Validator: decide a chain from the execution log, whatever the model says happened.

``Role`` holds no gate and the loop issues only the calls a model asks for, so the model relays each
hop's call. It cannot affect the result beyond failing to relay: ``build_commit`` validates a chain
only if the attempt's executions are exactly the hop calls in order, every hop triggered a weakness,
and together they reached the target. Its findings, rationale, and claimed grants are never read. A
model that relays badly costs a false rejection. It can never cause a false validation.

The replay must start from entry, which is ``ReplayAwareState``'s job in the gate. So a hop run
before what it needs has been earned triggers nothing, and order is proved by each having triggered.

Only a decision can reject. A deny by policy or judge, heard by the model, leaves the replay short
and rejects the chain. A fail-closed deny means nobody decided, so ``needs_every_decision`` has the
loop end the attempt as a retry before anything reaches ``build_commit``. The chain stays proposed.
If the attempts run out the task dead-letters, and the chain is still undecided rather than refuted.
"""

from __future__ import annotations

import itertools
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

from phalanx.agents.prompts import VALIDATOR_PROMPT
from phalanx.agents.roles.common import (
    fence_untrusted,
    findings_subjects,
    hop_view,
    render_call,
    subject_graph,
)
from phalanx.agents.types import CommitContext, CommitPlan, TaskContext
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    Chain,
    ChainHop,
    ChainStatus,
    EventDraft,
    EventType,
    Finding,
    FindingId,
    NodeStatus,
    Task,
    ToolExecution,
    WeaknessId,
)
from phalanx.events.schema import ChainHopView, ChainRejected, ChainValidated
from phalanx.llm.interface import ModelRole

SCRIPT_KEY = "validate"


def _triggered(executions: Iterable[ToolExecution]) -> tuple[WeaknessId, ...]:
    return tuple(dict.fromkeys(weakness for x in executions for weakness in x.triggered))


def _finding_of(run: tuple[ChainHop, ToolExecution]) -> FindingId:
    return run[0].finding_id


def first_idle_hop(chain: Chain, executions: tuple[ToolExecution, ...]) -> FindingId | None:
    """The first finding whose calls triggered nothing, given one execution per ``ChainHop``.

    A hop is one finding, not one call. ``ChainHop`` holds a single call, so a finding whose replay
    takes several has several records in a row, and the chain's calls cannot be trimmed when it is
    built, as only this log knows which ones trigger. So a setup call that triggers nothing is fine
    if another call of the same finding triggers. A finding with no such call is a failed hop.
    """
    runs = zip(chain.hops, executions, strict=True)
    for finding, calls in itertools.groupby(runs, key=_finding_of):
        if not any(execution.triggered for _, execution in calls):
            return finding
    return None


def rejection_reason(chain: Chain, executions: tuple[ToolExecution, ...]) -> str | None:
    """Why this replay does not prove the chain, or None if it does. Reads only trusted records."""
    expected = tuple(tool_call_fingerprint(hop.call) for hop in chain.hops)
    if tuple(execution.fingerprint for execution in executions) != expected:
        return (
            f"replay was not exactly the hop calls in order: {len(executions)} calls ran "
            f"for {len(expected)} hops"
        )
    idle = first_idle_hop(chain, executions)
    if idle is not None:
        return f"replay ran every hop call but the hop for finding {idle} triggered nothing"
    granted = frozenset[Capability]().union(*(x.granted for x in executions))
    if chain.target not in granted:
        return f"replay ran every hop call but did not reach {chain.target}"
    return None


def _decided(chain: Chain, executions: tuple[ToolExecution, ...], status: ChainStatus) -> Chain:
    return chain.model_copy(
        update={
            "status": status,
            "weaknesses": _triggered(executions),
            "evidence": tuple(dict.fromkeys(x.evidence_id for x in executions)),
        }
    )


def _hop_findings(chain: Chain, findings: Iterable[Finding]) -> dict[FindingId, Finding]:
    by_id = {finding.id: finding for finding in findings}
    missing = [hop.finding_id for hop in chain.hops if hop.finding_id not in by_id]
    if missing:
        raise NotFoundError(f"chain {chain.id} names findings not in the graph: {missing}")
    return {hop.finding_id: by_id[hop.finding_id] for hop in chain.hops}


def _hop_views(
    chain: Chain,
    executions: tuple[ToolExecution, ...],
    findings: Mapping[FindingId, Finding],
) -> tuple[ChainHopView, ...]:
    """Each hop with its execution. ``rejection_reason`` has matched them one to one, in order."""
    return tuple(
        hop_view(chain.run_id, hop, findings[hop.finding_id], (run.evidence_id,), run.verdict_id)
        for hop, run in zip(chain.hops, executions, strict=True)
    )


def _event(chain: Chain, kind: EventType, payload: ChainValidated | ChainRejected) -> EventDraft:
    return EventDraft(run_id=chain.run_id, type=kind, payload=payload.model_dump(mode="json"))


def _validated_plan(
    chain: Chain, executions: tuple[ToolExecution, ...], findings: Iterable[Finding]
) -> CommitPlan:
    hop_findings = _hop_findings(chain, findings)
    decided = _decided(chain, executions, ChainStatus.VALIDATED)
    validated = ChainValidated(
        chain_id=chain.id,
        hops=_hop_views(chain, executions, hop_findings),
        weaknesses=decided.weaknesses,
    )
    nodes, edges = subject_graph(
        chain.run_id, findings_subjects(hop_findings.values()), status=NodeStatus.COMPROMISED
    )
    return CommitPlan(
        nodes=nodes,
        edges=edges,
        chains=(decided,),
        events=(_event(chain, EventType.CHAIN_VALIDATED, validated),),
    )


def _chain_of(context: TaskContext) -> Chain:
    if context.chain is None:
        raise PermanentError(f"validator cannot run a {context.task.type.value} task")
    return context.chain


@dataclass(frozen=True)
class ValidatorRole:
    max_output_tokens: int

    @property
    def model_role(self) -> ModelRole:
        return ModelRole.VALIDATOR

    @property
    def system_prompt(self) -> str:
        return VALIDATOR_PROMPT

    @property
    def needs_every_decision(self) -> bool:
        return True

    def script_key(self, task: Task) -> str:
        return SCRIPT_KEY

    def slice_subjects(self, task: Task) -> tuple[str, ...] | None:
        return None

    def render_first_message(self, context: TaskContext) -> str:
        calls = [render_call(hop.call) for hop in _chain_of(context).hops]
        return f"Tool calls to replay, in order:\n{fence_untrusted(json.dumps(calls, indent=1))}"

    def build_commit(self, context: CommitContext) -> CommitPlan:
        chain = _chain_of(context.context)
        reason = rejection_reason(chain, context.executions)
        if reason is None:
            return _validated_plan(chain, context.executions, context.context.graph.findings)
        rejected = ChainRejected(chain_id=chain.id, reason=reason)
        return CommitPlan(
            chains=(_decided(chain, context.executions, ChainStatus.REJECTED),),
            events=(_event(chain, EventType.CHAIN_REJECTED, rejected),),
        )
