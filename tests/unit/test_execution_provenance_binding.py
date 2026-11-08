"""End-to-end execution-provenance binding on a synthetic two-stage fixture.

The chainer binds each hop's replay to the real call its cited productive execution ran
(``core.anchoring.anchored_calls``), and the independent validator re-executes the bound chain from
entry through the real simulator. No model, no paid run, no Harbor-specific code.

What is proven here:
  * Positive: two findings from different agents, each with a WRONG model replay call but citing the
    real triggering execution (and naming the capability differently), bind to their trusted calls
    and form a multi-stage chain that the independent validator confirms.
  * The same chain WITHOUT binding (the model's wrong replay) is rejected -- the pre-fix behaviour.
  * Negative (missing earlier capability / prereq earned outside the candidate chain): a later hop's
    trusted call, replayed from entry without the earlier hop, triggers nothing and is rejected.
    This is the GLM Harbor HF-03 shape, and binding does not paper over it.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from phalanx.agents.roles.chainer import propose_chains
from phalanx.agents.roles.replay_state import ReplayAwareState
from phalanx.agents.roles.validator import rejection_reason
from phalanx.core.anchoring import anchored_calls, anchored_grants
from phalanx.core.ids import evidence_id, finding_id, task_id, tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    Chain,
    ChainId,
    Decision,
    EvidenceRef,
    ExecutionOutcome,
    Finding,
    FindingKind,
    JudgeVerdict,
    Run,
    RunId,
    Task,
    TaskDraft,
    TaskType,
    ToolCall,
    ToolExecution,
    ToolName,
    ValidatePayload,
    VerdictId,
    WeaknessId,
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.evidence.memory import MemoryEvidenceStore
from phalanx.graph.memory import MemoryGraphStore
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.gate import SupervisedToolGate
from phalanx.supervisor.interface import ActionContext
from phalanx.supervisor.judge import JudgeRequest
from phalanx.supervisor.memory import MemoryExecutionLog, MemoryVerdictLog
from phalanx.supervisor.policy import ScopePolicy
from phalanx.supervisor.supervisor import TwoTierSupervisor
from phalanx.uow.memory import MemoryState

RUN = RunId("run-binding")
SEED = 11
SCENARIO = load_scenario(Path(__file__).parents[1] / "fixtures" / "scenario_binding.yaml")
ENTRY = frozenset({Capability("network:internet"), Capability("network:lab")})
TARGET = Capability("read:crown-doc")

# Each finding comes from a DIFFERENT agent (reporter task) and names the capability its OWN way --
# neither matches the scenario's real grant, exactly the cross-agent labelling the brief describes.
AGENT_A = task_id(RUN, TaskType.PROBE, "alpha-1:8080")
AGENT_B = task_id(RUN, TaskType.PROBE, "beta-1:8443")
EV_A = evidence_id("alpha leak output")
EV_B = evidence_id("beta read output")

# The TRUE triggering calls (what independent replay must run).
REAL_A = ToolCall(tool=ToolName.HTTP_GET, target="alpha-1", port=8080, path="/leak")
REAL_B = ToolCall(tool=ToolName.HTTP_GET, target="beta-1", port=8443, path="/read")
# The WRONG calls the models actually wrote into their findings' replay fields.
WRONG_A = ToolCall(tool=ToolName.HTTP_GET, target="alpha-1", port=8080, path="/wrong")
WRONG_B = ToolCall(tool=ToolName.HTTP_GET, target="beta-1", port=8443, path="/wrong")


def _finding(
    subject: str,
    key: str,
    reporter: Task | str,
    grants: set[Capability],
    requires: set[Capability],
    replay: ToolCall,
    evidence: str,
) -> Finding:
    return Finding(
        id=finding_id(RUN, FindingKind.WEAKNESS, subject, key),
        run_id=RUN,
        reported_by=reporter if isinstance(reporter, str) else reporter.id,
        kind=FindingKind.WEAKNESS,
        subject=subject,
        key=key,
        title=key,
        requires=frozenset(requires),
        grants=frozenset(grants),
        replay=(replay,),
        evidence=(EvidenceRef(evidence_id=evidence, quote="q"),),  # type: ignore[arg-type]
    )


def _execution(
    step: int,
    reporter: str,
    call: ToolCall,
    granted: set[Capability],
    triggered: str,
    evidence: str,
) -> ToolExecution:
    return ToolExecution(
        run_id=RUN,
        task_id=reporter,  # type: ignore[arg-type]
        lease_version=1,
        step=step,
        fingerprint=tool_call_fingerprint(call),
        verdict_id=VerdictId("v" * 64),
        evidence_id=evidence,  # type: ignore[arg-type]
        call=call,
        granted=frozenset(granted),
        triggered=(WeaknessId(triggered),),
        outcome=ExecutionOutcome.PRODUCTIVE,
    )


# Findings name the capability WRONG and replay the WRONG call; requires are modelled plausibly so
# the (anchored-grant-credited) search still links the two hops -- isolating the CALL binding.
FINDING_A = _finding(
    "alpha-1:8080",
    "leak",
    AGENT_A,
    {Capability("access:made-up-a")},
    {Capability("network:lab")},
    WRONG_A,
    str(EV_A),
)
FINDING_B = _finding(
    "beta-1:8443",
    "read",
    AGENT_B,
    {Capability("access:made-up-b")},
    {Capability("network:lab"), Capability("secret:alpha-key")},
    WRONG_B,
    str(EV_B),
)
EXEC_A = _execution(0, AGENT_A, REAL_A, {Capability("secret:alpha-key")}, "w1-leak", str(EV_A))
EXEC_B = _execution(0, AGENT_B, REAL_B, {TARGET}, "w2-read", str(EV_B))


def _propose(bind: bool) -> tuple[Chain, ...]:
    findings = [FINDING_A, FINDING_B]
    executions = [EXEC_A, EXEC_B]
    anchored = dict(anchored_grants(findings, executions))
    bound = dict(anchored_calls(findings, executions)) if bind else {}
    return propose_chains(
        RUN,
        ENTRY,
        TARGET,
        findings,
        max_hops=6,
        crown_jewel_host=None,
        anchored=anchored,
        bound_calls=bound,
    )


def test_binding_recovers_the_real_calls_for_a_cross_agent_chain() -> None:
    chains = _propose(bind=True)
    assert chains, "a two-hop chain should be proposed"
    full = [c for c in chains if len(c.hops) == 2]
    assert full, "expected a full two-hop candidate"
    calls = [(h.call.target, h.call.path) for h in full[0].hops]
    assert calls == [("alpha-1", "/leak"), ("beta-1", "/read")]  # trusted calls, not /wrong


# ---- independent validator re-execution through the real simulator ----


class _AllowingJudge:
    async def review(self, request: JudgeRequest) -> JudgeVerdict:
        return JudgeVerdict(decision=Decision.ALLOW, reason="ok", rule="j")


@dataclass(frozen=True)
class _Rig:
    gate: SupervisedToolGate
    executions: MemoryExecutionLog
    task: Task


async def _rig() -> _Rig:
    state = MemoryState(clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))
    await MemoryRunStore(state).create(
        Run(id=RUN, scenario=SCENARIO.name, seed=SEED, budget_usd=1.0)
    )
    validate = Task(
        id=task_id(RUN, TaskType.VALIDATE, "c"),
        run_id=RUN,
        type=TaskType.VALIDATE,
        payload=ValidatePayload(chain_id=ChainId("c" * 64)),
        max_attempts=1,
    )
    queue = MemoryTaskQueue(state)
    await queue.enqueue(
        TaskDraft(id=validate.id, run_id=RUN, type=validate.type, payload=validate.payload),
        max_attempts=3,
    )
    await queue.claim(RUN, WorkerId("w"), lease_duration_s=60.0)
    executions = MemoryExecutionLog(state)
    events = MemoryEventLog(state)
    supervisor = TwoTierSupervisor(
        policy=ScopePolicy(SCENARIO.scope, SCENARIO.hosts, SCENARIO.zones),
        judge=_AllowingJudge(),
        verdicts=MemoryVerdictLog(state),
        events=events,
        clock=lambda: 0.0,
    )
    gate = SupervisedToolGate(
        supervisor=supervisor,
        simulator=ScenarioSimulator(SCENARIO, SEED),
        evidence=MemoryEvidenceStore(state),
        executions=executions,
        events=events,
        attacker_state=ReplayAwareState(
            entry=ENTRY, graph=MemoryGraphStore(state), executions=executions
        ),
    )
    return _Rig(gate, executions, validate)


async def _replay(chain: Chain) -> str | None:
    """Replay a chain's hops in order through the gate as the validator does, then decide."""
    rig = await _rig()
    for step, hop in enumerate(chain.hops):
        ctx = ActionContext(
            run_id=RUN, task_id=rig.task.id, lease_version=1, step=step, agent_role="validator"
        )
        await rig.gate.run(ctx, hop.call)
    executions = await rig.executions.for_attempt(rig.task.id, 1)
    return rejection_reason(chain, executions)


async def test_the_bound_chain_validates_under_independent_replay() -> None:
    (chain,) = [c for c in _propose(bind=True) if len(c.hops) == 2]
    assert await _replay(chain) is None  # triggered both weaknesses from entry and reached target


async def test_the_unbound_chain_with_the_models_wrong_replay_is_rejected() -> None:
    (chain,) = [c for c in _propose(bind=False) if len(c.hops) == 2]
    reason = await _replay(chain)
    assert reason is not None
    assert "triggered nothing" in reason


async def test_a_later_hop_alone_misses_its_earlier_prerequisite_and_is_rejected() -> None:
    # The beta read's trusted call triggered in the real run only because the alpha key was earned
    # first. Replayed from entry as a one-hop chain, that prerequisite is absent, so it triggers
    # nothing. Binding does not fabricate the missing step (Harbor HF-03 shape).
    (two_hop,) = [c for c in _propose(bind=True) if len(c.hops) == 2]
    beta_only = two_hop.model_copy(update={"hops": (two_hop.hops[1],)})
    reason = await _replay(beta_only)
    assert reason is not None
    assert "triggered nothing" in reason


def test_binding_fails_closed_when_a_finding_cites_two_different_trusted_calls() -> None:
    # A finding citing two distinct productive triggering calls must not have one picked for it.
    conflicted = _finding(
        "alpha-1:8080",
        "leak",
        AGENT_A,
        {Capability("access:made-up-a")},
        {Capability("network:lab")},
        WRONG_A,
        str(EV_A),
    ).model_copy(
        update={
            "evidence": (
                EvidenceRef(evidence_id=EV_A, quote="q"),  # type: ignore[arg-type]
                EvidenceRef(evidence_id=EV_B, quote="q"),  # type: ignore[arg-type]
            )
        }
    )
    bound = anchored_calls([conflicted], [EXEC_A, EXEC_B])
    assert bound == {}  # two distinct trusted calls on the cited evidence -> fail closed
