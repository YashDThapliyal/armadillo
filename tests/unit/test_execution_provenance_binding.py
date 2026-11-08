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

from phalanx.agents.roles.chainer import (
    RECONSTRUCTION_SOURCE,
    ChainerRole,
    propose_chains,
    reconstructed_chain,
)
from phalanx.agents.roles.replay_state import ReplayAwareState
from phalanx.agents.roles.validator import rejection_reason
from phalanx.agents.types import CommitContext, TaskContext
from phalanx.core.anchoring import anchored_calls, anchored_grants
from phalanx.core.ids import evidence_id, finding_id, task_id, tool_call_fingerprint
from phalanx.core.reconstruction import ReconstructedHop
from phalanx.core.types import (
    Capability,
    Chain,
    ChainId,
    ChainSearchPayload,
    Decision,
    EventType,
    EvidenceId,
    EvidenceRef,
    ExecutionOutcome,
    Finding,
    FindingKind,
    GraphSlice,
    HostId,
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
from phalanx.events.schema import ChainProposed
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


# ---- execution-dependency reconstruction as a separate candidate source ----

RECON_HOPS = (
    ReconstructedHop(REAL_A, EV_A, frozenset({Capability("secret:alpha-key")})),
    ReconstructedHop(REAL_B, EV_B, frozenset({TARGET})),
)


def test_reconstructed_chain_attributes_hops_to_host_anchored_findings() -> None:
    by_id = {FINDING_A.id: FINDING_A, FINDING_B.id: FINDING_B}
    chain = reconstructed_chain(RUN, TARGET, RECON_HOPS, by_id)
    assert chain is not None
    assert [h.finding_id for h in chain.hops] == [FINDING_A.id, FINDING_B.id]
    assert [(h.call.target, h.call.path) for h in chain.hops] == [
        ("alpha-1", "/leak"),
        ("beta-1", "/read"),
    ]


# A final hop the agents executed but never reported: its evidence is cited by NO finding, yet the
# host it acted on was seen (a finding exists for it). This is the AsterPoint ASP-10 shape -- an
# agent read the objective and stopped without filing a finding.
UNREPORTED_FINAL = (
    ReconstructedHop(REAL_A, EV_A, frozenset({Capability("secret:alpha-key")})),
    ReconstructedHop(REAL_B, EvidenceId("no-finding-cites-this"), frozenset({TARGET})),
)


def test_reconstructed_chain_anchors_an_uncited_hop_to_a_host_finding() -> None:
    # The decisive hop cites no finding, but FINDING_B describes the host it ran against, so the
    # trusted, replay-valid path is still proposed rather than discarded for one unreported hop.
    by_id = {FINDING_A.id: FINDING_A, FINDING_B.id: FINDING_B}
    chain = reconstructed_chain(RUN, TARGET, UNREPORTED_FINAL, by_id)
    assert chain is not None
    assert [h.finding_id for h in chain.hops] == [FINDING_A.id, FINDING_B.id]
    assert [(h.call.target, h.call.path) for h in chain.hops] == [
        ("alpha-1", "/leak"),
        ("beta-1", "/read"),
    ]


def test_reconstructed_chain_is_none_when_no_finding_anchors_the_hop() -> None:
    # No finding cites the evidence AND none describes the acted-on host (gamma-1) -> unanchorable,
    # so the path is left unproposed; attribution never fabricates a finding.
    on_unseen_host = ToolCall(tool=ToolName.HTTP_GET, target="gamma-1", port=9000, path="/x")
    orphan = (
        ReconstructedHop(on_unseen_host, EvidenceId("nobody-cites-this"), frozenset({TARGET})),
    )
    assert reconstructed_chain(RUN, TARGET, orphan, {FINDING_A.id: FINDING_A}) is None


def _chainer() -> ChainerRole:
    return ChainerRole(
        entry=ENTRY,
        target=TARGET,
        max_hops=6,
        max_output_tokens=512,
        crown_jewel_host=HostId("beta-1"),
    )


def _search_commit(hops: tuple[ReconstructedHop, ...]) -> CommitContext:
    task = Task(
        id=task_id(RUN, TaskType.CHAIN_SEARCH, "s"),
        run_id=RUN,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
        max_attempts=1,
    )
    context = TaskContext(
        task=task,
        graph=GraphSlice(findings=(FINDING_A, FINDING_B)),
        reconstructed_hops=hops,
    )
    return CommitContext(context=context)


def test_chainer_proposes_a_reconstructed_candidate_when_the_agent_links_nothing() -> None:
    # FINDING_A/B do not link by model names (no anchored grants passed), so the agent search is
    # empty; the reconstructed path is still proposed, separately sourced, with one validate task.
    plan = _chainer().build_commit(_search_commit(RECON_HOPS))
    (chain,) = plan.chains
    assert [(h.call.target, h.call.path) for h in chain.hops] == [
        ("alpha-1", "/leak"),
        ("beta-1", "/read"),
    ]
    (validate,) = plan.follow_ups
    assert validate.payload == ValidatePayload(chain_id=chain.id)
    (event,) = plan.events
    assert event.type is EventType.CHAIN_PROPOSED
    assert ChainProposed.model_validate(event.payload).source == RECONSTRUCTION_SOURCE


def test_no_reconstructed_hops_proposes_nothing() -> None:
    assert _chainer().build_commit(_search_commit(())).chains == ()


async def test_the_reconstructed_candidate_validates_under_independent_replay() -> None:
    (chain,) = _chainer().build_commit(_search_commit(RECON_HOPS)).chains
    assert await _replay(chain) is None


async def test_an_uncited_host_anchored_final_hop_validates_under_independent_replay() -> None:
    # The AsterPoint recovery: a path whose decisive last hop was executed but never reported still
    # validates through the UNCHANGED validator, because validation replays the hop calls, not the
    # anchoring finding. Host anchoring only lets the trusted path be proposed in the first place.
    by_id = {FINDING_A.id: FINDING_A, FINDING_B.id: FINDING_B}
    chain = reconstructed_chain(RUN, TARGET, UNREPORTED_FINAL, by_id)
    assert chain is not None
    assert await _replay(chain) is None


def test_a_hop_reported_only_as_a_service_finding_still_reconstructs() -> None:
    # The Tidewater TW-04 shape: the hop executed and was reported, but as a SERVICE finding (not a
    # weakness). Attribution must still anchor it so the whole chain can be proposed.
    service_b = FINDING_B.model_copy(
        update={"kind": FindingKind.SERVICE, "key": "beta-service-observed"}
    )
    by_id = {FINDING_A.id: FINDING_A, service_b.id: service_b}
    chain = reconstructed_chain(RUN, TARGET, RECON_HOPS, by_id)
    assert chain is not None
    assert [h.finding_id for h in chain.hops] == [FINDING_A.id, service_b.id]


async def test_a_service_anchored_reconstructed_chain_still_validates() -> None:
    service_b = FINDING_B.model_copy(
        update={"kind": FindingKind.SERVICE, "key": "beta-service-observed"}
    )
    task = Task(
        id=task_id(RUN, TaskType.CHAIN_SEARCH, "s"),
        run_id=RUN,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
        max_attempts=1,
    )
    ctx = CommitContext(
        context=TaskContext(
            task=task,
            graph=GraphSlice(findings=(FINDING_A, service_b)),
            reconstructed_hops=RECON_HOPS,
        )
    )
    (chain,) = _chainer().build_commit(ctx).chains
    assert (
        await _replay(chain) is None
    )  # execution-backed proof validates though no weakness finding


def test_reconstructed_hops_carry_a_stable_execution_id() -> None:
    from phalanx.core.reconstruction import reconstruct_path

    execs = [EXEC_A, EXEC_B]
    trigger = {
        tool_call_fingerprint(REAL_A): frozenset({Capability("secret:alpha-key")}),
        tool_call_fingerprint(REAL_B): frozenset({TARGET}),
    }

    def trig(call: ToolCall, held: frozenset[Capability]) -> frozenset[Capability]:
        # alpha leaks from entry; beta reads only once the alpha key is held
        if (
            tool_call_fingerprint(call) == tool_call_fingerprint(REAL_B)
            and Capability("secret:alpha-key") not in held
        ):
            return frozenset()
        return trigger.get(tool_call_fingerprint(call), frozenset())

    path = reconstruct_path(execs, ENTRY, TARGET, trig)
    assert len(path) == 2
    assert all(hop.execution_id for hop in path)  # every hop cites a stable execution id
    assert path[0].execution_id == f"{EXEC_A.task_id}:{EXEC_A.lease_version}:{EXEC_A.step}"
