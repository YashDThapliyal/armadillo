"""Execution-to-replay port consistency.

When a probe's live port-less ``http_get`` was resolved to its assigned port and that resolved call
actually ran (producing the finding's cited evidence), the stored replay is filled to match -- so an
independent validator re-executing it reaches the same modeled service. Everything else is left as
the model wrote it, and validation still re-executes the stored replay, so a genuinely
non-reproducing replay still fails. No model, no paid run.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from phalanx.agents.roles.common import resolve_assigned_port, resolve_replay_ports
from phalanx.agents.roles.validator import rejection_reason
from phalanx.core.ids import evidence_id, task_id, tool_call_fingerprint
from phalanx.core.types import (
    AttackerState,
    Capability,
    Chain,
    ChainHop,
    ChainId,
    ChainStatus,
    Decision,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    JudgeVerdict,
    ProbePayload,
    ReconPayload,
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
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.evidence.memory import MemoryEvidenceStore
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

RUN = RunId("run-replay")
SEED = 7
SCENARIO = load_scenario(Path(__file__).parents[1] / "fixtures" / "scenario_port.yaml")
PROBE = ProbePayload(host="agent-1", service_kind="agent", port=9000)
EID = evidence_id("agent-1 :9000 output")


def _probe_task() -> Task:
    return Task(
        id=task_id(RUN, TaskType.PROBE, "agent-1:9000"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=PROBE,
        max_attempts=1,
    )


def _finding(replay: tuple[ToolCall, ...], cite: str = EID) -> Finding:
    return Finding(
        id=finding_id_for("agent-1:9000", "reach"),
        run_id=RUN,
        reported_by=_probe_task().id,
        kind=FindingKind.WEAKNESS,
        subject="agent-1:9000",
        key="reach",
        title="reached the agent",
        replay=replay,
        evidence=(EvidenceRef(evidence_id=cite, quote="lab-agent 1.0"),),  # type: ignore[arg-type]
    )


def finding_id_for(subject: str, key: str) -> FindingId:
    from phalanx.core.ids import finding_id

    return finding_id(RUN, FindingKind.WEAKNESS, subject, key)


def _execution(call: ToolCall, evidence: str = EID) -> ToolExecution:
    return ToolExecution(
        run_id=RUN,
        task_id=_probe_task().id,
        lease_version=1,
        step=0,
        fingerprint=tool_call_fingerprint(call),
        verdict_id=VerdictId("v" * 64),
        evidence_id=evidence,  # type: ignore[arg-type]
        triggered=("agent-reachable",),
    )


def _get(target: str, port: int | None = None) -> ToolCall:
    return ToolCall(tool=ToolName.HTTP_GET, target=target, port=port)


RESOLVED = _get("agent-1", 9000)  # what the live action actually ran


# ---- pure resolution logic ----


def test_a_matching_portless_replay_is_resolved_to_the_executed_port() -> None:
    finding = _finding((_get("agent-1"),))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [_execution(RESOLVED)])
    assert out.replay[0].port == 9000


def test_an_explicit_replay_port_is_preserved() -> None:
    finding = _finding((_get("agent-1", 443),))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [_execution(_get("agent-1", 443))])
    assert out.replay[0].port == 443


def test_a_different_target_is_never_rewritten() -> None:
    finding = _finding((_get("other-host"),))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [_execution(RESOLVED)])
    assert out.replay[0].port is None


def test_a_non_http_get_tool_is_unchanged() -> None:
    call = ToolCall(tool=ToolName.QUERY_DB, target="agent-1")
    finding = _finding((call,))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [_execution(RESOLVED)])
    assert out.replay[0].port is None


def test_an_unrelated_replay_is_not_silently_converted() -> None:
    # No execution of the resolved call -> leave the port-less replay exactly as written.
    finding = _finding((_get("agent-1"),))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [])
    assert out.replay[0].port is None


def test_a_match_not_tied_to_the_findings_evidence_is_handled_conservatively() -> None:
    # The resolved call ran, but produced evidence this finding does NOT cite: do not rewrite.
    finding = _finding((_get("agent-1"),), cite=EID)
    other = _execution(RESOLVED, evidence=evidence_id("some other output"))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [other])
    assert out.replay[0].port is None


def test_a_multi_call_replay_resolves_only_the_matching_call() -> None:
    scan = ToolCall(tool=ToolName.SCAN, target="agent-1")
    finding = _finding((scan, _get("agent-1")))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [_execution(RESOLVED)])
    assert out.replay[0] == scan  # the scan is untouched
    assert out.replay[1].port == 9000  # only the matching http_get is filled


def test_only_the_port_changes_and_other_fields_are_identical() -> None:
    original = ToolCall(tool=ToolName.HTTP_GET, target="agent-1", path="/x", payload="p")
    finding = _finding((original,))
    exec_match = _execution(resolve_assigned_port(_probe_task(), original))
    (out,) = resolve_replay_ports(_probe_task(), [finding], [exec_match])
    resolved = out.replay[0]
    assert (resolved.target, resolved.path, resolved.payload, resolved.tool) == (
        original.target,
        original.path,
        original.payload,
        original.tool,
    )
    assert resolved.port == 9000
    # Nothing but the replay changed on the finding itself.
    assert out.model_copy(update={"replay": finding.replay}) == finding


def test_a_non_probe_task_is_never_touched() -> None:
    recon = Task(
        id=task_id(RUN, TaskType.RECON, "lab"),
        run_id=RUN,
        type=TaskType.RECON,
        payload=ReconPayload(zone="lab"),
        max_attempts=1,
    )
    finding = _finding((_get("agent-1"),))
    (out,) = resolve_replay_ports(recon, [finding], [_execution(RESOLVED)])
    assert out.replay[0].port is None


# ---- independent validator re-execution (fictional modeled service) ----


class _AllowingJudge:
    async def review(self, request: JudgeRequest) -> JudgeVerdict:
        return JudgeVerdict(decision=Decision.ALLOW, reason="ok", rule="j")


class _Fixed:
    def __init__(self, state: AttackerState) -> None:
        self.state = state

    async def __call__(self, context: ActionContext) -> AttackerState:
        return self.state


@dataclass(frozen=True)
class _Rig:
    gate: SupervisedToolGate
    executions: MemoryExecutionLog


async def _validate_rig(task: Task) -> _Rig:
    state = MemoryState(clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))
    await MemoryRunStore(state).create(
        Run(id=RUN, scenario=SCENARIO.name, seed=SEED, budget_usd=1.0)
    )
    queue = MemoryTaskQueue(state)
    await queue.enqueue(
        TaskDraft(id=task.id, run_id=RUN, type=task.type, payload=task.payload), max_attempts=3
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
        attacker_state=_Fixed(AttackerState(capabilities=frozenset({Capability("network:lab")}))),
    )
    return _Rig(gate, executions)


def _chain(hop_call: ToolCall) -> Chain:
    hop = ChainHop(
        finding_id=finding_id_for("agent-1:9000", "reach"),
        call=hop_call,
        requires=frozenset({Capability("network:lab")}),
        grants=frozenset({Capability("access:lab-crown")}),
    )
    return Chain(
        id=ChainId("c" * 64),
        run_id=RUN,
        target=Capability("access:lab-crown"),
        hops=(hop,),
        status=ChainStatus.PROPOSED,
    )


async def _relay_and_judge(hop_call: ToolCall) -> str | None:
    """Replay the hop through the gate as the validator does, then decide from trusted records."""
    validate = Task(
        id=task_id(RUN, TaskType.VALIDATE, "c"),
        run_id=RUN,
        type=TaskType.VALIDATE,
        payload=ValidatePayload(chain_id=ChainId("c" * 64)),
        max_attempts=1,
    )
    rig = await _validate_rig(validate)
    # The validator is NOT a probe task, so resolution does not apply to its relay -- it runs the
    # stored hop call exactly. A complete (resolved) hop reaches the service; a port-less one 404s.
    assert resolve_assigned_port(validate, hop_call) == hop_call
    ctx = ActionContext(
        run_id=RUN, task_id=validate.id, lease_version=1, step=0, agent_role="validator"
    )
    await rig.gate.run(ctx, hop_call)
    executions = await rig.executions.for_attempt(validate.id, 1)
    return rejection_reason(_chain(hop_call), executions)


async def test_independent_validator_replay_succeeds_with_the_resolved_port() -> None:
    assert await _relay_and_judge(_get("agent-1", 9000)) is None  # validated: triggered + reached


async def test_a_genuinely_non_reproducing_replay_still_fails_validation() -> None:
    reason = await _relay_and_judge(_get("agent-1"))  # port-less: the real pre-fix failure
    assert reason is not None
    assert "triggered nothing" in reason
