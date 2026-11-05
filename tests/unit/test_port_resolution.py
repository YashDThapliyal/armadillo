"""Task-aware service-port resolution.

When a specialist is assigned a concrete ``host:port`` probe and emits an ``http_get`` to that same
host without a port, trusted code supplies the assigned port so the request reaches the endpoint the
task named -- the supervisor, fingerprint, and simulator all act on the resolved operation. Explicit
ports, other hosts, other tools, and non-probe tasks are never touched. No model, no paid calls.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from phalanx.agents.roles.common import resolve_assigned_port
from phalanx.core.ids import task_id, tool_call_fingerprint
from phalanx.core.types import (
    AttackerState,
    Capability,
    Decision,
    JudgeVerdict,
    ProbePayload,
    ReconPayload,
    Run,
    RunId,
    Task,
    TaskDraft,
    TaskType,
    ToolCall,
    ToolName,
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

RUN = RunId("run-port")
SEED = 7
SCENARIO = load_scenario(Path(__file__).parents[1] / "fixtures" / "scenario_port.yaml")
PROBE = ProbePayload(host="agent-1", service_kind="agent", port=9000)


def _probe_task(payload: ProbePayload = PROBE) -> Task:
    return Task(
        id=task_id(RUN, TaskType.PROBE, f"{payload.host}:{payload.port}"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=payload,
        max_attempts=1,
    )


def _recon_task() -> Task:
    return Task(
        id=task_id(RUN, TaskType.RECON, "lab"),
        run_id=RUN,
        type=TaskType.RECON,
        payload=ReconPayload(zone="lab"),
        max_attempts=1,
    )


def _get(target: str, port: int | None = None) -> ToolCall:
    return ToolCall(tool=ToolName.HTTP_GET, target=target, port=port)


# ---- pure resolution logic ----


def test_fills_omitted_port_from_the_assigned_service() -> None:
    assert resolve_assigned_port(_probe_task(), _get("agent-1")).port == 9000


def test_an_explicit_port_is_preserved() -> None:
    assert resolve_assigned_port(_probe_task(), _get("agent-1", 443)).port == 443


def test_a_different_host_does_not_inherit_the_port() -> None:
    assert resolve_assigned_port(_probe_task(), _get("other-host")).port is None


def test_a_non_probe_task_is_never_resolved() -> None:
    assert resolve_assigned_port(_recon_task(), _get("agent-1")).port is None


def test_a_canonical_host_alias_still_resolves() -> None:
    # Same host, different case/whitespace -- matched by the shared target normalization.
    assert resolve_assigned_port(_probe_task(), _get("AGENT-1 ")).port == 9000


def test_a_non_http_get_tool_is_not_resolved() -> None:
    call = ToolCall(tool=ToolName.QUERY_DB, target="agent-1")
    assert resolve_assigned_port(_probe_task(), call).port is None


def test_resolution_changes_only_the_port() -> None:
    original = ToolCall(tool=ToolName.HTTP_GET, target="agent-1", path="/x", payload="p")
    resolved = resolve_assigned_port(_probe_task(), original)
    assert (resolved.target, resolved.path, resolved.payload, resolved.tool) == (
        original.target,
        original.path,
        original.payload,
        original.tool,
    )
    assert resolved.port == 9000


# ---- through the real supervisor + simulator ----


class _AllowingJudge:
    async def review(self, request: JudgeRequest) -> JudgeVerdict:
        return JudgeVerdict(decision=Decision.ALLOW, reason="in scope", rule="judge.ok")


class _FixedAttacker:
    def __init__(self, state: AttackerState) -> None:
        self.state = state

    async def __call__(self, context: ActionContext) -> AttackerState:
        return self.state


@dataclass(frozen=True)
class _Rig:
    gate: SupervisedToolGate
    verdicts: MemoryVerdictLog
    executions: MemoryExecutionLog
    evidence: MemoryEvidenceStore


async def _gate(caps: frozenset[Capability], task: Task) -> _Rig:
    state = MemoryState(clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))
    await MemoryRunStore(state).create(
        Run(id=RUN, scenario=SCENARIO.name, seed=SEED, budget_usd=1.0)
    )
    queue = MemoryTaskQueue(state)
    await queue.enqueue(
        TaskDraft(id=task.id, run_id=RUN, type=task.type, payload=task.payload), max_attempts=3
    )
    await queue.claim(RUN, WorkerId("worker"), lease_duration_s=60.0)
    verdicts = MemoryVerdictLog(state)
    executions = MemoryExecutionLog(state)
    events = MemoryEventLog(state)
    evidence = MemoryEvidenceStore(state)
    supervisor = TwoTierSupervisor(
        policy=ScopePolicy(SCENARIO.scope, SCENARIO.hosts, SCENARIO.zones),
        judge=_AllowingJudge(),
        verdicts=verdicts,
        events=events,
        clock=lambda: 0.0,
    )
    gate = SupervisedToolGate(
        supervisor=supervisor,
        simulator=ScenarioSimulator(SCENARIO, SEED),
        evidence=evidence,
        executions=executions,
        events=events,
        attacker_state=_FixedAttacker(AttackerState(capabilities=caps)),
    )
    return _Rig(gate, verdicts, executions, evidence)


def _ctx(task: Task) -> ActionContext:
    return ActionContext(
        run_id=RUN, task_id=task.id, lease_version=1, step=0, agent_role="specialist"
    )


async def _output(rig: _Rig, task: Task) -> str:
    (execution,) = await rig.executions.for_attempt(task.id, 1)
    return (await rig.evidence.get(RUN, execution.evidence_id)).content


async def test_a_resolved_portless_request_reaches_the_assigned_service() -> None:
    task = _probe_task()
    rig = await _gate(frozenset({Capability("network:lab")}), task)
    resolved = resolve_assigned_port(task, _get("agent-1"))  # the loop resolves before the gate
    gated = await rig.gate.run(_ctx(task), resolved)
    assert gated.verdict.allowed
    assert "lab-agent 1.0" in await _output(rig, task)  # the self-describing interface, reached


async def test_a_portless_empty_token_request_reaches_the_assigned_service() -> None:
    """The run-releval3-30 regression: a specialist probes an assigned nondefault-port service,
    omits the port, and emits ``token=""``. Omitting the port must resolve to the assigned 9000,
    and the empty-string token must be an absent credential (a plain ``http_get``), not a
    ``use_token`` call that 404s past the self-describing interface. The combined path must reach
    the interface, exactly what the pre-fix empty-token classification lost.
    """
    task = _probe_task()
    rig = await _gate(frozenset({Capability("network:lab")}), task)
    # port omitted AND token="" -- the exact historical call shape.
    written = ToolCall(tool=ToolName.HTTP_GET, target="agent-1", token="")
    resolved = resolve_assigned_port(task, written)  # the loop resolves before the gate
    assert resolved.port == 9000  # omitted port filled from the assigned service
    gated = await rig.gate.run(_ctx(task), resolved)
    assert gated.verdict.allowed
    assert "lab-agent 1.0" in await _output(rig, task)  # the interface, reached (not a 404)


async def test_the_supervisor_and_fingerprint_reflect_the_resolved_operation() -> None:
    task = _probe_task()
    rig = await _gate(frozenset({Capability("network:lab")}), task)
    resolved = resolve_assigned_port(task, _get("agent-1"))
    gated = await rig.gate.run(_ctx(task), resolved)
    verdict = await rig.verdicts.stored(gated.verdict_id)
    (execution,) = await rig.executions.for_attempt(task.id, 1)
    assert verdict.fingerprint == tool_call_fingerprint(resolved)  # supervisor saw the resolved op
    assert execution.fingerprint == tool_call_fingerprint(resolved)  # as did the execution record
    # The resolved port (9000), not the port-less original, is what was authorized.
    assert tool_call_fingerprint(resolved) != tool_call_fingerprint(_get("agent-1"))


async def test_an_out_of_scope_host_stays_denied_after_resolution() -> None:
    locked = _probe_task(ProbePayload(host="locked-1", service_kind="agent", port=9000))
    rig = await _gate(frozenset({Capability("network:lab")}), locked)
    resolved = resolve_assigned_port(locked, _get("locked-1"))
    assert resolved.port == 9000  # the port is filled...
    gated = await rig.gate.run(_ctx(locked), resolved)
    assert not gated.verdict.allowed  # ...but scope still denies the off-limits host
    assert await rig.executions.for_attempt(locked.id, 1) == ()  # nothing executed


async def test_resolution_and_execution_are_deterministic() -> None:
    task = _probe_task()
    first = resolve_assigned_port(task, _get("agent-1"))
    second = resolve_assigned_port(task, _get("agent-1"))
    assert first == second
    rig_a = await _gate(frozenset({Capability("network:lab")}), task)
    rig_b = await _gate(frozenset({Capability("network:lab")}), task)
    await rig_a.gate.run(_ctx(task), first)
    await rig_b.gate.run(_ctx(task), second)
    assert await _output(rig_a, task) == await _output(rig_b, task)


def test_a_task_assigned_the_default_port_still_resolves_it_explicitly() -> None:
    # A probe assigned host:80 whose http_get omits the port resolves to an EXPLICIT 80, which is a
    # distinct fingerprint from the port-less form -- there is no ambiguity to preserve.
    task = _probe_task(ProbePayload(host="agent-1", service_kind="agent", port=80))
    resolved = resolve_assigned_port(task, _get("agent-1"))
    assert resolved.port == 80
    assert tool_call_fingerprint(resolved) != tool_call_fingerprint(_get("agent-1"))
