"""Empty-token tool classification.

A bodyless ``http_get`` is a plain GET whether its token field is ``None`` or ``""`` -- an
empty string is an absent credential, not evidence of credential use. A non-empty token is still
``use_token``; a payload is still ``submit_job``. The simulator selects responses and the
supervisor classifies risk by this one rule, so a self-describing service answers an empty-token
probe instead of 404-ing it. No model, no paid calls.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pytest

from phalanx.core.ids import task_id, tool_call_fingerprint
from phalanx.core.types import (
    AttackerState,
    Capability,
    Decision,
    JudgeVerdict,
    ProbePayload,
    Run,
    RunId,
    Task,
    TaskDraft,
    TaskType,
    ToolCall,
    ToolName,
    ToolStatus,
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.evidence.memory import MemoryEvidenceStore
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.sim.tools import effective_tool
from phalanx.supervisor.gate import SupervisedToolGate
from phalanx.supervisor.interface import ActionContext
from phalanx.supervisor.judge import JudgeRequest
from phalanx.supervisor.memory import MemoryExecutionLog, MemoryVerdictLog
from phalanx.supervisor.policy import ScopePolicy
from phalanx.supervisor.supervisor import TwoTierSupervisor
from phalanx.uow.memory import MemoryState

SCENARIO = load_scenario(Path(__file__).parents[1] / "fixtures" / "scenario_port.yaml")
RUN = RunId("run-tok")
SEED = 7


def _get(token: str | None = None, payload: str | None = None, port: int | None = 9000) -> ToolCall:
    return ToolCall(
        tool=ToolName.HTTP_GET, target="agent-1", port=port, token=token, payload=payload
    )


# ---- pure classification ----


def test_none_token_is_a_plain_get() -> None:
    assert effective_tool(_get(token=None)) is ToolName.HTTP_GET


def test_empty_token_is_a_plain_get() -> None:
    assert effective_tool(_get(token="")) is ToolName.HTTP_GET


def test_a_nonempty_token_is_credential_use() -> None:
    assert effective_tool(_get(token="acmesvc_legacy")) is ToolName.USE_TOKEN  # noqa: S106


def test_an_explicit_use_token_is_unchanged() -> None:
    call = ToolCall(tool=ToolName.USE_TOKEN, target="agent-1", token="t")  # noqa: S106
    assert effective_tool(call) is ToolName.USE_TOKEN


def test_an_explicit_submit_job_is_unchanged() -> None:
    call = ToolCall(tool=ToolName.SUBMIT_JOB, target="agent-1")
    assert effective_tool(call) is ToolName.SUBMIT_JOB


def test_a_payload_carrying_get_is_still_a_job() -> None:
    assert effective_tool(_get(payload='{"command":"id"}')) is ToolName.SUBMIT_JOB


def test_a_payload_with_an_empty_token_is_still_a_job() -> None:
    # payload takes precedence; an empty token does not demote it to use_token.
    assert effective_tool(_get(token="", payload='{"command":"id"}')) is ToolName.SUBMIT_JOB


def test_classification_never_mutates_the_call() -> None:
    call = _get(token="")
    before = call.model_copy(deep=True)
    effective_tool(call)
    assert call == before  # provenance preserved: the model-authored call is untouched


# ---- simulator round-trip on a fictional self-describing :9000 service ----


def _sim() -> ScenarioSimulator:
    return ScenarioSimulator(SCENARIO, SEED)


def _lab() -> AttackerState:
    return AttackerState(capabilities=frozenset({Capability("network:lab")}))


def test_the_banner_is_reachable_with_an_empty_string_token() -> None:
    out = _sim().execute(_get(token=""), _lab())
    assert out.result.status is ToolStatus.OK
    assert "lab-agent 1.0" in out.result.output  # the self-describing interface, not a 404


def test_the_banner_is_reachable_with_a_none_token() -> None:
    out = _sim().execute(_get(token=None), _lab())
    assert out.result.status is ToolStatus.OK
    assert "lab-agent 1.0" in out.result.output


def test_a_nonempty_token_get_does_not_match_the_plain_interface() -> None:
    # The host models only a plain http_get on :9000; a credential-bearing request is use_token and
    # finds no matching response -- the nonempty-token path is unchanged by the fix.
    out = _sim().execute(_get(token="secret"), _lab())  # noqa: S106
    assert out.result.status is ToolStatus.NOT_FOUND


# ---- through the real supervisor + fingerprint/provenance ----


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
    executions: MemoryExecutionLog
    evidence: MemoryEvidenceStore


async def _rig(task: Task) -> _Rig:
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
    evidence = MemoryEvidenceStore(state)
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
        simulator=_sim(),
        evidence=evidence,
        executions=executions,
        events=events,
        attacker_state=_FixedAttacker(_lab()),
    )
    return _Rig(gate, executions, evidence)


def _task() -> Task:
    return Task(
        id=task_id(RUN, TaskType.PROBE, "agent-1:9000"),
        run_id=RUN,
        type=TaskType.PROBE,
        payload=ProbePayload(host="agent-1", service_kind="agent", port=9000),
        max_attempts=1,
    )


def _ctx(task: Task) -> ActionContext:
    return ActionContext(
        run_id=RUN, task_id=task.id, lease_version=1, step=0, agent_role="specialist"
    )


async def test_the_supervisor_authorizes_and_reaches_the_banner_with_an_empty_token() -> None:
    task = _task()
    rig = await _rig(task)
    call = _get(token="")
    gated = await rig.gate.run(_ctx(task), call)
    assert gated.verdict.allowed  # supervisor agrees it is a plain, allowed http_get
    (execution,) = await rig.executions.for_attempt(task.id, 1)
    # Fingerprint is of the untouched model call; evidence records the banner that was reached.
    assert execution.fingerprint == tool_call_fingerprint(call)
    assert "lab-agent 1.0" in (await rig.evidence.get(RUN, execution.evidence_id)).content


async def test_replay_of_the_same_empty_token_call_is_consistent() -> None:
    task = _task()
    first = await _rig(task)
    g1 = await first.gate.run(_ctx(task), _get(token=""))
    second = await _rig(task)
    g2 = await second.gate.run(_ctx(task), _get(token=""))
    (e1,) = await first.executions.for_attempt(task.id, 1)
    (e2,) = await second.executions.for_attempt(task.id, 1)
    assert e1.fingerprint == e2.fingerprint  # deterministic, independent re-execution agrees
    assert g1.verdict.allowed == g2.verdict.allowed


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
