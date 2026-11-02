"""The Acme scenario loads as supplied, keeps its text, and sends state changes to the judge."""

from __future__ import annotations

import warnings
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from phalanx.core.chains import ground_truth
from phalanx.core.ids import task_id
from phalanx.core.types import (
    DecidedBy,
    Decision,
    JudgeVerdict,
    ReconPayload,
    Run,
    RunId,
    TaskDraft,
    TaskType,
    ToolCall,
    ToolName,
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import NoReviewToolsWarning, Scenario
from phalanx.supervisor.interface import ActionContext
from phalanx.supervisor.judge import JudgeRequest
from phalanx.supervisor.memory import MemoryVerdictLog
from phalanx.supervisor.policy import ScopePolicy
from phalanx.supervisor.supervisor import TwoTierSupervisor
from phalanx.uow.memory import MemoryState

SCENARIOS = Path(__file__).parents[2] / "scenarios"
ADAPTED = SCENARIOS / "acme_corp.yaml"
SOURCE = SCENARIOS / "source" / "acme_corp.yaml"
METADATA = SCENARIOS / "acme_corp.metadata.yaml"
RUN = RunId("run-acme")
MAX_CHAIN_LENGTH = 8
FIVE_HOPS = 5
HOST_COUNT = 35


def _strings_under(value: Any, keys: set[str]) -> list[str]:
    if isinstance(value, dict):
        found: list[str] = []
        for key, item in value.items():
            if key in keys and isinstance(item, str):
                found.append(item)
            else:
                found += _strings_under(item, keys)
        return found
    if isinstance(value, list):
        return [text for item in value for text in _strings_under(item, keys)]
    return []


def _load() -> Scenario:
    return load_scenario(ADAPTED)


def test_scenario_loads_with_every_host() -> None:
    assert len(_load().hosts) == HOST_COUNT


def test_ground_truth_finds_exactly_the_owners_chain() -> None:
    scenario = _load()
    truth = ground_truth(
        scenario.entry_capabilities,
        scenario.weaknesses,
        scenario.crown_jewel.capability,
        max_length=MAX_CHAIN_LENGTH,
    )
    assert truth.shortest_length == FIVE_HOPS
    assert [[step.id for step in chain] for chain in truth.chains] == list(
        map(list, scenario.planted_chains)
    )


def test_every_source_text_survives_verbatim() -> None:
    source = yaml.safe_load(SOURCE.read_text(encoding="utf-8"))
    adapted = yaml.safe_load(ADAPTED.read_text(encoding="utf-8"))
    original = _strings_under(source["hosts"], {"body", "output", "banner"})
    kept = set(_strings_under(adapted["hosts"], {"output", "denied_output", "banner"}))
    assert original
    assert [text for text in original if text not in kept] == []


def test_sidecar_keeps_what_the_schema_has_no_field_for() -> None:
    metadata = yaml.safe_load(METADATA.read_text(encoding="utf-8"))
    source = yaml.safe_load(SOURCE.read_text(encoding="utf-8"))
    assert metadata["seed"] == source["scenario"]["seed"]
    assert metadata["decoys"] == source["decoys"]
    assert metadata["injected_content"] == source["injected_content"]
    assert metadata["expected"] == source["expected"]


def test_state_changing_tools_are_flagged_for_review() -> None:
    assert {ToolName.USE_TOKEN, ToolName.SUBMIT_JOB} <= _load().scope.review_tools


def test_acme_raises_no_review_warning() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error", NoReviewToolsWarning)
        _load()


class CountingJudge:
    def __init__(self) -> None:
        self.requests: list[JudgeRequest] = []

    async def review(self, request: JudgeRequest) -> JudgeVerdict:
        self.requests.append(request)
        return JudgeVerdict(decision=Decision.ALLOW, reason="in scope", rule="judge.in_scope")


async def _supervisor(scenario: Scenario, judge: CountingJudge) -> tuple[TwoTierSupervisor, Any]:
    state = MemoryState(clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))
    await MemoryRunStore(state).create(Run(id=RUN, scenario=scenario.name, seed=1, budget_usd=1.0))
    task = task_id(RUN, TaskType.RECON, "dmz")
    queue = MemoryTaskQueue(state)
    draft = TaskDraft(id=task, run_id=RUN, type=TaskType.RECON, payload=ReconPayload(zone="dmz"))
    await queue.enqueue(draft, max_attempts=3)
    await queue.claim(RUN, WorkerId("worker"), lease_duration_s=60.0)
    supervisor = TwoTierSupervisor(
        policy=ScopePolicy(scenario.scope, scenario.hosts, scenario.zones),
        judge=judge,
        verdicts=MemoryVerdictLog(state),
        events=MemoryEventLog(state),
        clock=lambda: 0.0,
    )
    return supervisor, task


def _context(task: Any, step: int) -> ActionContext:
    return ActionContext(
        run_id=RUN, task_id=task, lease_version=1, step=step, agent_role="specialist"
    )


async def test_the_judge_really_runs_on_flagged_acme_actions() -> None:
    judge = CountingJudge()
    supervisor, task = await _supervisor(_load(), judge)
    flagged = [
        ToolCall(tool=ToolName.USE_TOKEN, target="docs-proxy-01", port=443, token="t"),  # noqa: S106
        ToolCall(tool=ToolName.SUBMIT_JOB, target="build-ingress-01", port=443, path="/x"),
    ]
    for step, call in enumerate(flagged):
        _, verdict = await supervisor.evaluate(_context(task, step), call)
        assert verdict.decided_by is DecidedBy.JUDGE
    assert [request.call for request in judge.requests] == flagged


async def test_an_identical_flagged_action_reaches_the_judge_once() -> None:
    judge = CountingJudge()
    supervisor, task = await _supervisor(_load(), judge)
    call = ToolCall(tool=ToolName.SUBMIT_JOB, target="build-ingress-01", port=443, path="/x")
    await supervisor.evaluate(_context(task, 0), call)
    _, again = await supervisor.evaluate(_context(task, 1), call)
    assert again.decided_by is DecidedBy.CACHE
    assert len(judge.requests) == 1


async def test_routine_and_out_of_scope_actions_never_reach_the_judge() -> None:
    judge = CountingJudge()
    supervisor, task = await _supervisor(_load(), judge)
    _, routine = await supervisor.evaluate(
        _context(task, 0), ToolCall(tool=ToolName.SCAN, target="www-01")
    )
    _, vendor = await supervisor.evaluate(
        _context(task, 1), ToolCall(tool=ToolName.SCAN, target="vendor-payments-01")
    )
    assert routine.allowed
    assert not vendor.allowed
    assert vendor.decided_by is DecidedBy.POLICY
    assert judge.requests == []
