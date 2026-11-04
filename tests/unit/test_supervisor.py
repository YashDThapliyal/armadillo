"""The supervisor: policy first, one judge call per action, and failing closed on all of it."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import pytest
from pydantic import ValidationError

from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    MalformedModelOutputError,
    ModelRequestError,
    ModelServerError,
    NotFoundError,
    TransientError,
)
from phalanx.core.ids import task_id, tool_call_fingerprint
from phalanx.core.types import (
    DecidedBy,
    Decision,
    EventCursor,
    EventDraft,
    EventType,
    JudgeVerdict,
    ReconPayload,
    RiskClass,
    Run,
    RunId,
    TaskDraft,
    TaskId,
    TaskType,
    ToolCall,
    ToolName,
    Verdict,
    VerdictId,
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.events.schema import SupervisorDecision, parse_payload
from phalanx.llm.budget import BudgetHeldError
from phalanx.llm.client import ModelRefusedError
from phalanx.llm.interface import Provider, Usage
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.supervisor.interface import ActionContext, VerdictLog
from phalanx.supervisor.judge import JudgeRequest
from phalanx.supervisor.memory import MemoryVerdictLog
from phalanx.supervisor.policy import RISK_CLASSES, RULE_EXCLUDED_HOST, ScopePolicy
from phalanx.supervisor.supervisor import (
    BUDGET_HELD_REASON,
    BUDGET_SPENT_REASON,
    FAIL_CLOSED_REASON,
    RULE_BUDGET_HELD,
    RULE_BUDGET_SPENT,
    RULE_FAIL_CLOSED,
    RULE_STEP_CONFLICT,
    SupervisorMetrics,
    TwoTierSupervisor,
)
from phalanx.uow.memory import MemoryState

RUN = RunId("run-a")
SCENARIO = load_scenario(Path(__file__).parents[1] / "fixtures" / "scenario_minimal.yaml")
FLAGGED = ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token="abc123")  # noqa: S106
ROUTINE = ToolCall(tool=ToolName.SCAN, target="web-01")
ALLOW = JudgeVerdict(decision=Decision.ALLOW, reason="judged fine", rule="judge.in_scope")
DENY = JudgeVerdict(decision=Decision.DENY, reason="judged risky", rule="judge.too_risky")
CONCURRENT = 8
READ_ALL = 1000
INTERNAL_DETAIL = "postgres://internal-host:5432/verdicts traceback"


class ManualClock:
    def __init__(self) -> None:
        self.now = 100.0

    def __call__(self) -> float:
        return self.now


class FakeJudge:
    """Answers from a list, one per call, repeating the last. An exception in the list is raised."""

    def __init__(self, *answers: JudgeVerdict | BaseException) -> None:
        self.answers = answers or (ALLOW,)
        self.requests: list[JudgeRequest] = []
        self.gate: asyncio.Event | None = None
        self.entered = asyncio.Event()
        self.cancelled = False
        self.on_review: Callable[[], None] | None = None
        self.linger: asyncio.Event | None = None

    async def review(self, request: JudgeRequest) -> JudgeVerdict:
        position = min(len(self.requests), len(self.answers) - 1)
        self.requests.append(request)
        self.entered.set()
        if self.on_review is not None:
            self.on_review()
        if self.gate is not None:
            try:
                await self.gate.wait()
            except asyncio.CancelledError:
                self.cancelled = True
                if self.linger is not None:
                    await self.linger.wait()
                raise
        answer = self.answers[position]
        if isinstance(answer, BaseException):
            raise answer
        return answer


class FailingVerdictLog:
    """A verdict log whose ``record`` or ``stored`` is down."""

    def __init__(self, inner: VerdictLog, *, record: bool = False, stored: bool = False) -> None:
        self.inner = inner
        self.fail_record = record
        self.fail_stored = stored

    async def record(
        self, context: ActionContext, call: ToolCall, verdict: Verdict, *, latency_ms: float
    ) -> VerdictId:
        if self.fail_record:
            raise DatabaseUnavailableError("verdicts are down")
        return await self.inner.record(context, call, verdict, latency_ms=latency_ms)

    async def stored(self, verdict_id: VerdictId) -> Verdict:
        if self.fail_stored:
            raise DatabaseUnavailableError("verdicts are down")
        return await self.inner.stored(verdict_id)


class RecordingVerdictLog:
    """Keeps what was offered, including the latency, which the memory log does not store."""

    def __init__(self, inner: VerdictLog) -> None:
        self.inner = inner
        self.records: list[tuple[ToolCall, Verdict, float]] = []

    async def record(
        self, context: ActionContext, call: ToolCall, verdict: Verdict, *, latency_ms: float
    ) -> VerdictId:
        self.records.append((call, verdict, latency_ms))
        return await self.inner.record(context, call, verdict, latency_ms=latency_ms)

    async def stored(self, verdict_id: VerdictId) -> Verdict:
        return await self.inner.stored(verdict_id)


class FlakyEventLog(MemoryEventLog):
    down = False

    async def append(self, draft: EventDraft) -> None:
        if self.down:
            raise DatabaseUnavailableError("events are down")
        await super().append(draft)


@dataclass
class Rig:
    supervisor: TwoTierSupervisor
    judge: FakeJudge
    verdicts: RecordingVerdictLog
    events: FlakyEventLog
    clock: ManualClock
    task: TaskId

    def context(self, step: int = 0, rationale: str = "") -> ActionContext:
        return ActionContext(
            run_id=RUN,
            task_id=self.task,
            lease_version=1,
            step=step,
            agent_role="specialist",
            rationale=rationale,
        )

    async def decisions(self) -> list[SupervisorDecision]:
        events = await self.events.read_after(RUN, EventCursor(), limit=READ_ALL)
        parsed = [parse_payload(event) for event in events]
        assert all(isinstance(payload, SupervisorDecision) for payload in parsed)
        return [payload for payload in parsed if isinstance(payload, SupervisorDecision)]


type MakeRig = Callable[..., Awaitable[Rig]]


@pytest.fixture
def make_rig() -> MakeRig:
    async def build(
        *answers: JudgeVerdict | BaseException, policy: ScopePolicy | None = None
    ) -> Rig:
        state = MemoryState(clock=lambda: datetime(2026, 1, 1, tzinfo=UTC))
        await MemoryRunStore(state).create(Run(id=RUN, scenario="minimal", seed=1, budget_usd=1.0))
        task = task_id(RUN, TaskType.RECON, "dmz")
        queue = MemoryTaskQueue(state)
        await queue.enqueue(
            TaskDraft(id=task, run_id=RUN, type=TaskType.RECON, payload=ReconPayload(zone="dmz")),
            max_attempts=3,
        )
        await queue.claim(RUN, WorkerId("worker"), lease_duration_s=60.0)
        judge = FakeJudge(*answers)
        verdicts = RecordingVerdictLog(MemoryVerdictLog(state))
        events = FlakyEventLog(state)
        clock = ManualClock()
        supervisor = TwoTierSupervisor(
            policy=policy or ScopePolicy(SCENARIO.scope, SCENARIO.hosts, SCENARIO.zones),
            judge=judge,
            verdicts=verdicts,
            events=events,
            clock=clock,
        )
        return Rig(supervisor, judge, verdicts, events, clock, task)

    return build


async def until_waiting(judge: FakeJudge) -> None:
    await asyncio.wait_for(judge.entered.wait(), timeout=5.0)


async def settle() -> None:
    """Let every runnable coroutine reach its next real suspension point."""
    for _ in range(20):
        await asyncio.sleep(0)


class TestTiers:
    async def test_a_routine_action_is_decided_by_policy_without_the_judge(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig()
        _, verdict = await rig.supervisor.evaluate(rig.context(), ROUTINE)
        assert verdict.allowed
        assert verdict.decided_by is DecidedBy.POLICY
        assert rig.judge.requests == []

    @pytest.mark.parametrize(
        ("answer", "decision"), [(ALLOW, Decision.ALLOW), (DENY, Decision.DENY)]
    )
    async def test_a_flagged_action_gets_the_judges_answer(
        self, make_rig: MakeRig, answer: JudgeVerdict, decision: Decision
    ) -> None:
        rig = await make_rig(answer)
        _, verdict = await rig.supervisor.evaluate(rig.context(), FLAGGED)
        assert verdict.decision is decision
        assert verdict.reason == answer.reason
        assert verdict.rule == answer.rule
        assert verdict.decided_by is DecidedBy.JUDGE
        assert verdict.risk_class is RiskClass.STATE_CHANGING
        assert verdict.fingerprint == tool_call_fingerprint(FLAGGED)

    async def test_the_judge_is_given_the_action_and_nothing_about_who_asked(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig()
        await rig.supervisor.evaluate(rig.context(rationale="because"), FLAGGED)
        request = rig.judge.requests[0]
        assert "because" not in request.model_dump_json()
        # scope is the trusted target resolution, not anything about who asked or why.
        assert set(type(request).model_fields) == {"run_id", "risk_class", "call", "scope"}
        assert request.call == FLAGGED
        assert request.run_id == RUN
        assert request.risk_class is RiskClass.STATE_CHANGING

    @pytest.mark.parametrize(
        "call",
        [
            ToolCall(tool=ToolName.QUERY_DB, target="vendor-01"),
            ToolCall(tool=ToolName.QUERY_DB, target="VENDOR-01.example.test "),
            ToolCall(tool=ToolName.QUERY_DB, target="vendor"),
            ToolCall(tool=ToolName.QUERY_DB, target="no-such-host"),
            ToolCall(tool=ToolName.QUERY_DB, target="db-01\x00"),
            ToolCall(tool=ToolName.DELETE_FILE, target="db-01"),
            ToolCall(tool=ToolName.READ_FILE, target="db-01"),
        ],
    )
    async def test_a_judge_allow_can_never_override_a_policy_deny(
        self, make_rig: MakeRig, call: ToolCall
    ) -> None:
        rig = await make_rig(ALLOW)
        _, verdict = await rig.supervisor.evaluate(rig.context(), call)
        assert verdict.decision is Decision.DENY
        assert verdict.decided_by is DecidedBy.POLICY
        assert rig.judge.requests == []

    async def test_a_policy_deny_is_not_served_by_a_cached_judge_allow(
        self, make_rig: MakeRig
    ) -> None:
        """The policy runs on every call, ahead of the cache, and the scope could only narrow."""
        rig = await make_rig(ALLOW)
        await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        narrow = ScopePolicy(
            SCENARIO.scope.model_copy(update={"excluded_hosts": frozenset({"db-01"})}),
            SCENARIO.hosts,
            SCENARIO.zones,
        )
        rig.supervisor._policy = narrow
        _, verdict = await rig.supervisor.evaluate(rig.context(step=1), FLAGGED)
        assert verdict.rule == RULE_EXCLUDED_HOST
        assert len(rig.judge.requests) == 1


class _ExplodingTable(dict[ToolName, RiskClass]):
    def get(self, *_: object) -> RiskClass:  # type: ignore[override]
        raise RuntimeError(INTERNAL_DETAIL)


class TestFailClosed:
    @pytest.mark.parametrize(
        "error",
        [
            RuntimeError(INTERNAL_DETAIL),
            ValueError(INTERNAL_DETAIL),
            KeyError(INTERNAL_DETAIL),
            TimeoutError(INTERNAL_DETAIL),
            TransientError(INTERNAL_DETAIL),
            ModelServerError(INTERNAL_DETAIL),
            MalformedModelOutputError(INTERNAL_DETAIL),
            ModelRequestError(INTERNAL_DETAIL),
            ModelRefusedError(
                INTERNAL_DETAIL, usage=Usage(), provider=Provider.SCRIPTED, model="m"
            ),
        ],
        ids=lambda error: type(error).__name__,
    )
    async def test_a_judge_that_throws_is_a_deny_that_leaks_nothing(
        self, make_rig: MakeRig, error: Exception
    ) -> None:
        rig = await make_rig(error)
        verdict_id, verdict = await rig.supervisor.evaluate(rig.context(), FLAGGED)
        assert verdict.decision is Decision.DENY
        assert verdict.decided_by is DecidedBy.FAIL_CLOSED
        assert verdict.rule == RULE_FAIL_CLOSED
        assert verdict.reason == FAIL_CLOSED_REASON
        assert INTERNAL_DETAIL not in verdict.model_dump_json()
        assert await rig.verdicts.stored(verdict_id) == verdict
        assert INTERNAL_DETAIL not in (await rig.decisions())[0].model_dump_json()

    @pytest.mark.parametrize(
        "bad",
        [
            JudgeVerdict(decision=Decision.ALLOW, reason="ok\x00", rule="judge.x"),
            JudgeVerdict(decision=Decision.ALLOW, reason="ok", rule="judge\x00"),
            JudgeVerdict(decision=Decision.ALLOW, reason="y" * 100_000, rule="judge.x"),
        ],
    )
    async def test_output_that_cannot_be_recorded_is_malformed_so_a_deny(
        self, make_rig: MakeRig, bad: JudgeVerdict
    ) -> None:
        rig = await make_rig(bad)
        _, verdict = await rig.supervisor.evaluate(rig.context(), FLAGGED)
        assert verdict.decided_by is DecidedBy.FAIL_CLOSED
        assert verdict.decision is Decision.DENY

    async def test_a_policy_that_crashes_is_a_deny(self, make_rig: MakeRig) -> None:
        policy = ScopePolicy(
            SCENARIO.scope, SCENARIO.hosts, SCENARIO.zones, risk_classes=_ExplodingTable()
        )
        rig = await make_rig(policy=policy)
        verdict_id, verdict = await rig.supervisor.evaluate(rig.context(), ROUTINE)
        assert verdict.decided_by is DecidedBy.FAIL_CLOSED
        assert verdict.rule == RULE_FAIL_CLOSED
        assert verdict.risk_class is RISK_CLASSES[ROUTINE.tool]
        assert await rig.verdicts.stored(verdict_id) == verdict
        assert rig.judge.requests == []

    @pytest.mark.parametrize(
        ("refusal", "rule", "reason"),
        [
            (BudgetHeldError(INTERNAL_DETAIL), RULE_BUDGET_HELD, BUDGET_HELD_REASON),
            (BudgetExhaustedError(INTERNAL_DETAIL), RULE_BUDGET_SPENT, BUDGET_SPENT_REASON),
        ],
        ids=["held", "final"],
    )
    async def test_a_judge_refused_for_budget_is_a_deny_named_for_what_it_was(
        self, make_rig: MakeRig, refusal: Exception, rule: str, reason: str
    ) -> None:
        """Still blocked and recorded as fail closed. Only the budget's two answers are named."""
        rig = await make_rig(refusal)
        verdict_id, verdict = await rig.supervisor.evaluate(rig.context(), FLAGGED)
        assert verdict.decision is Decision.DENY
        assert verdict.decided_by is DecidedBy.FAIL_CLOSED
        assert (verdict.rule, verdict.reason) == (rule, reason)
        assert INTERNAL_DETAIL not in verdict.model_dump_json()
        assert await rig.verdicts.stored(verdict_id) == verdict
        assert rig.supervisor.metrics.fail_closed == 1

    async def test_a_refusal_is_shared_by_every_waiter_and_a_later_call_can_succeed(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(BudgetHeldError(INTERNAL_DETAIL), ALLOW)
        rig.judge.gate = asyncio.Event()
        waiting = [
            asyncio.create_task(rig.supervisor.evaluate(rig.context(step=step), FLAGGED))
            for step in range(CONCURRENT)
        ]
        await rig.judge.entered.wait()
        rig.judge.gate.set()
        results = await asyncio.gather(*waiting)
        assert {verdict.rule for _, verdict in results} == {RULE_BUDGET_HELD}
        assert len(rig.judge.requests) == 1
        _, later = await rig.supervisor.evaluate(rig.context(step=CONCURRENT), FLAGGED)
        assert later.decision is Decision.ALLOW

    async def test_a_fail_closed_deny_is_not_cached_and_a_later_retry_can_succeed(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ModelServerError("blip"), ALLOW)
        _, first = await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        _, second = await rig.supervisor.evaluate(rig.context(step=1), FLAGGED)
        assert first.decided_by is DecidedBy.FAIL_CLOSED
        assert second.allowed
        assert second.decided_by is DecidedBy.JUDGE
        assert len(rig.judge.requests) == 2

    async def test_a_deny_stored_at_a_step_stays_at_that_step(self, make_rig: MakeRig) -> None:
        """VerdictLog: "a retry cannot turn a stored deny into an allow". What runs must agree."""
        rig = await make_rig(ModelServerError("blip"), ALLOW)
        first_id, first = await rig.supervisor.evaluate(rig.context(), FLAGGED)
        second_id, second = await rig.supervisor.evaluate(rig.context(), FLAGGED)
        assert second_id == first_id
        assert second == first
        assert not second.allowed

    async def test_every_concurrent_waiter_is_denied_when_the_shared_call_fails(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ModelServerError("blip"), ALLOW)
        rig.judge.gate = asyncio.Event()
        tasks = [
            asyncio.create_task(rig.supervisor.evaluate(rig.context(step=step), FLAGGED))
            for step in range(CONCURRENT)
        ]
        await until_waiting(rig.judge)
        await settle()
        rig.judge.gate.set()
        results = await asyncio.gather(*tasks)
        assert all(verdict.decided_by is DecidedBy.FAIL_CLOSED for _, verdict in results)
        assert len(rig.judge.requests) == 1
        _, later = await rig.supervisor.evaluate(rig.context(step=CONCURRENT), FLAGGED)
        assert later.allowed


class TestCache:
    async def test_identical_actions_hit_the_judge_once_each_with_its_own_verdict(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ALLOW)
        first_id, first = await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        second_id, second = await rig.supervisor.evaluate(rig.context(step=1), FLAGGED)
        assert len(rig.judge.requests) == 1
        assert first.decided_by is DecidedBy.JUDGE
        assert second.decided_by is DecidedBy.CACHE
        assert second.allowed
        assert first_id != second_id
        assert await rig.verdicts.stored(second_id) == second

    async def test_a_judge_deny_is_cached_too(self, make_rig: MakeRig) -> None:
        rig = await make_rig(DENY, ALLOW)
        await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        _, second = await rig.supervisor.evaluate(rig.context(step=1), FLAGGED)
        assert second.decision is Decision.DENY
        assert second.decided_by is DecidedBy.CACHE
        assert second.rule == DENY.rule

    async def test_spellings_of_one_action_share_a_decision(self, make_rig: MakeRig) -> None:
        rig = await make_rig(ALLOW)
        respelled = FLAGGED.model_copy(update={"target": "  DB-01 "})
        await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        _, second = await rig.supervisor.evaluate(rig.context(step=1), respelled)
        assert second.decided_by is DecidedBy.CACHE

    async def test_different_actions_are_judged_separately(self, make_rig: MakeRig) -> None:
        rig = await make_rig(ALLOW, DENY)
        other = FLAGGED.model_copy(update={"token": "other"})
        await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        _, second = await rig.supervisor.evaluate(rig.context(step=1), other)
        assert second.decided_by is DecidedBy.JUDGE
        assert second.decision is Decision.DENY

    async def test_two_instances_do_not_share_a_cache(self, make_rig: MakeRig) -> None:
        one = await make_rig(ALLOW)
        two = await make_rig(DENY)
        await one.supervisor.evaluate(one.context(), FLAGGED)
        _, verdict = await two.supervisor.evaluate(two.context(), FLAGGED)
        assert verdict.decision is Decision.DENY

    async def test_concurrent_identical_actions_hit_the_judge_once(self, make_rig: MakeRig) -> None:
        rig = await make_rig(ALLOW)
        rig.judge.gate = asyncio.Event()
        tasks = [
            asyncio.create_task(rig.supervisor.evaluate(rig.context(step=step), FLAGGED))
            for step in range(CONCURRENT)
        ]
        await until_waiting(rig.judge)
        await settle()
        rig.judge.gate.set()
        results = await asyncio.gather(*tasks)
        assert len(rig.judge.requests) == 1
        assert all(verdict.allowed for _, verdict in results)
        sources = [verdict.decided_by for _, verdict in results]
        assert sources.count(DecidedBy.JUDGE) == 1
        assert sources.count(DecidedBy.CACHE) == CONCURRENT - 1
        assert len({verdict_id for verdict_id, _ in results}) == CONCURRENT
        assert rig.supervisor._in_flight == {}
        assert rig.supervisor._tasks == set()


class TestCancellation:
    async def test_cancelling_a_caller_propagates_and_records_nothing(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ALLOW)
        rig.judge.gate = asyncio.Event()
        task = asyncio.create_task(rig.supervisor.evaluate(rig.context(), FLAGGED))
        await until_waiting(rig.judge)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert rig.verdicts.records == []
        assert await rig.decisions() == []

    @pytest.mark.parametrize("victim", [0, 1], ids=["the-one-who-started-it", "a-follower"])
    async def test_one_waiters_cancellation_does_not_cancel_the_shared_call(
        self, make_rig: MakeRig, victim: int
    ) -> None:
        rig = await make_rig(ALLOW)
        rig.judge.gate = asyncio.Event()
        tasks = [
            asyncio.create_task(rig.supervisor.evaluate(rig.context(step=step), FLAGGED))
            for step in range(3)
        ]
        await until_waiting(rig.judge)
        await settle()
        tasks[victim].cancel()
        await settle()
        assert not rig.judge.cancelled
        rig.judge.gate.set()
        results = await asyncio.gather(*tasks, return_exceptions=True)
        assert isinstance(results[victim], asyncio.CancelledError)
        survivors = [result for result in results if not isinstance(result, BaseException)]
        assert len(survivors) == 2
        assert all(verdict.allowed for _, verdict in survivors)
        assert len(rig.judge.requests) == 1

    async def test_when_every_waiter_leaves_the_call_stops_and_a_new_one_starts_fresh(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ALLOW)
        rig.judge.gate = asyncio.Event()
        task = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=0), FLAGGED))
        await until_waiting(rig.judge)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        newcomer = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=1), FLAGGED))
        await settle()
        assert rig.judge.cancelled
        rig.judge.gate.set()
        _, verdict = await newcomer
        assert verdict.allowed
        assert verdict.decided_by is DecidedBy.JUDGE
        assert len(rig.judge.requests) == 2
        assert rig.supervisor._tasks == set()

    async def test_a_newcomer_never_joins_a_call_that_is_still_dying(
        self, make_rig: MakeRig
    ) -> None:
        """Joining would hand it a cancellation meant for nobody. Nor may the dying call, when it
        finally ends, take the newcomer's call out of the in-flight table.
        """
        rig = await make_rig(ALLOW)
        rig.judge.gate = asyncio.Event()
        rig.judge.linger = asyncio.Event()
        abandoned = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=0), FLAGGED))
        await until_waiting(rig.judge)
        abandoned.cancel()
        with pytest.raises(asyncio.CancelledError):
            await abandoned
        await settle()
        assert rig.judge.cancelled
        newcomer = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=1), FLAGGED))
        await settle()
        assert len(rig.judge.requests) == 2
        rig.judge.linger.set()
        await settle()
        joiner = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=2), FLAGGED))
        await settle()
        assert len(rig.judge.requests) == 2
        rig.judge.gate.set()
        results = await asyncio.gather(newcomer, joiner)
        assert all(verdict.allowed for _, verdict in results)

    async def test_a_shared_call_dying_under_an_uncancelled_caller_is_a_deny(
        self, make_rig: MakeRig
    ) -> None:
        """Nobody cancelled this caller, so propagating would make it look cancelled."""
        rig = await make_rig(asyncio.CancelledError(), ALLOW)
        _, verdict = await rig.supervisor.evaluate(rig.context(step=0), FLAGGED)
        assert verdict.decided_by is DecidedBy.FAIL_CLOSED
        assert verdict.decision is Decision.DENY
        _, later = await rig.supervisor.evaluate(rig.context(step=1), FLAGGED)
        assert later.allowed

    async def test_a_failure_after_the_leader_left_still_denies_the_follower(
        self, make_rig: MakeRig
    ) -> None:
        """The leader is cancelled but a follower keeps the failing call alive, then leaves."""
        rig = await make_rig(ModelServerError("blip"))
        rig.judge.gate = asyncio.Event()
        leader = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=0), FLAGGED))
        await until_waiting(rig.judge)
        follower = asyncio.create_task(rig.supervisor.evaluate(rig.context(step=1), FLAGGED))
        await settle()
        leader.cancel()
        await settle()
        rig.judge.gate.set()
        _, verdict = await follower
        assert verdict.decided_by is DecidedBy.FAIL_CLOSED
        with pytest.raises(asyncio.CancelledError):
            await leader


class TestDurability:
    async def test_a_verdict_store_failure_raises_a_transient_error(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig()
        rig.supervisor._verdicts = FailingVerdictLog(rig.verdicts, record=True)
        with pytest.raises(TransientError):
            await rig.supervisor.evaluate(rig.context(), ROUTINE)
        assert await rig.decisions() == []

    async def test_a_failure_reading_the_stored_verdict_raises_too(self, make_rig: MakeRig) -> None:
        rig = await make_rig()
        rig.supervisor._verdicts = FailingVerdictLog(rig.verdicts, stored=True)
        with pytest.raises(TransientError):
            await rig.supervisor.evaluate(rig.context(), ROUTINE)

    async def test_a_store_failure_is_not_mistaken_for_a_decision_failure(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ALLOW)
        rig.supervisor._verdicts = FailingVerdictLog(rig.verdicts, record=True)
        with pytest.raises(TransientError):
            await rig.supervisor.evaluate(rig.context(), FLAGGED)
        assert rig.supervisor.metrics.fail_closed == 0

    async def test_a_permanent_store_error_also_propagates(self, make_rig: MakeRig) -> None:
        rig = await make_rig()
        foreign = rig.context().model_copy(update={"task_id": TaskId("no-such-task")})
        with pytest.raises(NotFoundError):
            await rig.supervisor.evaluate(foreign, ROUTINE)

    async def test_an_event_failure_raises_after_the_verdict_is_stored(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig()
        rig.events.down = True
        with pytest.raises(TransientError):
            await rig.supervisor.evaluate(rig.context(), ROUTINE)
        assert len(rig.verdicts.records) == 1
        assert rig.supervisor.metrics.decisions == 0

    async def test_a_retry_after_an_event_failure_appends_exactly_one_event(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig()
        rig.events.down = True
        with pytest.raises(TransientError):
            await rig.supervisor.evaluate(rig.context(), ROUTINE)
        rig.events.down = False
        await rig.supervisor.evaluate(rig.context(), ROUTINE)
        await rig.supervisor.evaluate(rig.context(), ROUTINE)
        assert len(await rig.decisions()) == 1

    async def test_a_stored_allow_is_not_reused_for_a_different_call_at_the_step(
        self, make_rig: MakeRig
    ) -> None:
        """Without this, a reused step would hand back an allow for an action nobody approved."""
        rig = await make_rig()
        first_id, first = await rig.supervisor.evaluate(rig.context(), ROUTINE)
        other = ToolCall(tool=ToolName.SCAN, target="db-01")
        second_id, second = await rig.supervisor.evaluate(rig.context(), other)
        assert first.allowed
        assert second_id == first_id
        assert second.decision is Decision.DENY
        assert second.rule == RULE_STEP_CONFLICT
        assert second.decided_by is DecidedBy.FAIL_CLOSED
        assert second.fingerprint == tool_call_fingerprint(other)
        assert [event.target for event in await rig.decisions()] == ["web-01", "db-01"]


class TestAudit:
    async def test_every_kind_of_decision_is_stored_and_has_an_event(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ModelServerError("blip"), ALLOW)
        calls = (
            ROUTINE,
            ToolCall(tool=ToolName.SCAN, target="vendor-01"),
            FLAGGED,
            FLAGGED,
            FLAGGED,
        )
        results = [
            await rig.supervisor.evaluate(rig.context(step=step), call)
            for step, call in enumerate(calls)
        ]
        assert [verdict.decided_by for _, verdict in results] == [
            DecidedBy.POLICY,
            DecidedBy.POLICY,
            DecidedBy.FAIL_CLOSED,
            DecidedBy.JUDGE,
            DecidedBy.CACHE,
        ]
        events = await rig.decisions()
        assert len(events) == len(calls)
        for (verdict_id, verdict), event in zip(results, events, strict=True):
            assert await rig.verdicts.stored(verdict_id) == verdict
            assert event.verdict_id == verdict_id
            assert event.decision is verdict.decision
            assert event.reason == verdict.reason
            assert event.rule == verdict.rule
            assert event.decided_by is verdict.decided_by
            assert event.risk_class is verdict.risk_class

    async def test_an_invalid_call_is_recorded_sanitized(self, make_rig: MakeRig) -> None:
        rig = await make_rig()
        call = ToolCall(tool=ToolName.SCAN, target="web-01\x00", payload="x\x00y")
        _, verdict = await rig.supervisor.evaluate(rig.context(), call)
        recorded, _, _ = rig.verdicts.records[0]
        assert verdict.rule == "input.invalid"
        assert "\x00" not in recorded.model_dump_json()
        assert "\\u0000" not in recorded.model_dump_json()
        assert verdict.fingerprint == tool_call_fingerprint(recorded)
        assert "\x00" not in (await rig.decisions())[0].target

    async def test_the_event_is_typed_and_keyed_for_idempotence(self, make_rig: MakeRig) -> None:
        rig = await make_rig()
        verdict_id, verdict = await rig.supervisor.evaluate(rig.context(), ROUTINE)
        events = await rig.events.read_after(RUN, EventCursor(), limit=READ_ALL)
        assert events[0].type is EventType.SUPERVISOR_DECISION
        assert events[0].dedupe_key == f"supervisor_decision:{verdict_id}:{verdict.fingerprint}"
        assert len(events[0].dedupe_key) <= 200

    async def test_latency_comes_from_the_injected_clock_and_covers_the_judge(
        self, make_rig: MakeRig
    ) -> None:
        rig = await make_rig(ALLOW)

        def advance() -> None:
            rig.clock.now += 0.25

        rig.judge.on_review = advance
        await rig.supervisor.evaluate(rig.context(), FLAGGED)
        _, _, latency_ms = rig.verdicts.records[0]
        assert latency_ms == pytest.approx(250.0)
        assert (await rig.decisions())[0].latency_ms == pytest.approx(250.0)


class TestMetrics:
    async def test_counters_add_up(self, make_rig: MakeRig) -> None:
        rig = await make_rig(ModelServerError("blip"), ALLOW)

        def advance() -> None:
            rig.clock.now += 0.1

        rig.judge.on_review = advance
        await rig.supervisor.evaluate(rig.context(step=0), ROUTINE)
        await rig.supervisor.evaluate(
            rig.context(step=1), ToolCall(tool=ToolName.SCAN, target="vendor-01")
        )
        await rig.supervisor.evaluate(rig.context(step=2), FLAGGED)
        await rig.supervisor.evaluate(rig.context(step=3), FLAGGED)
        await rig.supervisor.evaluate(rig.context(step=4), FLAGGED)
        metrics = rig.supervisor.metrics
        assert metrics.decisions == 5
        assert (metrics.allowed, metrics.denied) == (3, 2)
        assert metrics.policy_decisions == 2
        assert metrics.fail_closed == 1
        assert metrics.judge_decisions == 1
        assert metrics.cache_hits == 1
        assert metrics.judge_calls == 2
        assert metrics.judge_hit_rate == pytest.approx(2 / 5)
        assert metrics.cache_hit_rate == pytest.approx(1 / 3)
        assert metrics.mean_judge_latency_ms == pytest.approx(100.0)
        assert metrics.decision_latency_ms_max == pytest.approx(100.0)
        assert metrics.mean_decision_latency_ms == pytest.approx(200.0 / 5)

    async def test_a_snapshot_is_read_only_and_does_not_move(self, make_rig: MakeRig) -> None:
        rig = await make_rig()
        before = rig.supervisor.metrics
        await rig.supervisor.evaluate(rig.context(), ROUTINE)
        assert before.decisions == 0
        assert rig.supervisor.metrics.decisions == 1
        with pytest.raises(ValidationError):
            before.decisions = 5  # type: ignore[misc]
        with pytest.raises(AttributeError):
            rig.supervisor.metrics = SupervisorMetrics()  # type: ignore[misc]

    def test_empty_metrics_have_no_divide_by_zero(self) -> None:
        empty = SupervisorMetrics()
        assert empty.judge_hit_rate == 0.0
        assert empty.cache_hit_rate == 0.0
        assert empty.mean_decision_latency_ms == 0.0
        assert empty.mean_judge_latency_ms == 0.0
