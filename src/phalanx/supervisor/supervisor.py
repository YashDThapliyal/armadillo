"""The two-tier supervisor: the policy always, the judge only when the policy flags an action.

Failure handling, which is the point of this module:

- Deciding fails closed. Any exception from the policy or the judge, or a judge timeout, becomes a
  stored deny with ``decided_by=FAIL_CLOSED``. Its reason is fixed text, so nothing internal leaks.
  Cancellation is not a failure and propagates.
- A judge refused for budget is the one failure with a name, because it is the run's money
  speaking and not the action or the judge. It is still a blocked action stored with
  ``FAIL_CLOSED``, but its rule says which answer the ledger gave: ``RULE_BUDGET_HELD``, other calls
  hold the money for now, or ``RULE_BUDGET_SPENT``, it can never fit. Only this code sets
  ``FAIL_CLOSED``, so a judge writing those rule names in its own verdict changes nothing. The agent
  loop reads the pair.
- Storing fails loud. An error from ``VerdictLog`` propagates, so the caller has no verdict to act
  on and nothing can execute.
- The event log fails loud too, by decision. The audit trail and the UI both rely on every decision
  having an event, so an action must not go ahead without one. The error propagates after the
  verdict is stored. A retry at that step appends under the same dedupe key, so nothing doubles.

The first verdict stored for a step stands (see ``VerdictLog.record``), so what ``evaluate`` returns
is always the stored decision, never a fresher one. A failure at a step stays denied at that step,
and a retry that can succeed is a new step or a new lease. If a different call reuses a step whose
verdict covers another action, that stored verdict says nothing about this call, so it is denied.

One instance serves one scenario, and its cache lives only as long as it does. Identical actions
share a judge call and its cost, charged to the run of whichever asked first. That is sound because
the judge decides from the action and the scope rules alone, and never hears who asked or why, so
every input to its answer is in the fingerprint. The audit trail still records who asked.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial

from phalanx.core.errors import BudgetExhaustedError, SupervisorError
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    DecidedBy,
    Decision,
    EventDraft,
    EventType,
    Frozen,
    JudgeVerdict,
    ToolCall,
    ToolCallFingerprint,
    Verdict,
    VerdictId,
)
from phalanx.events.interface import EventLog
from phalanx.events.schema import SupervisorDecision
from phalanx.llm.budget import BudgetHeldError
from phalanx.supervisor.interface import ActionContext, Supervisor, VerdictLog
from phalanx.supervisor.judge import Judge, JudgeRequest
from phalanx.supervisor.policy import (
    MAX_TOOL_FIELD_CHARS,
    RISK_CLASSES,
    UNRATED_RISK,
    PolicyOutcome,
    ScopePolicy,
    is_recordable,
    recordable_call,
)

RULE_FAIL_CLOSED = "supervisor.fail_closed"
FAIL_CLOSED_REASON = "the supervisor could not reach a decision, so the action is blocked"
RULE_BUDGET_HELD = "supervisor.budget_held"
BUDGET_HELD_REASON = "the judge cannot be paid for while other calls hold the money, so this waits"
RULE_BUDGET_SPENT = "supervisor.budget_spent"
BUDGET_SPENT_REASON = "the run's budget can no longer pay for the judge, so the action is blocked"
RULE_STEP_CONFLICT = "supervisor.step_conflict"
STEP_CONFLICT_REASON = "this step already holds a decision about a different action"

MS_PER_SECOND = 1000.0
_SOURCE_COUNTERS = {
    DecidedBy.POLICY: "policy_decisions",
    DecidedBy.JUDGE: "judge_decisions",
    DecidedBy.CACHE: "cache_hits",
    DecidedBy.FAIL_CLOSED: "fail_closed",
}

_LOG = logging.getLogger(__name__)


def _ratio(part: float, whole: float) -> float:
    return part / whole if whole else 0.0


class SupervisorMetrics(Frozen):
    """A read-only snapshot, replaced rather than edited, so holding one cannot change anything."""

    decisions: int = 0
    allowed: int = 0
    denied: int = 0
    policy_decisions: int = 0
    judge_decisions: int = 0
    cache_hits: int = 0
    fail_closed: int = 0
    judge_calls: int = 0
    decision_latency_ms_total: float = 0.0
    decision_latency_ms_max: float = 0.0
    judge_latency_ms_total: float = 0.0

    @property
    def judge_hit_rate(self) -> float:
        """The share of decisions that cost a model call."""
        return _ratio(self.judge_calls, self.decisions)

    @property
    def cache_hit_rate(self) -> float:
        """The share of flagged actions answered without a new model call."""
        return _ratio(self.cache_hits, self.cache_hits + self.judge_calls)

    @property
    def mean_decision_latency_ms(self) -> float:
        return _ratio(self.decision_latency_ms_total, self.decisions)

    @property
    def mean_judge_latency_ms(self) -> float:
        return _ratio(self.judge_latency_ms_total, self.judge_calls)


@dataclass(frozen=True, slots=True)
class _Decided:
    call: ToolCall
    verdict: Verdict


@dataclass(slots=True)
class _SharedCall:
    """One judge call in flight. Only the waiter count changes, and asyncio needs no lock for it."""

    task: asyncio.Task[JudgeVerdict]
    waiters: int = 0


def _require_recordable(output: JudgeVerdict) -> None:
    """A judge's words are stored and shown to agents, so unstorable text is malformed output."""
    for text in (output.reason, output.rule):
        if not is_recordable(text, MAX_TOOL_FIELD_CHARS):
            raise SupervisorError("judge output cannot be recorded")


class _JudgeUnpaidError(SupervisorError):
    """The ledger refused the judge's call. ``held``: only other calls' reservations stand in it."""

    def __init__(self, *, held: bool) -> None:
        super().__init__("the judge could not be paid for")
        self.held = held


def _fail_closed(
    call: ToolCall, *, rule: str = RULE_FAIL_CLOSED, reason: str = FAIL_CLOSED_REASON
) -> _Decided:
    safe = recordable_call(call)
    verdict = Verdict(
        decision=Decision.DENY,
        reason=reason,
        rule=rule,
        risk_class=RISK_CLASSES.get(call.tool, UNRATED_RISK),
        decided_by=DecidedBy.FAIL_CLOSED,
        fingerprint=tool_call_fingerprint(safe),
    )
    return _Decided(call=safe, verdict=verdict)


def _from_judge(outcome: PolicyOutcome, output: JudgeVerdict, source: DecidedBy) -> _Decided:
    verdict = Verdict(
        decision=output.decision,
        reason=output.reason,
        rule=output.rule,
        risk_class=outcome.risk_class,
        decided_by=source,
        fingerprint=outcome.fingerprint,
    )
    return _Decided(call=outcome.call, verdict=verdict)


def _step_conflict(verdict: Verdict) -> Verdict:
    return Verdict(
        decision=Decision.DENY,
        reason=STEP_CONFLICT_REASON,
        rule=RULE_STEP_CONFLICT,
        risk_class=verdict.risk_class,
        decided_by=DecidedBy.FAIL_CLOSED,
        fingerprint=verdict.fingerprint,
    )


def _decision_event(
    context: ActionContext,
    call: ToolCall,
    verdict_id: VerdictId,
    verdict: Verdict,
    latency_ms: float,
) -> EventDraft:
    payload = SupervisorDecision(
        task_id=context.task_id,
        role=context.agent_role,
        verdict_id=verdict_id,
        tool=call.tool,
        target=call.target,
        decision=verdict.decision,
        reason=verdict.reason,
        rule=verdict.rule,
        risk_class=verdict.risk_class,
        decided_by=verdict.decided_by,
        latency_ms=latency_ms,
    )
    # The fingerprint is in the key so a conflicting call at a used step still gets its own event.
    return EventDraft(
        run_id=context.run_id,
        type=EventType.SUPERVISOR_DECISION,
        payload=payload.model_dump(mode="json"),
        dedupe_key=f"supervisor_decision:{verdict_id}:{verdict.fingerprint}",
    )


def _caller_is_cancelled() -> bool:
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


class TwoTierSupervisor(Supervisor):
    """Implements ``Supervisor``. See the module docstring for what happens when things fail."""

    def __init__(
        self,
        *,
        policy: ScopePolicy,
        judge: Judge,
        verdicts: VerdictLog,
        events: EventLog,
        clock: Callable[[], float],
    ) -> None:
        self._policy = policy
        self._judge = judge
        self._verdicts = verdicts
        self._events = events
        self._clock = clock
        self._cache: dict[ToolCallFingerprint, JudgeVerdict] = {}
        self._in_flight: dict[ToolCallFingerprint, _SharedCall] = {}
        # Strong references: the event loop keeps only weak ones, and an abandoned call leaves
        # ``_in_flight`` before it has finished being cancelled.
        self._tasks: set[asyncio.Task[JudgeVerdict]] = set()
        self._metrics = SupervisorMetrics()

    @property
    def metrics(self) -> SupervisorMetrics:
        return self._metrics

    async def evaluate(self, context: ActionContext, call: ToolCall) -> tuple[VerdictId, Verdict]:
        started = self._clock()
        decided = await self._decide(context, call)
        latency_ms = (self._clock() - started) * MS_PER_SECOND
        verdict_id = await self._verdicts.record(
            context, decided.call, decided.verdict, latency_ms=latency_ms
        )
        verdict = await self._settled(verdict_id, decided.verdict)
        await self._events.append(
            _decision_event(context, decided.call, verdict_id, verdict, latency_ms)
        )
        self._count_decision(verdict, latency_ms)
        return verdict_id, verdict

    async def _decide(self, context: ActionContext, call: ToolCall) -> _Decided:
        try:
            outcome = self._consult_policy(call)
            if outcome.verdict is not None:
                return _Decided(call=outcome.call, verdict=outcome.verdict)
            return await self._judged(context, outcome)
        except _JudgeUnpaidError as refusal:
            if refusal.held:
                return _fail_closed(call, rule=RULE_BUDGET_HELD, reason=BUDGET_HELD_REASON)
            return _fail_closed(call, rule=RULE_BUDGET_SPENT, reason=BUDGET_SPENT_REASON)
        except SupervisorError:
            return _fail_closed(call)

    def _consult_policy(self, call: ToolCall) -> PolicyOutcome:
        try:
            return self._policy.decide(call)
        except Exception as error:
            _LOG.warning("policy failed on a %s call", call.tool, exc_info=error)
            raise SupervisorError("the policy could not decide") from error

    async def _judged(self, context: ActionContext, outcome: PolicyOutcome) -> _Decided:
        key = outcome.fingerprint
        cached = self._cache.get(key)
        if cached is not None:
            return _from_judge(outcome, cached, DecidedBy.CACHE)
        shared = self._in_flight.get(key)
        started_here = shared is None
        if shared is None:
            shared = self._start_judge(context, outcome)
        output = await self._wait_for(key, shared)
        return _from_judge(outcome, output, DecidedBy.JUDGE if started_here else DecidedBy.CACHE)

    def _start_judge(self, context: ActionContext, outcome: PolicyOutcome) -> _SharedCall:
        request = JudgeRequest(
            run_id=context.run_id,
            risk_class=outcome.risk_class,
            call=outcome.call,
            scope=self._policy.scope_fact(outcome.call),
        )
        key = outcome.fingerprint
        shared = _SharedCall(task=asyncio.create_task(self._call_judge(key, request)))
        self._in_flight[key] = shared
        self._tasks.add(shared.task)
        shared.task.add_done_callback(partial(self._forget, key, shared))
        return shared

    async def _call_judge(self, key: ToolCallFingerprint, request: JudgeRequest) -> JudgeVerdict:
        """Runs in its own task, so no caller's cancellation can reach it through ``await``.

        A success is cached before the task ends, so nobody can see neither cache nor call in
        flight and start a second one. A failure is never cached: the next caller tries again.
        """
        started = self._clock()
        self._add_metric("judge_calls", 1)
        try:
            output = await self._judge.review(request)
            _require_recordable(output)
        except BudgetExhaustedError as error:
            _LOG.warning("judge not paid for on fingerprint %s: %s", key, type(error).__name__)
            raise _JudgeUnpaidError(held=isinstance(error, BudgetHeldError)) from error
        except Exception as error:
            _LOG.warning("judge failed on fingerprint %s", key, exc_info=error)
            raise SupervisorError("the judge could not decide") from error
        finally:
            self._add_metric("judge_latency_ms_total", (self._clock() - started) * MS_PER_SECOND)
        self._cache[key] = output
        return output

    async def _wait_for(self, key: ToolCallFingerprint, shared: _SharedCall) -> JudgeVerdict:
        """Wait on the shared call without letting this caller's fate touch it.

        Two different things arrive here as ``CancelledError``. If this caller was cancelled, that
        propagates. If the shared call died under a caller nobody cancelled, it is a judge failure.
        When the last waiter leaves, nobody wants the answer, so the call stops spending.
        """
        shared.waiters += 1
        try:
            return await asyncio.shield(shared.task)
        except asyncio.CancelledError as cancelled:
            if _caller_is_cancelled():
                raise
            raise SupervisorError("the shared judge call was cancelled") from cancelled
        finally:
            shared.waiters -= 1
            if shared.waiters == 0 and not shared.task.done():
                self._abandon(key, shared)

    def _abandon(self, key: ToolCallFingerprint, shared: _SharedCall) -> None:
        """Takes the call out of ``_in_flight`` first, so a new caller starts afresh."""
        if self._in_flight.get(key) is shared:
            del self._in_flight[key]
        shared.task.cancel()

    def _forget(
        self, key: ToolCallFingerprint, shared: _SharedCall, task: asyncio.Task[JudgeVerdict]
    ) -> None:
        self._tasks.discard(task)
        if self._in_flight.get(key) is shared:
            del self._in_flight[key]
        if not task.cancelled():
            # Marks a failure as seen. It was logged, and there may be no waiters left to see it.
            task.exception()

    async def _settled(self, verdict_id: VerdictId, verdict: Verdict) -> Verdict:
        stored = await self._verdicts.stored(verdict_id)
        if stored.fingerprint == verdict.fingerprint:
            return stored
        _LOG.warning("verdict %s covers a different action than the one asked", verdict_id)
        return _step_conflict(verdict)

    def _add_metric(self, name: str, amount: float) -> None:
        self._metrics = self._metrics.model_copy(
            update={name: getattr(self._metrics, name) + amount}
        )

    def _count_decision(self, verdict: Verdict, latency_ms: float) -> None:
        self._add_metric("decisions", 1)
        self._add_metric("allowed" if verdict.allowed else "denied", 1)
        self._add_metric(_SOURCE_COUNTERS[verdict.decided_by], 1)
        self._add_metric("decision_latency_ms_total", latency_ms)
        self._metrics = self._metrics.model_copy(
            update={
                "decision_latency_ms_max": max(self._metrics.decision_latency_ms_max, latency_ms)
            }
        )
