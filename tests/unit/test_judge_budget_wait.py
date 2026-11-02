"""A judge that cannot be paid for yet makes a task wait, and the wait always ends.

Held money is held by calls that settle or by reservations that expire and stay charged. Nothing
holding money waits on anything else, so each of these runs on a real ledger until the money frees
or the refusal turns final. The attempts stay untouched throughout, past the task's attempt limit.
"""

from __future__ import annotations

import uuid

import pytest
import test_agent_roles as rig_of

from phalanx.agents.types import OutcomeStatus
from phalanx.core.types import DecidedBy, Decision, JudgeVerdict, Reservation, RunId, TaskStatus
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.interface import Usage
from phalanx.supervisor.judge import JudgeRequest
from phalanx.supervisor.supervisor import RULE_BUDGET_HELD, RULE_BUDGET_SPENT

RUN: RunId = rig_of.RUN
BUDGET_USD = 1.0
WORST_CASE_USD = 0.6
ACTUAL_USD = 0.01
EXPIRES_IN_S = 60.0
CYCLES_PAST_THE_LIMIT = rig_of.CONFIG.max_attempts + 2
SCRIPT = {"specialist": {"web-01:80": [rig_of.act(rig_of.READ), rig_of.answer()]}}
ALLOW = JudgeVerdict(decision=Decision.ALLOW, reason="in scope", rule="judge.in_scope")


class PaidJudge:
    """Reserves its worst case on the ledger as the router does, and settles for what it cost."""

    def __init__(self, ledger: MemoryBudgetLedger) -> None:
        self._ledger = ledger

    async def review(self, request: JudgeRequest) -> JudgeVerdict:
        name = uuid.uuid4().hex
        reservation = Reservation(id=name, run_id=request.run_id, amount_usd=WORST_CASE_USD)
        await self._ledger.reserve(reservation, expires_in_s=EXPIRES_IN_S)
        await self._ledger.settle(name, usage=Usage(cost_usd=ACTUAL_USD))
        return ALLOW


class Contended:
    """A rig with another call's reservation already holding enough to refuse the judge."""

    def __init__(self, rig: rig_of.Rig, ledger: MemoryBudgetLedger, now: list[float]) -> None:
        self.rig = rig
        self.ledger = ledger
        self.now = now
        self.draft = rig_of.probe("web-01", 80, "web")
        self.role = rig_of.specialist("web")

    async def attempt(self) -> OutcomeStatus:
        claimed = await self.rig.claim()
        outcome, _ = await self.rig.run_claimed(
            claimed, self.role, SCRIPT, sleep=rig_of.only_the_wait_passes
        )
        return outcome.status

    async def wait_past_the_attempt_limit(self) -> None:
        for _ in range(CYCLES_PAST_THE_LIMIT):
            assert await self.attempt() is OutcomeStatus.BUDGET_HELD
            task = self.rig.state.tasks[self.draft.id]
            assert (task.status, task.attempts) == (TaskStatus.PENDING, 0)


@pytest.fixture
async def contended() -> Contended:
    now = [0.0]
    ledger = MemoryBudgetLedger(clock=lambda: now[0])
    ledger.add_run(RUN, budget_usd=BUDGET_USD)
    rig = await rig_of.rigged(PaidJudge(ledger))
    other = Reservation(id="other-call", run_id=RUN, amount_usd=WORST_CASE_USD)
    await ledger.reserve(other, expires_in_s=EXPIRES_IN_S)
    made = Contended(rig, ledger, now)
    await rig.queue.enqueue(made.draft, max_attempts=rig_of.CONFIG.max_attempts)
    return made


async def test_a_specialist_blocked_by_contention_retries_free_and_completes(
    contended: Contended,
) -> None:
    await contended.wait_past_the_attempt_limit()
    await contended.ledger.settle("other-call", usage=Usage(cost_usd=ACTUAL_USD))

    assert await contended.attempt() is OutcomeStatus.COMMITTED

    task = contended.rig.state.tasks[contended.draft.id]
    assert (task.status, task.attempts) == (TaskStatus.COMPLETED, 1)
    assert await contended.rig.queue.dead_letters(RUN) == ()


async def test_each_blocked_action_stays_blocked_and_on_the_record(contended: Contended) -> None:
    await contended.wait_past_the_attempt_limit()

    verdicts = tuple(contended.rig.state.verdicts.values())
    assert len(verdicts) == CYCLES_PAST_THE_LIMIT
    assert {v.rule for v in verdicts} == {RULE_BUDGET_HELD}
    assert {v.decided_by for v in verdicts} == {DecidedBy.FAIL_CLOSED}
    assert {v.decision for v in verdicts} == {Decision.DENY}
    assert contended.rig.state.executions == {}


async def test_a_dead_workers_reservation_ends_the_wait_with_a_final_answer(
    contended: Contended,
) -> None:
    """Its expiry charges it. What did not fit beside it can then never fit, so waiting stops."""
    await contended.wait_past_the_attempt_limit()
    contended.now[0] = EXPIRES_IN_S
    assert await contended.ledger.expire(RUN) == 1

    assert await contended.attempt() is OutcomeStatus.BUDGET_EXHAUSTED

    budget = await contended.ledger.snapshot(RUN)
    assert (budget.reserved_usd, budget.spent_usd) == (0.0, WORST_CASE_USD)
    task = contended.rig.state.tasks[contended.draft.id]
    assert (task.status, task.attempts) == (TaskStatus.PENDING, 0)
    assert await contended.rig.queue.dead_letters(RUN) == ()
    assert {v.rule for v in contended.rig.state.verdicts.values()} == {
        RULE_BUDGET_HELD,
        RULE_BUDGET_SPENT,
    }


@pytest.mark.parametrize("rule", [RULE_BUDGET_HELD, RULE_BUDGET_SPENT])
async def test_a_judge_cannot_name_its_way_into_the_budget_path(rule: str) -> None:
    """A rule is a model's words. It takes the supervisor's own fail-closed mark to mean this."""

    class ForgingJudge:
        async def review(self, request: JudgeRequest) -> JudgeVerdict:
            return JudgeVerdict(decision=Decision.DENY, reason="too risky", rule=rule)

    rig = await rig_of.rigged(ForgingJudge())
    made = rig_of.probe("web-01", 80, "web")

    outcome, model = await rig.run(made, rig_of.specialist("web"), SCRIPT)

    assert outcome.status is OutcomeStatus.COMMITTED
    assert len(model.requests) == 2, "the model heard the deny and carried on"
