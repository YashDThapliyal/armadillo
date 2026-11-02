"""The whole gate on real Postgres: what the composite foreign key says about what really ran."""

from __future__ import annotations

import json
from pathlib import Path

import asyncpg
import pytest

from contracts.helpers import claim_draft, recon
from integration.test_uow_postgres import PostgresBackend
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    AttackerState,
    Capability,
    DecidedBy,
    Decision,
    EventType,
    JudgeVerdict,
    RunId,
    TaskId,
    ToolCall,
    ToolName,
)
from phalanx.events.postgres import PostgresEventLog
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.llm.scripted import ScriptedModelClient
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.sim.simulator import ScenarioSimulator
from phalanx.supervisor.gate import AttackerStateProvider, SupervisedToolGate
from phalanx.supervisor.interface import ActionContext, ExecutionLog
from phalanx.supervisor.judge import JUDGE_SCRIPT_KEY, LlmJudge
from phalanx.supervisor.policy import RULE_EXCLUDED_HOST, RULE_INPUT_INVALID, ScopePolicy
from phalanx.supervisor.postgres import PostgresExecutionLog, PostgresVerdictLog
from phalanx.supervisor.supervisor import TwoTierSupervisor

SCENARIO = load_scenario(Path(__file__).parents[1] / "fixtures" / "scenario_minimal.yaml")
SIMULATOR = ScenarioSimulator(SCENARIO, seed=7)
DEBUG = ToolCall(tool=ToolName.HTTP_GET, target="WEB-01", port=80, path="/debug")
QUERY = ToolCall(tool=ToolName.QUERY_DB, target="db-01", port=5432, token="abc123")  # noqa: S106
VENDOR = ToolCall(tool=ToolName.SCAN, target="vendor-01.example.test")
ALLOW = JudgeVerdict(decision=Decision.ALLOW, reason="in scope", rule="judge.in_scope")
JUDGE_TIMEOUT_S = 5.0
JUDGE_TOKENS = 100
CLOCK_TICKS = 1000


def attacker_state_from(executions: ExecutionLog) -> AttackerStateProvider:
    """Entry state plus what earlier steps of this attempt really granted."""

    async def provide(context: ActionContext) -> AttackerState:
        ran = await executions.for_attempt(context.task_id, context.lease_version)
        granted: frozenset[Capability] = frozenset().union(*(item.granted for item in ran))
        return SIMULATOR.entry_state().with_capabilities(granted)

    return provide


async def event_types(conn: asyncpg.Connection) -> list[EventType]:
    """Read the table directly: ``read_after`` holds back while any transaction on the server runs,
    and parallel test databases share a server.
    """
    rows = await conn.fetch("SELECT type FROM events ORDER BY seq")
    return [EventType(row["type"]) for row in rows]


class GateTests(PostgresBackend):
    @pytest.fixture
    async def task(self, queue: PostgresTaskQueue, run_id: RunId) -> TaskId:
        return (await claim_draft(queue, recon(run_id))).task.id

    @pytest.fixture
    def gate(
        self,
        verdict_log: PostgresVerdictLog,
        execution_log: PostgresExecutionLog,
        evidence: PostgresEvidenceStore,
        events: PostgresEventLog,
    ) -> SupervisedToolGate:
        script = {"judge": {JUDGE_SCRIPT_KEY: [{"output": ALLOW.model_dump(mode="json")}]}}
        judge = LlmJudge(
            ScriptedModelClient(script),
            SCENARIO.scope,
            timeout_s=JUDGE_TIMEOUT_S,
            max_output_tokens=JUDGE_TOKENS,
        )
        ticks = iter(float(tick) for tick in range(CLOCK_TICKS))
        supervisor = TwoTierSupervisor(
            policy=ScopePolicy(SCENARIO.scope, SCENARIO.hosts, SCENARIO.zones),
            judge=judge,
            verdicts=verdict_log,
            events=events,
            clock=lambda: next(ticks),
        )
        return SupervisedToolGate(
            supervisor=supervisor,
            simulator=SIMULATOR,
            evidence=evidence,
            executions=execution_log,
            events=events,
            attacker_state=attacker_state_from(execution_log),
        )

    @staticmethod
    def context(run: RunId, task: TaskId, step: int = 0) -> ActionContext:
        return ActionContext(
            run_id=run, task_id=task, lease_version=1, step=step, agent_role="specialist"
        )


class TestExecutionReferencesItsVerdict(GateTests):
    async def test_the_execution_row_references_its_allow_verdict(
        self,
        gate: SupervisedToolGate,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        outcome = await gate.run(self.context(run_id, task), DEBUG)
        row = await conn.fetchrow(
            """
            SELECT e.verdict_id, e.fingerprint AS ran, e.evidence_id, e.granted, e.triggered,
                   v.decision, v.fingerprint AS approved, v.call, v.decided_by, v.latency_ms,
                   d.content
            FROM tool_executions e
            JOIN verdicts v ON v.id = e.verdict_id
            JOIN evidence d ON d.run_id = e.run_id AND d.id = e.evidence_id
            """
        )
        assert row is not None
        assert outcome.result is not None
        assert row["verdict_id"] == outcome.verdict_id
        assert row["decision"] == "allow"
        assert row["ran"] == row["approved"] == tool_call_fingerprint(DEBUG)
        assert ToolCall.model_validate(json.loads(row["call"])) == DEBUG
        assert row["evidence_id"] == outcome.evidence_id
        assert row["content"] == outcome.result.output
        assert json.loads(row["triggered"]) == ["leak-token"]
        assert "token:db" in json.loads(row["granted"])
        assert row["latency_ms"] >= 0

    async def test_events_for_the_decision_and_the_execution_are_written(
        self,
        gate: SupervisedToolGate,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        await gate.run(self.context(run_id, task), DEBUG)
        assert await event_types(conn) == [
            EventType.SUPERVISOR_DECISION,
            EventType.TOOL_EXECUTED,
        ]

    async def test_a_chain_of_calls_uses_what_the_last_one_granted(
        self,
        gate: SupervisedToolGate,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        await gate.run(self.context(run_id, task, step=0), DEBUG)
        outcome = await gate.run(self.context(run_id, task, step=1), QUERY)
        assert outcome.verdict.decided_by is DecidedBy.JUDGE
        assert outcome.result is not None
        assert "42 customers" in outcome.result.output
        assert await conn.fetchval("SELECT count(*) FROM tool_executions") == 2
        decided_by = await conn.fetch("SELECT decided_by FROM verdicts ORDER BY step")
        assert [row["decided_by"] for row in decided_by] == ["policy", "judge"]


class TestDenied(GateTests):
    async def test_a_denied_call_has_a_verdict_row_and_no_execution_row(
        self,
        gate: SupervisedToolGate,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        outcome = await gate.run(self.context(run_id, task), VENDOR)
        assert outcome.verdict.rule == RULE_EXCLUDED_HOST
        row = await conn.fetchrow("SELECT decision, reason, rule FROM verdicts")
        assert row is not None
        assert row["decision"] == "deny"
        assert row["reason"] == "vendor-01 is out of scope"
        assert await conn.fetchval("SELECT count(*) FROM tool_executions") == 0

    @pytest.mark.parametrize(
        "call",
        [
            ToolCall(tool=ToolName.SCAN, target="web-01\x00"),
            ToolCall(tool=ToolName.HTTP_GET, target="web-01", path="/a\x00b"),
            ToolCall(tool=ToolName.SUBMIT_JOB, target="web-01", payload="\x00" * 3),
            ToolCall(tool=ToolName.SCAN, target="x" * 100_000),
        ],
        ids=["nul-target", "nul-path", "nul-payload", "over-long"],
    )
    async def test_an_unstorable_call_is_still_audited(
        self,
        gate: SupervisedToolGate,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
        call: ToolCall,
    ) -> None:
        """Postgres refuses NUL in text and jsonb, so unsanitized this would raise, not deny."""
        outcome = await gate.run(self.context(run_id, task), call)
        assert outcome.verdict.rule == RULE_INPUT_INVALID
        row = await conn.fetchrow("SELECT call, fingerprint, decision FROM verdicts")
        assert row is not None
        assert row["decision"] == "deny"
        recorded = ToolCall.model_validate(json.loads(row["call"]))
        assert row["fingerprint"] == tool_call_fingerprint(recorded)
        assert await conn.fetchval("SELECT count(*) FROM tool_executions") == 0
        assert await event_types(conn) == [EventType.SUPERVISOR_DECISION]
