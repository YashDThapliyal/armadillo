"""PostgresVerdictLog and PostgresExecutionLog: the contract suites, then what only SQL can show."""

from __future__ import annotations

import asyncio
import json

import asyncpg
import pytest

from contracts.execution_log_contract import ExecutionLogContract
from contracts.helpers import (
    EVIDENCE_TEXT,
    claim_draft,
    make_call,
    make_context,
    make_verdict,
    recon,
)
from contracts.verdict_log_contract import VerdictLogContract
from integration.test_uow_postgres import PostgresBackend
from phalanx.core.errors import EvidenceNotFoundError, NotFoundError, PermanentError
from phalanx.core.ids import tool_call_fingerprint
from phalanx.core.types import (
    Capability,
    Decision,
    RunId,
    TaskId,
    ToolCall,
    ToolExecution,
    ToolName,
    VerdictId,
)
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.supervisor.postgres import PostgresExecutionLog, PostgresVerdictLog

LATENCY_MS = 12.5
CONCURRENT = 10
ALLOW = make_verdict()
DENY = make_verdict(decision=Decision.DENY)


class TestPostgresVerdictLog(PostgresBackend, VerdictLogContract):
    """Every sentence of the interface, against the real thing."""


class TestPostgresExecutionLog(PostgresBackend, ExecutionLogContract):
    """Every sentence of the interface, against the real thing."""


class AuditTests(PostgresBackend):
    @pytest.fixture
    async def task(self, queue: PostgresTaskQueue, run_id: RunId) -> TaskId:
        return (await claim_draft(queue, recon(run_id))).task.id


class TestVerdictRow(AuditTests):
    async def test_every_field_is_stored_including_the_latency_and_the_call(
        self,
        verdict_log: PostgresVerdictLog,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        call = ToolCall(tool=ToolName.HTTP_GET, target="web1", port=443, path="/admin")
        context = make_context(run_id, task, step=4)
        await verdict_log.record(context, call, ALLOW, latency_ms=LATENCY_MS)
        row = await conn.fetchrow("SELECT * FROM verdicts")
        assert row is not None
        assert row["latency_ms"] == LATENCY_MS
        assert (row["run_id"], row["task_id"], row["lease_version"], row["step"]) == (
            run_id,
            task,
            1,
            4,
        )
        assert row["agent_role"] == context.agent_role
        assert ToolCall.model_validate(json.loads(row["call"])) == call

    async def test_a_retry_does_not_touch_the_stored_row(
        self,
        verdict_log: PostgresVerdictLog,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        context = make_context(run_id, task)
        await verdict_log.record(context, make_call(), DENY, latency_ms=LATENCY_MS)
        before = await conn.fetchrow("SELECT *, xmin::text FROM verdicts")
        await verdict_log.record(context, make_call(), ALLOW, latency_ms=LATENCY_MS + 1)
        assert await conn.fetchrow("SELECT *, xmin::text FROM verdicts") == before

    async def test_concurrent_records_of_one_step_keep_one_decision(
        self,
        verdict_log: PostgresVerdictLog,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        context = make_context(run_id, task)
        verdicts = (ALLOW, DENY)
        ids = await asyncio.gather(
            *(
                verdict_log.record(context, make_call(), verdicts[n % 2], latency_ms=LATENCY_MS)
                for n in range(CONCURRENT)
            )
        )
        assert len(set(ids)) == 1
        assert await conn.fetchval("SELECT count(*) FROM verdicts") == 1

    @pytest.mark.parametrize("latency", [float("nan"), float("inf")])
    async def test_a_latency_the_check_constraint_would_miss_is_refused(
        self, verdict_log: PostgresVerdictLog, run_id: RunId, task: TaskId, latency: float
    ) -> None:
        with pytest.raises(PermanentError):
            await verdict_log.record(
                make_context(run_id, task), make_call(), ALLOW, latency_ms=latency
            )

    async def test_a_nul_from_a_model_in_the_call_is_refused_typed_so_nothing_runs(
        self, verdict_log: PostgresVerdictLog, run_id: RunId, task: TaskId
    ) -> None:
        call = ToolCall(tool=ToolName.READ_FILE, target="web1", path="/etc/\x00passwd")
        with pytest.raises(PermanentError):
            await verdict_log.record(make_context(run_id, task), call, ALLOW, latency_ms=LATENCY_MS)

    async def test_a_verdict_row_cannot_be_rewritten_by_anyone(
        self,
        verdict_log: PostgresVerdictLog,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        await verdict_log.record(make_context(run_id, task), make_call(), DENY, latency_ms=1.0)
        with pytest.raises(asyncpg.RestrictViolationError):
            await conn.execute("UPDATE verdicts SET decision = 'allow'")


class TestExecutionRow(AuditTests):
    async def _approved(
        self,
        verdict_log: PostgresVerdictLog,
        evidence: PostgresEvidenceStore,
        run_id: RunId,
        task: TaskId,
    ) -> ToolExecution:
        fingerprint = tool_call_fingerprint(make_call())
        verdict = await verdict_log.record(
            make_context(run_id, task),
            make_call(),
            make_verdict(fingerprint=fingerprint),
            latency_ms=LATENCY_MS,
        )
        return ToolExecution(
            run_id=run_id,
            task_id=task,
            lease_version=1,
            step=0,
            fingerprint=fingerprint,
            verdict_id=verdict,
            evidence_id=await evidence.put(run_id, EVIDENCE_TEXT),
            granted=frozenset({Capability("network:dmz"), Capability("account:admin")}),
            # The reader recovers the executed call from the allow verdict (make_call).
            call=make_call(),
        )

    async def test_a_repeat_with_a_missing_verdict_cannot_replace_the_original(
        self,
        execution_log: PostgresExecutionLog,
        verdict_log: PostgresVerdictLog,
        evidence: PostgresEvidenceStore,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        execution = await self._approved(verdict_log, evidence, run_id, task)
        await execution_log.record(execution)
        before = await conn.fetchrow("SELECT *, xmin::text FROM tool_executions")
        repeat = execution.model_copy(update={"verdict_id": VerdictId("no-such")})
        await execution_log.record(repeat)
        assert await conn.fetchrow("SELECT *, xmin::text FROM tool_executions") == before

    async def test_a_forged_verdict_is_the_typed_not_found_and_not_evidence(
        self,
        execution_log: PostgresExecutionLog,
        verdict_log: PostgresVerdictLog,
        evidence: PostgresEvidenceStore,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        execution = await self._approved(verdict_log, evidence, run_id, task)
        forged = execution.model_copy(update={"verdict_id": VerdictId("no-such")})
        with pytest.raises(NotFoundError) as refused:
            await execution_log.record(forged)
        assert not isinstance(refused.value, EvidenceNotFoundError)

    async def test_grants_round_trip_for_the_trusted_reader(
        self,
        execution_log: PostgresExecutionLog,
        verdict_log: PostgresVerdictLog,
        evidence: PostgresEvidenceStore,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        execution = await self._approved(verdict_log, evidence, run_id, task)
        await execution_log.record(execution)
        assert await execution_log.for_attempt(task, 1) == (execution,)

    async def test_concurrent_records_of_one_step_leave_one_row(
        self,
        execution_log: PostgresExecutionLog,
        verdict_log: PostgresVerdictLog,
        evidence: PostgresEvidenceStore,
        conn: asyncpg.Connection,
        run_id: RunId,
        task: TaskId,
    ) -> None:
        execution = await self._approved(verdict_log, evidence, run_id, task)
        await asyncio.gather(*(execution_log.record(execution) for _ in range(CONCURRENT)))
        assert await conn.fetchval("SELECT count(*) FROM tool_executions") == 1
