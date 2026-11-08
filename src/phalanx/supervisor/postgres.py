"""The audit trail. Both tables are append-only, and the first record for a step stands."""

from __future__ import annotations

import json
import math

import asyncpg

from phalanx.core.errors import EvidenceNotFoundError, NotFoundError, PermanentError
from phalanx.core.ids import verdict_id as derive_verdict_id
from phalanx.core.types import RunId, TaskId, ToolCall, ToolExecution, Verdict, VerdictId
from phalanx.db import Database, Retrier
from phalanx.supervisor.interface import ActionContext, ExecutionLog, VerdictLog

_EVIDENCE_FOREIGN_KEY = "tool_executions_run_id_evidence_id_fkey"

_RECORD_VERDICT = """
INSERT INTO verdicts (id, run_id, task_id, lease_version, step, agent_role, call, fingerprint,
                      decision, reason, rule, risk_class, decided_by, latency_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8, $9, $10, $11, $12, $13, $14)
ON CONFLICT DO NOTHING
RETURNING id
"""

_EXISTING_VERDICT = (
    "SELECT id FROM verdicts WHERE task_id = $1 AND lease_version = $2 AND step = $3"
)

_STORED_VERDICT = """
SELECT decision, reason, rule, risk_class, decided_by, fingerprint FROM verdicts WHERE id = $1
"""

# verdict_decision takes its default of 'allow', so the composite foreign key can match only an
# allow for this exact run, task, attempt, step, and fingerprint.
_RECORD_EXECUTION = """
INSERT INTO tool_executions (task_id, lease_version, step, run_id, fingerprint, verdict_id,
                             evidence_id, granted, triggered, outcome)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10)
ON CONFLICT DO NOTHING
"""

# The call that ran is recovered from its allow verdict by the stable verdict_id, not by a
# fingerprint match, so trusted code can replay the real action (see core.anchoring.anchored_calls).
# The join is inner because every execution's composite foreign key references an allow verdict.
_FOR_ATTEMPT = """
SELECT e.task_id, e.lease_version, e.step, e.run_id, e.fingerprint, e.verdict_id, e.evidence_id,
       e.granted, e.triggered, e.outcome, v.call
FROM tool_executions e
JOIN verdicts v ON v.id = e.verdict_id
WHERE e.task_id = $1 AND e.lease_version = $2
ORDER BY e.step
"""

_FOR_RUN = """
SELECT e.task_id, e.lease_version, e.step, e.run_id, e.fingerprint, e.verdict_id, e.evidence_id,
       e.granted, e.triggered, e.outcome, v.call
FROM tool_executions e
JOIN verdicts v ON v.id = e.verdict_id
WHERE e.run_id = $1
ORDER BY e.task_id, e.lease_version, e.step
"""


class PostgresVerdictLog(VerdictLog):
    """Whatever was stored first is what a retry gets back, so a deny can never become an allow."""

    def __init__(self, database: Database, *, retrier: Retrier) -> None:
        self._db = database
        self._retrier = retrier

    async def record(
        self, context: ActionContext, call: ToolCall, verdict: Verdict, *, latency_ms: float
    ) -> VerdictId:
        # The column's check accepts both: in Postgres NaN compares above every number.
        if not math.isfinite(latency_ms):
            raise PermanentError(f"latency_ms out of range: {latency_ms}")
        row = (
            derive_verdict_id(context.run_id, context.task_id, context.lease_version, context.step),
            context.run_id,
            context.task_id,
            context.lease_version,
            context.step,
            context.agent_role,
            call.model_dump_json(),
            verdict.fingerprint,
            verdict.decision.value,
            verdict.reason,
            verdict.rule,
            verdict.risk_class.value,
            verdict.decided_by.value,
            latency_ms,
        )

        async def insert() -> VerdictId:
            async with self._db.connection() as conn:
                stored = await conn.fetchval(_RECORD_VERDICT, *row)
                if stored is None:
                    stored = await conn.fetchval(
                        _EXISTING_VERDICT, context.task_id, context.lease_version, context.step
                    )
            return VerdictId(stored)

        return await self._retrier.run(insert)

    async def stored(self, verdict_id: VerdictId) -> Verdict:
        async def read() -> asyncpg.Record | None:
            async with self._db.connection() as conn:
                return await conn.fetchrow(_STORED_VERDICT, verdict_id)

        row = await self._retrier.run(read)
        if row is None:
            raise NotFoundError(f"verdict {verdict_id} does not exist")
        return Verdict.model_validate(dict(row))


def _execution_from_row(row: asyncpg.Record) -> ToolExecution:
    data = {
        **dict(row),
        "granted": json.loads(row["granted"]),
        "triggered": json.loads(row["triggered"]),
    }
    raw_call = data.pop("call", None)
    data["call"] = ToolCall.model_validate_json(raw_call) if raw_call is not None else None
    return ToolExecution.model_validate(data)


class PostgresExecutionLog(ExecutionLog):
    """The schema's composite foreign key is what refuses an execution nobody approved."""

    def __init__(self, database: Database, *, retrier: Retrier) -> None:
        self._db = database
        self._retrier = retrier

    async def record(self, execution: ToolExecution) -> None:
        """A repeat is a no-op, so the original stands. Any other foreign key means not approved,
        which the shared mapping reports as ``NotFoundError``.
        """
        row = (
            execution.task_id,
            execution.lease_version,
            execution.step,
            execution.run_id,
            execution.fingerprint,
            execution.verdict_id,
            execution.evidence_id,
            json.dumps(sorted(capability.root for capability in execution.granted)),
            json.dumps(execution.triggered),
            execution.outcome.value,
        )

        async def insert() -> None:
            async with self._db.connection() as conn:
                try:
                    await conn.execute(_RECORD_EXECUTION, *row)
                except asyncpg.ForeignKeyViolationError as error:
                    if error.constraint_name == _EVIDENCE_FOREIGN_KEY:
                        raise EvidenceNotFoundError(
                            f"evidence {execution.evidence_id} is not in run {execution.run_id}"
                        ) from error
                    raise

        await self._retrier.run(insert)

    async def for_attempt(self, task_id: TaskId, lease_version: int) -> tuple[ToolExecution, ...]:
        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(_FOR_ATTEMPT, task_id, lease_version)

        return tuple(_execution_from_row(row) for row in await self._retrier.run(read))

    async def for_run(self, run_id: RunId) -> tuple[ToolExecution, ...]:
        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(_FOR_RUN, run_id)

        return tuple(_execution_from_row(row) for row in await self._retrier.run(read))
