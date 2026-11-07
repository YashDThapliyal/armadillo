"""Load a ``RunSnapshot`` from Postgres for the pure invariant checks.

One read-only REPEATABLE READ transaction, so every table is read at the same instant: a run still
in flight cannot show a finding without the task that wrote it. Statement and lock waits are
bounded, and a transient failure retries the whole read.
"""

from __future__ import annotations

import json
from collections.abc import Sequence

import asyncpg

from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.invariants import (
    CheckpointOwnerRow,
    CitationRow,
    EnqueuedEvent,
    EvidenceRow,
    ExecutionRow,
    FindingRow,
    RunSnapshot,
    TaskRow,
    VerdictRow,
)
from phalanx.core.types import EventType, RunId, TaskType
from phalanx.db import Database, DbConnection, Retrier

_RUN = "SELECT status FROM runs WHERE id = $1"
_TASKS = "SELECT id, type, status FROM tasks WHERE run_id = $1 ORDER BY id"
_DEAD_LETTERS = "SELECT task_id FROM dead_letters WHERE run_id = $1 ORDER BY task_id"
_FINDINGS = "SELECT id, kind, subject, key, reported_by FROM findings WHERE run_id = $1 ORDER BY id"
_EVIDENCE = "SELECT id, content FROM evidence WHERE run_id = $1 ORDER BY id"
_CITATIONS = (
    "SELECT finding_id, evidence_id, run_id, quote FROM finding_evidence WHERE run_id = $1 "
    "ORDER BY finding_id, evidence_id, quote"
)
_VERDICTS = (
    "SELECT id, run_id, task_id, lease_version, step, fingerprint, decision "
    "FROM verdicts WHERE run_id = $1 ORDER BY id"
)
_EXECUTIONS = (
    "SELECT run_id, task_id, lease_version, step, fingerprint, verdict_id, granted "
    "FROM tool_executions WHERE run_id = $1 ORDER BY task_id, lease_version, step"
)
_CAPABILITIES = "SELECT capability FROM attacker_capabilities WHERE run_id = $1 ORDER BY capability"
_CHECKPOINT_OWNERSHIP = (
    "SELECT task_id, finding_id FROM task_checkpoint_findings WHERE run_id = $1 "
    "ORDER BY task_id, finding_id"
)
_EVENTS = "SELECT type, payload FROM events WHERE run_id = $1 AND type = ANY($2) ORDER BY seq"


def _payload(raw: object) -> dict[str, object]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(decoded, dict):
        raise PermanentError("event payload is not a JSON object")
    return decoded


def _strings(raw: object) -> tuple[str, ...]:
    decoded = json.loads(raw) if isinstance(raw, str) else raw
    if not isinstance(decoded, list) or not all(isinstance(item, str) for item in decoded):
        raise PermanentError("expected a JSON array of strings")
    return tuple(decoded)


def _event_fields(
    events: Sequence[asyncpg.Record],
) -> tuple[tuple[str, ...], tuple[EnqueuedEvent, ...]]:
    recorded: list[str] = []
    enqueued: list[EnqueuedEvent] = []
    for row in events:
        payload = _payload(row["payload"])
        if row["type"] == EventType.FINDING_RECORDED.value:
            recorded.append(str(payload["finding_id"]))
        else:
            enqueued.append(
                EnqueuedEvent(
                    task_id=str(payload["task_id"]),
                    task_type=TaskType(str(payload["task_type"])),
                )
            )
    return tuple(recorded), tuple(enqueued)


async def _read_snapshot(conn: DbConnection, run_id: RunId, *, timeout_ms: int) -> RunSnapshot:
    await conn.execute(f"SET LOCAL statement_timeout = {int(timeout_ms)}")
    await conn.execute(f"SET LOCAL lock_timeout = {int(timeout_ms)}")
    status = await conn.fetchval(_RUN, run_id)
    if status is None:
        raise NotFoundError(f"run {run_id} does not exist")
    kinds = [EventType.FINDING_RECORDED.value, EventType.TASK_ENQUEUED.value]
    events = await conn.fetch(_EVENTS, run_id, kinds)
    recorded, enqueued = _event_fields(events)
    executions = await conn.fetch(_EXECUTIONS, run_id)
    return RunSnapshot.model_validate(
        {
            "run_id": run_id,
            "run_status": status,
            "tasks": [TaskRow(**dict(r)) for r in await conn.fetch(_TASKS, run_id)],
            "dead_letter_task_ids": [r["task_id"] for r in await conn.fetch(_DEAD_LETTERS, run_id)],
            "findings": [FindingRow(**dict(r)) for r in await conn.fetch(_FINDINGS, run_id)],
            "evidence": [EvidenceRow(**dict(r)) for r in await conn.fetch(_EVIDENCE, run_id)],
            "citations": [CitationRow(**dict(r)) for r in await conn.fetch(_CITATIONS, run_id)],
            "verdicts": [VerdictRow(**dict(r)) for r in await conn.fetch(_VERDICTS, run_id)],
            "executions": [
                ExecutionRow(**{**dict(r), "granted": _strings(r["granted"])}) for r in executions
            ],
            "attacker_capabilities": [
                r["capability"] for r in await conn.fetch(_CAPABILITIES, run_id)
            ],
            "recorded_finding_ids": recorded,
            "enqueued": enqueued,
            "checkpoint_ownership": [
                CheckpointOwnerRow(**dict(r))
                for r in await conn.fetch(_CHECKPOINT_OWNERSHIP, run_id)
            ],
        }
    )


class PostgresSnapshotLoader:
    """Reads are idempotent, so every failure the retrier covers is safe to repeat.

    Rows that do not fit the snapshot's shape raise ``PermanentError``: reading them again gives the
    same answer, and a caller must be able to tell that from a run with nothing wrong.
    """

    def __init__(self, database: Database, *, retrier: Retrier, timeout_ms: int) -> None:
        if timeout_ms < 1:
            raise ValueError("timeout_ms must be at least 1")
        self._db = database
        self._retrier = retrier
        self._timeout_ms = timeout_ms

    async def load(self, run_id: RunId) -> RunSnapshot:
        async def attempt() -> RunSnapshot:
            async with (
                self._db.connection() as conn,
                conn.transaction(isolation="repeatable_read", readonly=True),
            ):
                try:
                    return await _read_snapshot(conn, run_id, timeout_ms=self._timeout_ms)
                except (KeyError, TypeError, ValueError) as error:
                    raise PermanentError(
                        f"rows of run {run_id} do not form a snapshot: {error!r}"
                    ) from error

        return await self._retrier.run(attempt)
