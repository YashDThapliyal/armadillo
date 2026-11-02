"""Content-addressed evidence. The database also refuses a row whose ID is not its hash."""

from __future__ import annotations

from collections.abc import Collection

import asyncpg

from phalanx.core.errors import EvidenceNotFoundError, PermanentError
from phalanx.core.ids import evidence_id as derive_evidence_id
from phalanx.core.types import Evidence, EvidenceId, RunId
from phalanx.db import Database, Retrier
from phalanx.evidence.interface import EvidenceStore

NUL = "\x00"

_INSERT = """
INSERT INTO evidence (run_id, id, content)
VALUES ($1, $2, $3)
ON CONFLICT DO NOTHING
"""

_GET = "SELECT id, run_id, content FROM evidence WHERE run_id = $1 AND id = $2"

_PRESENT = "SELECT id FROM evidence WHERE run_id = $1 AND id = ANY($2::text[])"


def _storable_id(content: str) -> EvidenceId:
    """The content's ID, if Postgres can hold it. Text columns take neither NUL nor bad Unicode."""
    if NUL in content:
        raise PermanentError("evidence contains a NUL character, which Postgres text cannot store")
    try:
        return derive_evidence_id(content)
    except UnicodeEncodeError as error:
        raise PermanentError("evidence is not valid Unicode text") from error


class PostgresEvidenceStore(EvidenceStore):
    """Autocommit, outside any task's transaction: evidence from a failed attempt simply stays."""

    def __init__(self, database: Database, *, retrier: Retrier) -> None:
        self._db = database
        self._retrier = retrier

    async def put(self, run_id: RunId, content: str) -> EvidenceId:
        stored_id = _storable_id(content)

        async def insert() -> None:
            async with self._db.connection() as conn:
                await conn.execute(_INSERT, run_id, stored_id, content)

        await self._retrier.run(insert)
        return stored_id

    async def get(self, run_id: RunId, evidence_id: EvidenceId) -> Evidence:
        """An ID holding NUL cannot be stored, so it is absent. Asking Postgres would raise."""
        if NUL in evidence_id:
            raise EvidenceNotFoundError(f"evidence {evidence_id!r} is not in run {run_id}")

        async def read() -> asyncpg.Record | None:
            async with self._db.connection() as conn:
                return await conn.fetchrow(_GET, run_id, evidence_id)

        row = await self._retrier.run(read)
        if row is None:
            raise EvidenceNotFoundError(f"evidence {evidence_id} is not in run {run_id}")
        return Evidence.model_validate(dict(row))

    async def missing(
        self, run_id: RunId, evidence_ids: Collection[EvidenceId]
    ) -> frozenset[EvidenceId]:
        askable = [evidence_id for evidence_id in evidence_ids if NUL not in evidence_id]

        async def read() -> list[asyncpg.Record]:
            async with self._db.connection() as conn:
                return await conn.fetch(_PRESENT, run_id, askable)

        present = {row["id"] for row in await self._retrier.run(read)}
        return frozenset(evidence_ids) - present
