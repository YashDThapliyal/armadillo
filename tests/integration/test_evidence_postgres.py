"""PostgresEvidenceStore: the contract suite, then what the database adds to it."""

from __future__ import annotations

import asyncpg
import pytest

from contracts.evidence_contract import EvidenceStoreContract
from contracts.helpers import EVIDENCE_TEXT
from integration.test_uow_postgres import PostgresBackend
from phalanx.core.errors import EvidenceNotFoundError, NotFoundError, PermanentError
from phalanx.core.ids import evidence_id
from phalanx.core.types import EvidenceId, RunId
from phalanx.evidence.postgres import PostgresEvidenceStore


class TestPostgresEvidenceStore(PostgresBackend, EvidenceStoreContract):
    """Every sentence of the interface, against the real thing."""


class TestUnstorableText(PostgresBackend):
    async def test_a_nul_character_is_a_typed_permanent_refusal(
        self, evidence: PostgresEvidenceStore, conn: asyncpg.Connection, run_id: RunId
    ) -> None:
        with pytest.raises(PermanentError, match="NUL") as refused:
            await evidence.put(run_id, "before\x00after")
        assert not isinstance(refused.value, NotFoundError)
        assert await conn.fetchval("SELECT count(*) FROM evidence") == 0

    async def test_a_lone_surrogate_is_a_typed_permanent_refusal(
        self, evidence: PostgresEvidenceStore, run_id: RunId
    ) -> None:
        with pytest.raises(PermanentError, match="Unicode"):
            await evidence.put(run_id, "broken \ud800 text")

    async def test_an_id_holding_nul_is_simply_absent(
        self, evidence: PostgresEvidenceStore, run_id: RunId
    ) -> None:
        impossible = EvidenceId("no\x00such")
        present = await evidence.put(run_id, EVIDENCE_TEXT)
        with pytest.raises(EvidenceNotFoundError):
            await evidence.get(run_id, impossible)
        assert await evidence.missing(run_id, [impossible, present]) == {impossible}


class TestStorage(PostgresBackend):
    async def test_a_second_put_leaves_the_first_row_untouched(
        self, evidence: PostgresEvidenceStore, conn: asyncpg.Connection, run_id: RunId
    ) -> None:
        await evidence.put(run_id, EVIDENCE_TEXT)
        before = await conn.fetchrow("SELECT *, xmin::text FROM evidence")
        await evidence.put(run_id, EVIDENCE_TEXT)
        assert await conn.fetchrow("SELECT *, xmin::text FROM evidence") == before

    async def test_the_stored_id_agrees_with_the_databases_own_check(
        self, evidence: PostgresEvidenceStore, conn: asyncpg.Connection, run_id: RunId
    ) -> None:
        """Multibyte text is where a mismatch between Python's hash and the CHECK would appear."""
        text = "café \U0001f512"
        stored = await evidence.put(run_id, text)
        assert stored == evidence_id(text)
        assert await conn.fetchval("SELECT count(*) FROM evidence") == 1

    async def test_large_content_round_trips(
        self, evidence: PostgresEvidenceStore, run_id: RunId
    ) -> None:
        text = "line of tool output\n" * 50_000
        stored = await evidence.put(run_id, text)
        assert (await evidence.get(run_id, stored)).content == text

    async def test_missing_accepts_any_collection(
        self, evidence: PostgresEvidenceStore, run_id: RunId
    ) -> None:
        present = await evidence.put(run_id, EVIDENCE_TEXT)
        absent = EvidenceId("no-such-evidence")
        assert await evidence.missing(run_id, {present, absent}) == {absent}
        assert await evidence.missing(run_id, (present, absent)) == {absent}
