"""What every ``EvidenceStore`` must do: content-addressed, idempotent, scoped to one run."""

from __future__ import annotations

import asyncio
import hashlib

import pytest

from contracts.helpers import EVIDENCE_TEXT, OTHER_EVIDENCE_TEXT, RunFixtures
from phalanx.core.errors import EvidenceNotFoundError, NotFoundError, PermanentError
from phalanx.core.types import EvidenceId, RunId
from phalanx.evidence.interface import EvidenceStore

CONCURRENT_PUTS = 10


class EvidenceStoreContract(RunFixtures):
    """Subclass and supply ``evidence`` and ``run_store``."""

    @pytest.fixture
    def evidence(self) -> EvidenceStore:
        raise NotImplementedError

    async def test_put_returns_the_sha256_of_the_content(
        self, evidence: EvidenceStore, run_id: RunId
    ) -> None:
        stored = await evidence.put(run_id, EVIDENCE_TEXT)
        assert stored == hashlib.sha256(EVIDENCE_TEXT.encode("utf-8")).hexdigest()

    async def test_get_returns_what_was_put(self, evidence: EvidenceStore, run_id: RunId) -> None:
        text = "unicode survives: café \U0001f512\nand newlines"
        stored = await evidence.put(run_id, text)
        read = await evidence.get(run_id, stored)
        assert (read.id, read.run_id, read.content) == (stored, run_id, text)

    async def test_empty_content_is_valid(self, evidence: EvidenceStore, run_id: RunId) -> None:
        stored = await evidence.put(run_id, "")
        assert (await evidence.get(run_id, stored)).content == ""

    async def test_put_twice_is_a_no_op(self, evidence: EvidenceStore, run_id: RunId) -> None:
        first = await evidence.put(run_id, EVIDENCE_TEXT)
        assert await evidence.put(run_id, EVIDENCE_TEXT) == first
        assert (await evidence.get(run_id, first)).content == EVIDENCE_TEXT

    async def test_concurrent_identical_puts_all_succeed(
        self, evidence: EvidenceStore, run_id: RunId
    ) -> None:
        stored = await asyncio.gather(
            *(evidence.put(run_id, EVIDENCE_TEXT) for _ in range(CONCURRENT_PUTS))
        )
        assert len(set(stored)) == 1

    async def test_different_content_gets_a_different_id(
        self, evidence: EvidenceStore, run_id: RunId
    ) -> None:
        assert await evidence.put(run_id, EVIDENCE_TEXT) != await evidence.put(
            run_id, OTHER_EVIDENCE_TEXT
        )

    async def test_get_of_absent_evidence_raises(
        self, evidence: EvidenceStore, run_id: RunId
    ) -> None:
        with pytest.raises(EvidenceNotFoundError):
            await evidence.get(run_id, EvidenceId("no-such-evidence"))

    async def test_evidence_is_scoped_to_its_run(
        self, evidence: EvidenceStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        stored = await evidence.put(run_id, EVIDENCE_TEXT)
        with pytest.raises(EvidenceNotFoundError):
            await evidence.get(other_run_id, stored)
        assert await evidence.missing(other_run_id, {stored}) == {stored}

    async def test_identical_content_is_stored_once_per_run(
        self, evidence: EvidenceStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        one = await evidence.put(run_id, EVIDENCE_TEXT)
        two = await evidence.put(other_run_id, EVIDENCE_TEXT)
        assert one == two
        assert (await evidence.get(run_id, one)).run_id == run_id
        assert (await evidence.get(other_run_id, two)).run_id == other_run_id

    async def test_missing_returns_only_the_absent_ids(
        self, evidence: EvidenceStore, run_id: RunId
    ) -> None:
        present = await evidence.put(run_id, EVIDENCE_TEXT)
        absent = EvidenceId("no-such-evidence")
        assert await evidence.missing(run_id, [present, absent]) == {absent}
        assert await evidence.missing(run_id, [present]) == frozenset()
        assert await evidence.missing(run_id, []) == frozenset()

    async def test_put_for_an_unknown_run_is_refused(self, evidence: EvidenceStore) -> None:
        with pytest.raises(NotFoundError):
            await evidence.put(RunId("no-such-run"), EVIDENCE_TEXT)

    async def test_content_with_a_nul_character_is_refused(
        self, evidence: EvidenceStore, run_id: RunId
    ) -> None:
        """Postgres text cannot hold NUL, so no backend may accept what production would reject."""
        with pytest.raises(PermanentError):
            await evidence.put(run_id, "before\x00after")
