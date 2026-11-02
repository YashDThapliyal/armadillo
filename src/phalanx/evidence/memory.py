"""An in-memory ``EvidenceStore``: content-addressed, with identical content stored once per run."""

from __future__ import annotations

from collections.abc import Collection

from phalanx.core.errors import EvidenceNotFoundError, PermanentError
from phalanx.core.ids import evidence_id as derive_evidence_id
from phalanx.core.types import Evidence, EvidenceId, RunId
from phalanx.evidence.interface import EvidenceStore
from phalanx.uow.memory import MemoryState, require_run

NUL = "\x00"


class MemoryEvidenceStore(EvidenceStore):
    """Writes outside any task's commit, so evidence from a failed attempt simply stays."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def put(self, run_id: RunId, content: str) -> EvidenceId:
        if NUL in content:
            raise PermanentError("evidence contains a NUL character, which Postgres cannot store")
        stored_id = derive_evidence_id(content)
        async with self._state.transaction():
            require_run(self._state, run_id)
            self._state.evidence.setdefault(
                (run_id, stored_id), Evidence(id=stored_id, run_id=run_id, content=content)
            )
        return stored_id

    async def get(self, run_id: RunId, evidence_id: EvidenceId) -> Evidence:
        async with self._state.transaction():
            stored = self._state.evidence.get((run_id, evidence_id))
            if stored is None:
                raise EvidenceNotFoundError(f"evidence {evidence_id} is not in run {run_id}")
            return stored

    async def missing(
        self, run_id: RunId, evidence_ids: Collection[EvidenceId]
    ) -> frozenset[EvidenceId]:
        async with self._state.transaction():
            return frozenset(e for e in evidence_ids if (run_id, e) not in self._state.evidence)
