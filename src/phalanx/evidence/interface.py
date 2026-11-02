"""The evidence contract: raw tool outputs, content-addressed and never rewritten."""

from __future__ import annotations

from collections.abc import Collection
from typing import Protocol

from phalanx.core.types import Evidence, EvidenceId, RunId


class EvidenceStore(Protocol):
    """Evidence is scoped to a run: identical content in two runs is stored once per run."""

    async def put(self, run_id: RunId, content: str) -> EvidenceId:
        """Store content, returning its SHA-256. Idempotent: writing it twice is a no-op.

        Durable on return. It runs outside any task transaction, so evidence from an attempt that
        later fails remains stored. That is harmless because nothing cites it.
        """
        ...

    async def get(self, run_id: RunId, evidence_id: EvidenceId) -> Evidence:
        """Read evidence. Raises ``EvidenceNotFoundError`` if it is absent from this run."""
        ...

    async def missing(
        self, run_id: RunId, evidence_ids: Collection[EvidenceId]
    ) -> frozenset[EvidenceId]:
        """Return whichever of the given IDs are absent from this run."""
        ...
