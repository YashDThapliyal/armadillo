"""The run store contract: the durable record that makes the orchestrator stateless."""

from __future__ import annotations

from typing import Protocol

from phalanx.core.types import Run, RunId, RunStatus


class RunStore(Protocol):
    """Run records. Everything needed to resume a run by ID lives behind this and the queue."""

    async def create(self, run: Run) -> bool:
        """Create a run, returning False if the ID already exists. Idempotent, so resume is safe."""
        ...

    async def get(self, run_id: RunId) -> Run:
        """Read a run. Raises ``NotFoundError`` if it does not exist."""
        ...

    async def finish(self, run_id: RunId, status: RunStatus) -> None:
        """Move a running run to a terminal status. A finished run is left unchanged."""
        ...
