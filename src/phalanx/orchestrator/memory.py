"""An in-memory ``RunStore``: creation is idempotent, and a finished run stays finished."""

from __future__ import annotations

from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import Run, RunId, RunStatus
from phalanx.orchestrator.interface import RunStore
from phalanx.uow.memory import MemoryState


class MemoryRunStore(RunStore):
    """Run records over the shared state, which every other table's foreign key points at."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def create(self, run: Run) -> bool:
        async with self._state.transaction():
            if run.id in self._state.runs:
                return False
            self._state.runs[run.id] = run
            return True

    async def get(self, run_id: RunId) -> Run:
        async with self._state.transaction():
            return self._existing(run_id)

    async def finish(self, run_id: RunId, status: RunStatus) -> None:
        if status is RunStatus.RUNNING:
            raise PermanentError("finish needs a terminal status, not running")
        async with self._state.transaction():
            run = self._existing(run_id)
            if run.status is RunStatus.RUNNING:
                self._state.runs[run_id] = run.model_copy(update={"status": status})

    def _existing(self, run_id: RunId) -> Run:
        run = self._state.runs.get(run_id)
        if run is None:
            raise NotFoundError(f"run {run_id} does not exist")
        return run
