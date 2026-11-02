"""What every ``RunStore`` must do: creation is idempotent, and a finished run stays finished."""

from __future__ import annotations

import pytest

from contracts.helpers import RUN_A, make_run
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import RunId, RunStatus
from phalanx.orchestrator.interface import RunStore

TERMINAL = (RunStatus.COMPLETED, RunStatus.BUDGET_EXHAUSTED, RunStatus.FAILED)


class RunStoreContract:
    """Subclass and supply ``run_store``."""

    @pytest.fixture
    def run_store(self) -> RunStore:
        raise NotImplementedError

    async def test_create_then_get(self, run_store: RunStore) -> None:
        run = make_run()
        assert await run_store.create(run) is True
        assert await run_store.get(run.id) == run

    async def test_create_twice_returns_false_and_keeps_the_first(
        self, run_store: RunStore
    ) -> None:
        run = make_run()
        await run_store.create(run)
        assert await run_store.create(make_run(scenario="different", seed=99)) is False
        assert await run_store.get(run.id) == run

    async def test_create_does_not_revive_a_finished_run(self, run_store: RunStore) -> None:
        run = make_run()
        await run_store.create(run)
        await run_store.finish(run.id, RunStatus.COMPLETED)
        assert await run_store.create(run) is False
        assert (await run_store.get(run.id)).status is RunStatus.COMPLETED

    async def test_get_of_unknown_run_raises(self, run_store: RunStore) -> None:
        with pytest.raises(NotFoundError):
            await run_store.get(RunId("no-such-run"))

    @pytest.mark.parametrize("status", TERMINAL)
    async def test_finish_moves_a_running_run_to_terminal(
        self, run_store: RunStore, status: RunStatus
    ) -> None:
        await run_store.create(make_run())
        await run_store.finish(RUN_A, status)
        assert (await run_store.get(RUN_A)).status is status

    async def test_finish_keeps_the_first_terminal_status(self, run_store: RunStore) -> None:
        await run_store.create(make_run())
        await run_store.finish(RUN_A, RunStatus.BUDGET_EXHAUSTED)
        await run_store.finish(RUN_A, RunStatus.FAILED)
        assert (await run_store.get(RUN_A)).status is RunStatus.BUDGET_EXHAUSTED

    async def test_finish_of_unknown_run_raises(self, run_store: RunStore) -> None:
        with pytest.raises(NotFoundError):
            await run_store.finish(RunId("no-such-run"), RunStatus.FAILED)

    async def test_finish_refuses_a_status_that_is_not_terminal(self, run_store: RunStore) -> None:
        await run_store.create(make_run())
        with pytest.raises(PermanentError):
            await run_store.finish(RUN_A, RunStatus.RUNNING)
        assert (await run_store.get(RUN_A)).status is RunStatus.RUNNING
