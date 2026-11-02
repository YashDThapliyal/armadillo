"""PostgresRunStore: the contract suite, then the row the schema's checks constrain."""

from __future__ import annotations

import asyncio

import asyncpg
import pytest

from contracts.helpers import RUN_A, make_run
from contracts.run_store_contract import RunStoreContract
from integration.test_uow_postgres import PostgresBackend
from phalanx.core.errors import PermanentError
from phalanx.core.types import Run, RunStatus
from phalanx.orchestrator.postgres import PostgresRunStore

CONCURRENT = 10


class TestPostgresRunStore(PostgresBackend, RunStoreContract):
    """Every sentence of the interface, against the real thing."""


class TestRunRow(PostgresBackend):
    async def test_finish_sets_finished_at_once(
        self, run_store: PostgresRunStore, conn: asyncpg.Connection
    ) -> None:
        await run_store.create(make_run())
        assert await conn.fetchval("SELECT finished_at FROM runs") is None
        await run_store.finish(RUN_A, RunStatus.COMPLETED)
        first = await conn.fetchval("SELECT finished_at FROM runs")
        assert first is not None
        await run_store.finish(RUN_A, RunStatus.FAILED)
        assert await conn.fetchval("SELECT finished_at FROM runs") == first

    async def test_a_run_created_already_finished_satisfies_the_schema(
        self, run_store: PostgresRunStore
    ) -> None:
        run = make_run().model_copy(update={"status": RunStatus.FAILED})
        assert await run_store.create(run) is True
        assert await run_store.get(RUN_A) == run

    async def test_concurrent_creates_have_one_winner(self, run_store: PostgresRunStore) -> None:
        results = await asyncio.gather(*(run_store.create(make_run()) for _ in range(CONCURRENT)))
        assert sum(results) == 1

    async def test_concurrent_finishes_keep_exactly_one_status(
        self, run_store: PostgresRunStore
    ) -> None:
        await run_store.create(make_run())
        statuses = (RunStatus.COMPLETED, RunStatus.FAILED, RunStatus.BUDGET_EXHAUSTED)
        await asyncio.gather(*(run_store.finish(RUN_A, status) for status in statuses))
        assert (await run_store.get(RUN_A)).status in statuses

    async def test_budget_round_trips_through_numeric(self, run_store: PostgresRunStore) -> None:
        run = Run(id=RUN_A, scenario="acme", seed=-7, budget_usd=12.345678)
        await run_store.create(run)
        assert await run_store.get(RUN_A) == run

    async def test_a_budget_too_large_for_the_column_is_refused_typed(
        self, run_store: PostgresRunStore
    ) -> None:
        with pytest.raises(PermanentError):
            await run_store.create(Run(id=RUN_A, scenario="acme", seed=7, budget_usd=1e12))
