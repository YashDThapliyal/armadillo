"""The shared ledger contract against real Postgres, plus what only Postgres can show."""

import asyncio
import importlib.util
import sys
from collections.abc import AsyncIterator
from decimal import Decimal
from pathlib import Path
from types import ModuleType

import asyncpg
import pytest

from phalanx.core.errors import DatabaseUnavailableError
from phalanx.core.types import Reservation, RunId
from phalanx.llm.budget import PostgresBudgetLedger
from phalanx.llm.interface import BudgetLedger, Usage

from .conftest import COMMAND_TIMEOUT_S, CONNECT_TIMEOUT_S, connect

pytestmark = pytest.mark.integration

POOL_MAX_SIZE = 10
LATER_S = 3600.0
RUN = RunId("run-1")


def _load_contract_module() -> ModuleType:
    """Load by path: ``tests/unit`` is not a package, and the module must exist only once."""
    name = "phalanx_test_llm_budget_contract"
    path = Path(__file__).resolve().parents[1] / "unit" / "test_llm_budget.py"
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


_contract = _load_contract_module()


@pytest.fixture
async def pool(migrated_dsn: str) -> AsyncIterator[asyncpg.Pool]:
    created = await asyncpg.create_pool(
        migrated_dsn,
        min_size=1,
        max_size=POOL_MAX_SIZE,
        timeout=CONNECT_TIMEOUT_S,
        command_timeout=COMMAND_TIMEOUT_S,
    )
    try:
        yield created
    finally:
        await asyncio.wait_for(created.close(), CONNECT_TIMEOUT_S)


async def add_run(pool: asyncpg.Pool, run_id: RunId, *, budget_usd: float) -> None:
    await pool.execute(
        "INSERT INTO runs (id, scenario, seed, budget_usd) VALUES ($1, 'test', 1, $2)",
        str(run_id),
        Decimal(str(budget_usd)),
    )


class _PostgresHarness:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self._pool = pool
        self.ledger: BudgetLedger = PostgresBudgetLedger(pool, command_timeout_s=COMMAND_TIMEOUT_S)

    async def add_run(self, run_id: RunId, *, budget_usd: float) -> None:
        await add_run(self._pool, run_id, budget_usd=budget_usd)


class TestPostgresLedgerContract(_contract.BudgetLedgerContract):  # type: ignore[name-defined]
    @pytest.fixture
    async def harness(self, pool: asyncpg.Pool) -> _PostgresHarness:
        return _PostgresHarness(pool)


def reservation(res_id: str, amount: float) -> Reservation:
    return Reservation(
        id=res_id, run_id=RUN, amount_usd=amount, role="recon", provider="openai", model="m"
    )


@pytest.fixture
async def ledger(pool: asyncpg.Pool) -> PostgresBudgetLedger:
    await add_run(pool, RUN, budget_usd=5.0)
    return PostgresBudgetLedger(pool, command_timeout_s=COMMAND_TIMEOUT_S)


async def test_settling_records_tokens_and_cost_on_the_ledger_row(
    ledger: PostgresBudgetLedger, conn: asyncpg.Connection
) -> None:
    await ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)

    await ledger.settle("a", usage=Usage(input_tokens=10, output_tokens=20, cost_usd=0.25))

    row = await conn.fetchrow("SELECT * FROM budget_ledger WHERE id = 'a'")
    assert row is not None
    assert row["state"] == "settled"
    assert row["actual_usd"] == Decimal("0.25")
    assert row["amount_usd"] == Decimal(1)
    assert (row["input_tokens"], row["output_tokens"]) == (10, 20)
    assert row["settled_at"] is not None
    assert (row["role"], row["provider"], row["model"]) == ("recon", "openai", "m")


async def test_expiry_marks_the_row_and_a_later_settle_finishes_it(
    ledger: PostgresBudgetLedger, conn: asyncpg.Connection
) -> None:
    await ledger.reserve(reservation("a", 1.0), expires_in_s=0.0)
    await ledger.expire(RUN)

    expired = await conn.fetchrow("SELECT state, actual_usd FROM budget_ledger WHERE id = 'a'")
    assert expired is not None
    assert (expired["state"], expired["actual_usd"]) == ("expired", None)

    await ledger.settle("a", usage=Usage(cost_usd=0.25))

    settled = await conn.fetchrow("SELECT state, actual_usd FROM budget_ledger WHERE id = 'a'")
    assert settled is not None
    assert (settled["state"], settled["actual_usd"]) == ("settled", Decimal("0.25"))


async def test_run_totals_always_equal_the_ledger_rows_after_concurrent_work(
    ledger: PostgresBudgetLedger, conn: asyncpg.Connection
) -> None:
    async def work(index: int) -> None:
        res_id = f"w-{index}"
        await ledger.reserve(reservation(res_id, 0.01), expires_in_s=0.0 if index % 3 == 0 else 60)
        await ledger.expire(RUN)
        if index % 2 == 0:
            await ledger.settle(res_id, usage=Usage(cost_usd=0.005))

    await asyncio.gather(*(work(index) for index in range(100)))
    await ledger.expire(RUN)

    run = await conn.fetchrow("SELECT reserved_usd, spent_usd FROM runs WHERE id = $1", str(RUN))
    totals = await conn.fetchrow(
        """
        SELECT
            coalesce(sum(amount_usd) FILTER (WHERE state = 'reserved'), 0) AS reserved,
            coalesce(sum(actual_usd) FILTER (WHERE state = 'settled'), 0)
                + coalesce(sum(amount_usd) FILTER (WHERE state = 'expired'), 0) AS spent
        FROM budget_ledger WHERE run_id = $1
        """,
        str(RUN),
    )
    assert run is not None
    assert totals is not None
    assert run["reserved_usd"] == totals["reserved"]
    assert run["spent_usd"] == totals["spent"]


async def test_an_observer_on_its_own_connection_never_sees_more_than_the_budget(
    ledger: PostgresBudgetLedger, conn: asyncpg.Connection
) -> None:
    """Reads the numeric columns directly, so float conversion cannot hide an overshoot."""
    done = asyncio.Event()
    observed: list[Decimal] = []

    async def observe() -> None:
        while not done.is_set():
            total = await conn.fetchval(
                "SELECT spent_usd + reserved_usd FROM runs WHERE id = $1", str(RUN)
            )
            observed.append(total)

    async def spend(index: int) -> None:
        res_id = f"o-{index}"
        await ledger.reserve(reservation(res_id, 0.1), expires_in_s=LATER_S)
        await ledger.settle(res_id, usage=Usage(cost_usd=0.1))

    observer = asyncio.create_task(observe())
    results = await asyncio.gather(*(spend(index) for index in range(200)), return_exceptions=True)
    done.set()
    await observer

    assert len(observed) > 1
    assert max(observed) <= Decimal(5)
    assert sum(1 for result in results if result is None) == 50


async def test_killed_worker_stays_charged_when_another_process_expires_it(
    migrated_dsn: str, pool: asyncpg.Pool, ledger: PostgresBudgetLedger
) -> None:
    """The dying connection commits its reservation and is gone. A separate one expires it."""
    dying = await connect(migrated_dsn)
    async with dying.transaction():
        await dying.execute(
            "INSERT INTO budget_ledger (id, run_id, amount_usd, expires_at) "
            "VALUES ('dead', $1, 1.5, now())",
            str(RUN),
        )
        await dying.execute(
            "UPDATE runs SET reserved_usd = reserved_usd + 1.5 WHERE id = $1", str(RUN)
        )
    dying.terminate()

    assert (await ledger.snapshot(RUN)).reserved_usd == 1.5
    assert await ledger.expire(RUN) == 1

    snapshot = await ledger.snapshot(RUN)
    assert (snapshot.reserved_usd, snapshot.spent_usd) == (0.0, 1.5)


async def test_a_call_that_exceeds_its_deadline_is_a_typed_error_and_changes_nothing(
    pool: asyncpg.Pool, ledger: PostgresBudgetLedger, conn: asyncpg.Connection
) -> None:
    await ledger.reserve(reservation("a", 1.0), expires_in_s=LATER_S)
    impatient = PostgresBudgetLedger(pool, command_timeout_s=0.05)

    async with conn.transaction():
        await conn.execute("SELECT 1 FROM budget_ledger WHERE id = 'a' FOR UPDATE")
        with pytest.raises(DatabaseUnavailableError):
            await impatient.settle("a", usage=Usage(cost_usd=0.5))

    await ledger.settle("a", usage=Usage(cost_usd=0.25))
    assert (await ledger.snapshot(RUN)).spent_usd == 0.25


async def test_closed_pool_is_a_typed_transient_error(migrated_dsn: str) -> None:
    closing = await asyncpg.create_pool(migrated_dsn, min_size=1, max_size=1, timeout=5.0)
    await asyncio.wait_for(closing.close(), CONNECT_TIMEOUT_S)
    closed = PostgresBudgetLedger(closing, command_timeout_s=1.0)

    with pytest.raises(DatabaseUnavailableError):
        await closed.snapshot(RUN)
