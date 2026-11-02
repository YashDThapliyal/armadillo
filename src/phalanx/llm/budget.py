"""Run budgets: in memory for tests and scripted runs, in Postgres for real ones.

Money is ``Decimal`` in here, kept in the microdollars the schema stores. Amounts round up on the
way in, because a cheap model's call can cost less than one microdollar and rounding it down would
under-count. ``BudgetLedger`` in ``llm/interface.py`` states the guarantees.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, replace
from decimal import ROUND_CEILING, Decimal
from typing import Any, Literal

import asyncpg

from phalanx.core.errors import (
    BudgetExhaustedError,
    DatabaseUnavailableError,
    NotFoundError,
    SerializationConflictError,
)
from phalanx.core.types import BudgetSnapshot, Reservation, RunId
from phalanx.llm.interface import Usage

MICRODOLLAR = Decimal("0.000001")
LARGEST_LEDGER_USD = Decimal("99999999.999999")  # numeric(14, 6) in the schema

_SERIALIZATION_ERRORS = (asyncpg.SerializationError, asyncpg.DeadlockDetectedError)
_UNAVAILABLE_ERRORS = (
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,  # raised when a connection is dropped mid-protocol
    asyncpg.InsufficientResourcesError,
    asyncpg.OperatorInterventionError,
    OSError,
    TimeoutError,
)


class BudgetHeldError(BudgetExhaustedError):
    """Refused only because other calls hold the money: this request fits what is left unspent.

    Those calls settle, or expire and stay charged, so this cannot last. A plain
    ``BudgetExhaustedError`` is the final answer: spent plus this request is over the budget even
    with nothing else reserved. A ``BudgetLedger`` that cannot tell them apart raises the plain one.
    """


def to_ledger_usd(amount: float | Decimal) -> Decimal:
    """Round up to the microdollars the ledger stores. Floats convert by their shortest repr."""
    value = amount if isinstance(amount, Decimal) else Decimal(str(amount))
    if value > LARGEST_LEDGER_USD:
        raise ValueError("amount is larger than the ledger can store")
    return value.quantize(MICRODOLLAR, rounding=ROUND_CEILING)


def _checked_reserve_amount(reservation: Reservation, expires_in_s: float) -> Decimal:
    if expires_in_s < 0:
        raise ValueError("expires_in_s must not be negative")
    if Decimal(str(reservation.amount_usd)) > LARGEST_LEDGER_USD:
        raise BudgetExhaustedError(
            f"reservation {reservation.id} is larger than any budget the ledger can hold"
        )
    return to_ledger_usd(reservation.amount_usd)


def _refusal(reservation: Reservation, *, fits_unspent: bool) -> BudgetExhaustedError:
    """``fits_unspent``: the request would fit if nothing else were reserved."""
    kind = BudgetHeldError if fits_unspent else BudgetExhaustedError
    return kind(
        f"run {reservation.run_id} cannot cover ${reservation.amount_usd} "
        f"for reservation {reservation.id}"
    )


def _other_run(reservation: Reservation, owner: str) -> ValueError:
    return ValueError(f"reservation {reservation.id} already belongs to run {owner}")


@dataclass(frozen=True)
class _MemoryRun:
    budget: Decimal
    reserved: Decimal = Decimal(0)
    spent: Decimal = Decimal(0)


@dataclass(frozen=True)
class _MemoryEntry:
    run_id: str
    amount: Decimal
    expires_at: float
    state: Literal["reserved", "settled", "expired"] = "reserved"


class MemoryBudgetLedger:
    """A ``BudgetLedger`` in one process. Each method runs without awaiting, so each is atomic."""

    def __init__(self, *, clock: Callable[[], float]) -> None:
        self._clock = clock
        self._runs: dict[str, _MemoryRun] = {}
        self._entries: dict[str, _MemoryEntry] = {}

    def add_run(self, run_id: RunId, *, budget_usd: float) -> None:
        self._runs[str(run_id)] = _MemoryRun(budget=to_ledger_usd(budget_usd))

    async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
        amount = _checked_reserve_amount(reservation, expires_in_s)
        run_id = str(reservation.run_id)
        existing = self._entries.get(reservation.id)
        if existing is not None:
            if existing.run_id != run_id:
                raise _other_run(reservation, existing.run_id)
            return
        run = self._run(run_id)
        if run.budget - run.spent - run.reserved < amount:
            raise _refusal(reservation, fits_unspent=run.budget - run.spent >= amount)
        self._runs[run_id] = replace(run, reserved=run.reserved + amount)
        self._entries[reservation.id] = _MemoryEntry(
            run_id=run_id, amount=amount, expires_at=self._clock() + expires_in_s
        )

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        entry = self._entries.get(reservation_id)
        if entry is None:
            raise NotFoundError(f"no reservation {reservation_id}")
        if entry.state == "settled":
            return
        run = self._run(entry.run_id)
        actual = to_ledger_usd(usage.cost_usd)
        was_reserved = entry.state == "reserved"
        self._runs[entry.run_id] = replace(
            run,
            reserved=run.reserved - entry.amount if was_reserved else run.reserved,
            spent=run.spent + actual if was_reserved else run.spent + actual - entry.amount,
        )
        self._entries[reservation_id] = replace(entry, state="settled")

    async def expire(self, run_id: RunId) -> int:
        now = self._clock()
        due = [
            (key, entry)
            for key, entry in self._entries.items()
            if entry.run_id == str(run_id) and entry.state == "reserved" and entry.expires_at <= now
        ]
        for key, entry in due:
            run = self._run(entry.run_id)
            self._runs[entry.run_id] = replace(
                run, reserved=run.reserved - entry.amount, spent=run.spent + entry.amount
            )
            self._entries[key] = replace(entry, state="expired")
        return len(due)

    async def snapshot(self, run_id: RunId) -> BudgetSnapshot:
        run = self._run(str(run_id))
        return BudgetSnapshot(
            budget_usd=float(run.budget),
            reserved_usd=float(run.reserved),
            spent_usd=float(run.spent),
        )

    def _run(self, run_id: str) -> _MemoryRun:
        run = self._runs.get(run_id)
        if run is None:
            raise NotFoundError(f"no run {run_id}")
        return run


_INSERT_ENTRY = """
    INSERT INTO budget_ledger (id, run_id, role, provider, model, amount_usd, expires_at)
    VALUES ($1, $2, $3, $4, $5, $6, now() + $7 * interval '1 second')
    ON CONFLICT (id) DO NOTHING
    RETURNING id
"""
_ENTRY_OWNER = "SELECT run_id FROM budget_ledger WHERE id = $1"
# Under READ COMMITTED a blocked UPDATE re-checks its WHERE against the row it waited for, so
# concurrent reservations are decided one at a time against the true remainder.
_RESERVE_ON_RUN = """
    UPDATE runs SET reserved_usd = reserved_usd + $2
    WHERE id = $1 AND budget_usd - spent_usd - reserved_usd >= $2
    RETURNING id
"""
_FITS_UNSPENT = "SELECT budget_usd - spent_usd >= $2 FROM runs WHERE id = $1"
_LOCK_ENTRY = "SELECT run_id, amount_usd, state FROM budget_ledger WHERE id = $1 FOR UPDATE"
_SETTLE_RESERVED_ON_RUN = """
    UPDATE runs SET reserved_usd = reserved_usd - $2, spent_usd = spent_usd + $3 WHERE id = $1
"""
_CORRECT_EXPIRED_ON_RUN = "UPDATE runs SET spent_usd = spent_usd + $3 - $2 WHERE id = $1"
_SETTLE_ENTRY = """
    UPDATE budget_ledger
    SET state = 'settled', actual_usd = $2, input_tokens = $3, output_tokens = $4,
        settled_at = now()
    WHERE id = $1
"""
# SKIP LOCKED: a locked row is being settled or expired by someone else, who will finish it.
_EXPIRE_DUE = """
    WITH due AS (
        SELECT id, amount_usd FROM budget_ledger
        WHERE run_id = $1 AND state = 'reserved' AND expires_at <= now()
        ORDER BY id
        FOR UPDATE SKIP LOCKED
    ), marked AS (
        UPDATE budget_ledger AS entry SET state = 'expired'
        FROM due WHERE entry.id = due.id
        RETURNING due.amount_usd
    ), total AS (
        SELECT count(*) AS how_many, coalesce(sum(amount_usd), 0) AS amount FROM marked
    ), moved AS (
        UPDATE runs SET
            reserved_usd = reserved_usd - total.amount,
            spent_usd = spent_usd + total.amount
        FROM total
        WHERE runs.id = $1 AND total.how_many > 0
    )
    SELECT how_many FROM total
"""
_SNAPSHOT = "SELECT budget_usd, reserved_usd, spent_usd FROM runs WHERE id = $1"


class PostgresBudgetLedger:
    """A ``BudgetLedger`` over the ``runs`` and ``budget_ledger`` tables.

    Raises ``DatabaseUnavailableError`` or ``SerializationConflictError``, both safe to retry
    because every operation is idempotent. A retry after an unknown commit finds its work done.
    """

    def __init__(self, pool: asyncpg.Pool[Any], *, command_timeout_s: float) -> None:
        if command_timeout_s <= 0:
            raise ValueError("command_timeout_s must be positive")
        self._pool = pool
        self._command_timeout_s = command_timeout_s

    async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
        amount = _checked_reserve_amount(reservation, expires_in_s)
        run_id = str(reservation.run_id)
        async with self._transaction() as conn:
            try:
                inserted = await conn.fetchval(
                    _INSERT_ENTRY,
                    reservation.id,
                    run_id,
                    reservation.role,
                    reservation.provider,
                    reservation.model,
                    amount,
                    expires_in_s,
                )
            except asyncpg.ForeignKeyViolationError as exc:
                raise NotFoundError(f"no run {run_id}") from exc
            if inserted is None:
                owner = await conn.fetchval(_ENTRY_OWNER, reservation.id)
                if owner != run_id:
                    raise _other_run(reservation, str(owner))
                return
            # Raising rolls back the ledger row inserted above.
            if await conn.fetchval(_RESERVE_ON_RUN, run_id, amount) is None:
                fits_unspent = bool(await conn.fetchval(_FITS_UNSPENT, run_id, amount))
                raise _refusal(reservation, fits_unspent=fits_unspent)

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        actual = to_ledger_usd(usage.cost_usd)
        async with self._transaction() as conn:
            entry = await conn.fetchrow(_LOCK_ENTRY, reservation_id)
            if entry is None:
                raise NotFoundError(f"no reservation {reservation_id}")
            if entry["state"] == "settled":
                return
            was_reserved = entry["state"] == "reserved"
            on_run = _SETTLE_RESERVED_ON_RUN if was_reserved else _CORRECT_EXPIRED_ON_RUN
            await conn.execute(on_run, entry["run_id"], entry["amount_usd"], actual)
            await conn.execute(
                _SETTLE_ENTRY, reservation_id, actual, usage.input_tokens, usage.output_tokens
            )

    async def expire(self, run_id: RunId) -> int:
        async with self._transaction() as conn:
            how_many = await conn.fetchval(_EXPIRE_DUE, str(run_id))
        return int(how_many)

    async def snapshot(self, run_id: RunId) -> BudgetSnapshot:
        async with self._transaction() as conn:
            row = await conn.fetchrow(_SNAPSHOT, str(run_id))
        if row is None:
            raise NotFoundError(f"no run {run_id}")
        return BudgetSnapshot(
            budget_usd=float(row["budget_usd"]),
            reserved_usd=float(row["reserved_usd"]),
            spent_usd=float(row["spent_usd"]),
        )

    @asynccontextmanager
    async def _transaction(self) -> AsyncIterator[Any]:
        """One transaction, with one deadline across acquiring, every statement, and the commit."""
        try:
            async with (
                asyncio.timeout(self._command_timeout_s),
                self._pool.acquire() as conn,
                conn.transaction(),
            ):
                yield conn
        except _SERIALIZATION_ERRORS as exc:
            raise SerializationConflictError(type(exc).__name__) from exc
        except _UNAVAILABLE_ERRORS as exc:
            raise DatabaseUnavailableError(type(exc).__name__) from exc
