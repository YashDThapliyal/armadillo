"""The budget meter a viewer reads: every change logged, including a return to an earlier value."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest

from integration.test_api_support import database, event_log, retrier
from phalanx.core.types import BudgetSnapshot, EventCursor, EventType, RunId
from phalanx.db import Database
from phalanx.events.postgres import PostgresEventLog
from phalanx.graph.postgres import PostgresGraphStore
from phalanx.orchestrator.orchestrator import Orchestrator, OrchestratorConfig, OrchestratorStores
from phalanx.orchestrator.postgres import PostgresRunFacts, PostgresRunStore
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.sim.loader import load_scenario

pytestmark = pytest.mark.integration

RUN = RunId("run-meter")
SCENARIO = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
BUDGET_USD = 5.0
LOG_PAGE = 1000
FAST_POLL_S = 0.001
COMMAND_TIMEOUT_S = 30.0


def _meter(reserved: float) -> BudgetSnapshot:
    return BudgetSnapshot(budget_usd=BUDGET_USD, reserved_usd=reserved, spent_usd=0.0)


class _ScriptEndedError(Exception):
    """Ends ``supervise`` once the script has been read: nothing else stops it polling."""


class _ScriptedLedger:
    """Hands out chosen snapshots, one per poll: the values a real ledger moves through."""

    def __init__(self, snapshots: Sequence[BudgetSnapshot]) -> None:
        self._left = tuple(snapshots)

    async def expire(self, _: RunId) -> int:
        return 0

    async def snapshot(self, _: RunId) -> BudgetSnapshot:
        if not self._left:
            raise _ScriptEndedError
        head, *rest = self._left
        self._left = tuple(rest)
        return head


@dataclass(frozen=True)
class MeterRig:
    db: Database
    log: PostgresEventLog

    def orchestrator(self, snapshots: Sequence[BudgetSnapshot]) -> Orchestrator:
        ledger: Any = _ScriptedLedger(snapshots)
        stores = OrchestratorStores(
            runs=PostgresRunStore(self.db, retrier=retrier()),
            queue=PostgresTaskQueue(self.db, retrier=retrier(), max_burials_per_claim=8),
            graph=PostgresGraphStore(self.db, retrier=retrier()),
            events=self.log,
            ledger=ledger,
            facts=PostgresRunFacts(self.db, retrier=retrier()),
        )
        config = OrchestratorConfig(poll_interval_s=FAST_POLL_S, max_task_attempts=2)
        return Orchestrator(load_scenario(SCENARIO), stores, config, sleep=asyncio.sleep)

    async def supervise_through(self, orchestrator: Orchestrator) -> None:
        with pytest.raises(_ScriptEndedError):
            await orchestrator.supervise(RUN)

    async def reserved_logged(self) -> list[float]:
        events = await self.log.read_after(RUN, EventCursor(), limit=LOG_PAGE)
        return [e.payload["reserved_usd"] for e in events if e.type is EventType.BUDGET_UPDATED]


@pytest.fixture
async def meter(migrated_dsn: str) -> AsyncIterator[MeterRig]:
    async with database(migrated_dsn) as db:
        rig = MeterRig(db=db, log=event_log(db))
        await rig.orchestrator(()).seed_run(RUN, seed=7, budget_usd=BUDGET_USD)
        yield rig


async def test_a_return_to_an_earlier_value_is_logged(meter: MeterRig) -> None:
    script = [_meter(0.0), _meter(0.25), _meter(0.0), _meter(0.25), _meter(0.0)]
    await meter.supervise_through(meter.orchestrator(script))
    assert await meter.reserved_logged() == [0.0, 0.25, 0.0, 0.25, 0.0]


async def test_unchanged_polls_stay_quiet(meter: MeterRig) -> None:
    script = [_meter(0.0)] * 5 + [_meter(0.25)] * 5 + [_meter(0.0)] * 5
    await meter.supervise_through(meter.orchestrator(script))
    assert await meter.reserved_logged() == [0.0, 0.25, 0.0]


async def test_a_new_instance_picks_up_where_the_log_stands(meter: MeterRig) -> None:
    await meter.supervise_through(meter.orchestrator([_meter(0.0), _meter(0.25), _meter(0.0)]))
    await meter.supervise_through(meter.orchestrator([_meter(0.0), _meter(0.0)]))
    assert await meter.reserved_logged() == [0.0, 0.25, 0.0]
    await meter.supervise_through(meter.orchestrator([_meter(0.25)]))
    assert await meter.reserved_logged() == [0.0, 0.25, 0.0, 0.25]


async def test_instances_polling_together_log_a_change_once(meter: MeterRig) -> None:
    together = [meter.orchestrator([_meter(0.5)] * 20) for _ in range(4)]
    await asyncio.gather(*(meter.supervise_through(instance) for instance in together))
    assert await meter.reserved_logged() == [0.5]
