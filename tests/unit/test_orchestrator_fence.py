"""A budget stop's fence must not outlive its own leases, however slow the store gets."""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest
from test_orchestrator import (
    BUDGET_USD,
    LEASE_S,
    MAX_ATTEMPTS,
    POLL_INTERVAL_S,
    RUN,
    SCENARIO_PATH,
    SEED,
    WORKER,
    Polls,
    World,
)

from phalanx.agents.roles import recon_draft
from phalanx.core.errors import LeaseLostError
from phalanx.core.types import ClaimedTask, RunId, RunStatus, TaskStatus, WorkerId
from phalanx.orchestrator.orchestrator import (
    DEFAULT_FENCE_LEASE_S,
    Orchestrator,
    OrchestratorConfig,
    OrchestratorStores,
)
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.uow.interface import TaskCommit

OVER_THE_LEASE_S = DEFAULT_FENCE_LEASE_S + 1.0
ATTEMPTS = 3
EXTRA_ZONES = ("second", "third")
SLOW_POLLS = 3
SHORT_LEASE_S = 0.2
DEADLINE_S = 5.0
EIGHT_SECONDS = 8.0


class SlowClaims(MemoryTaskQueue):
    """Each claim lands only after the store's clock has moved on by the next delay."""

    def __init__(self, world: World, *delays: float, every: float = 0.0) -> None:
        super().__init__(world.state)
        self._world = world
        self._delays = list(delays)
        self.every = every

    async def claim(
        self, run_id: RunId, worker_id: WorkerId, *, lease_duration_s: float
    ) -> ClaimedTask | None:
        self._world.clock.advance(self._delays.pop(0) if self._delays else self.every)
        return await super().claim(run_id, worker_id, lease_duration_s=lease_duration_s)


class HangsAfterOneClaim(MemoryTaskQueue):
    claims_left = 1

    async def claim(
        self, run_id: RunId, worker_id: WorkerId, *, lease_duration_s: float
    ) -> ClaimedTask | None:
        if self.claims_left == 0:
            await asyncio.Event().wait()
        self.claims_left -= 1
        return await super().claim(run_id, worker_id, lease_duration_s=lease_duration_s)


@pytest.fixture
def world() -> World:
    return World(load_scenario(SCENARIO_PATH))


def fence_config(lease_s: float = DEFAULT_FENCE_LEASE_S) -> OrchestratorConfig:
    return OrchestratorConfig(
        poll_interval_s=POLL_INTERVAL_S, max_task_attempts=ATTEMPTS, fence_lease_s=lease_s
    )


def over_queue(world: World, queue: MemoryTaskQueue) -> OrchestratorStores:
    return replace(world.stores, queue=queue)


async def seeded_with_three_tasks(orchestrator: Orchestrator, world: World) -> None:
    await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
    for zone in EXTRA_ZONES:
        await world.queue.enqueue(recon_draft(RUN, zone), max_attempts=ATTEMPTS)


async def test_a_sweep_slower_than_its_leases_costs_no_task_anything(world: World) -> None:
    """The reproduction: 31 seconds per claim on a 30 second lease buried an untouched task."""
    queue = SlowClaims(world, every=OVER_THE_LEASE_S)

    polls = Polls()
    orchestrator = world.orchestrator(polls, config=fence_config(), stores=over_queue(world, queue))
    await seeded_with_three_tasks(orchestrator, world)
    await world.spend(BUDGET_USD)()

    assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

    assert await world.queue.dead_letters(RUN) == ()
    tasks = tuple(world.state.tasks.values())
    assert [task.status for task in tasks] == [TaskStatus.PENDING] * len(tasks)
    assert [task.attempts for task in tasks] == [0] * len(tasks), "a fence costs no attempt"
    assert all(task.lease_version >= 1 for task in tasks), "and every one was fenced"
    assert polls.count >= SLOW_POLLS, "each slow sweep gave up and left it to the next poll"


async def test_a_sweep_too_short_for_the_queue_doubles_until_it_fits(world: World) -> None:
    """Three tasks at 8 seconds each: a 30 second lease fences two and never the third."""
    queue = SlowClaims(world, every=EIGHT_SECONDS)
    polls = Polls()
    orchestrator = world.orchestrator(polls, config=fence_config(), stores=over_queue(world, queue))
    await seeded_with_three_tasks(orchestrator, world)
    await world.spend(BUDGET_USD)()

    assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

    assert polls.count >= 1, "the first sweep failed and the second, with twice the lease, fit"
    assert await world.queue.dead_letters(RUN) == ()
    tasks = tuple(world.state.tasks.values())
    assert [task.status for task in tasks] == [TaskStatus.PENDING] * len(tasks)
    assert [task.attempts for task in tasks] == [0] * len(tasks)
    assert all(task.lease_version >= 1 for task in tasks)


async def test_the_doubling_stops_at_the_cap(world: World) -> None:
    queue = SlowClaims(world, every=OVER_THE_LEASE_S * 100)
    config = replace(fence_config(), fence_lease_cap_s=DEFAULT_FENCE_LEASE_S * 4)
    orchestrator = world.orchestrator(config=config, stores=over_queue(world, queue))
    await seeded_with_three_tasks(orchestrator, world)

    for _ in range(5):
        assert await orchestrator._fence_earlier_holders(RUN) is False

    assert orchestrator._fence_lease_s == DEFAULT_FENCE_LEASE_S * 4


async def test_a_quiet_holder_is_still_shut_out_once_the_store_recovers(world: World) -> None:
    queue = SlowClaims(world, OVER_THE_LEASE_S, OVER_THE_LEASE_S)
    orchestrator = world.orchestrator(
        Polls(), config=fence_config(), stores=over_queue(world, queue)
    )
    await seeded_with_three_tasks(orchestrator, world)
    paused = await world.claim()
    world.clock.advance(LEASE_S)
    await world.spend(BUDGET_USD)()

    assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

    assert await world.queue.dead_letters(RUN) == ()
    with pytest.raises(LeaseLostError):
        await world.uow.commit(TaskCommit(lease=paused.lease), max_attempts=MAX_ATTEMPTS)
    assert (await world.queue.get(paused.task.id)).attempts == paused.task.attempts


async def test_no_claim_starts_once_half_the_lease_has_gone(world: World) -> None:
    half = DEFAULT_FENCE_LEASE_S / 2
    queue = SlowClaims(world, 0.0, half)
    orchestrator = world.orchestrator(config=fence_config(), stores=over_queue(world, queue))
    await seeded_with_three_tasks(orchestrator, world)

    assert await orchestrator._fence_earlier_holders(RUN) is False

    tasks = tuple(world.state.tasks.values())
    assert sum(task.lease_version for task in tasks) == 2, "the third claim never started"
    assert [task.attempts for task in tasks] == [0] * len(tasks)


async def test_a_claim_that_hangs_is_cut_off_and_what_is_held_goes_back(world: World) -> None:
    queue = HangsAfterOneClaim(world.state)
    orchestrator = world.orchestrator(
        config=fence_config(SHORT_LEASE_S), stores=over_queue(world, queue)
    )
    await seeded_with_three_tasks(orchestrator, world)

    async with asyncio.timeout(DEADLINE_S):
        assert await orchestrator._fence_earlier_holders(RUN) is False

    tasks = tuple(world.state.tasks.values())
    assert [task.status for task in tasks] == [TaskStatus.PENDING] * len(tasks)
    assert [task.attempts for task in tasks] == [0] * len(tasks)


async def test_a_task_claimed_twice_does_not_hide_another_holder(world: World) -> None:
    """Counted twice, one reclaimed task would cancel out a real lease in ``leased - held``."""
    # The clock passes the check before the second claim, then the lease expires under that claim.
    queue = SlowClaims(world, 0.0, OVER_THE_LEASE_S, 0.0)
    orchestrator = world.orchestrator(config=fence_config(), stores=over_queue(world, queue))
    await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
    await world.queue.enqueue(recon_draft(RUN, EXTRA_ZONES[0]), max_attempts=ATTEMPTS)
    first, second = tuple(world.state.tasks)
    other_holder = await world.queue.claim(RUN, WORKER, lease_duration_s=LEASE_S * 10)
    assert other_holder is not None
    assert other_holder.task.id == first

    assert await orchestrator._fence_earlier_holders(RUN) is False

    reclaimed = await world.queue.get(second)
    assert reclaimed.status is TaskStatus.PENDING
    assert reclaimed.attempts == 1, "the reclaim that outran the check is charged, and only it"
    assert (await world.queue.get(first)).lease_version == other_holder.lease.lease_version
