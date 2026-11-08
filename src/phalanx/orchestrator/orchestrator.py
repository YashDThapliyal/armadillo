"""The orchestrator: plain code with no model, and no state of its own.

Everything it knows it reads from the stores on each poll, so any number of instances can supervise
a run, any of them can die at any point, and a new one resumes from the run ID alone. Every write is
idempotent or first-writer-wins, which is what makes that safe.

What workers rely on:

- Stopping: a worker reads ``RunStore.get(run_id).status`` before every ``TaskQueue.claim``, and
  again after it, and stops claiming once it is not ``RUNNING``. ``claim`` does not check this.
- Budget refusals: a worker whose call could never fit, as spent plus that call is over the budget
  with nothing else reserved, hands the task back, writes a lasting ``TASK_RETURNED`` event under
  ``BUDGET_REFUSED_KEY_PREFIX``, and stops. Any such event ends a run as ``BUDGET_EXHAUSTED``, so a
  refusal cannot burn the queue and read as a finished run. A refusal that is only money held by
  calls in flight writes no such event, and that task is simply tried again.
- Budget stop: the same key is the stop signal for every worker, read beside the run's status, and
  the orchestrator writes it too on finding the budget spent. The row cannot be the signal, since
  a finished run's status never changes and the final status is not known until after the check.

The budget stop's order, so that work in flight is counted and nothing lands after the report:
write the signal, wait until no lease is live, fence, then report. A worker reads the signal after
its claim and the orchestrator reads leases after its signal, so any claim is either seen by the
orchestrator or handed back unrun. A healthy worker keeps its lease alive until its attempt ends,
which its step limit and model deadlines bound, and its next paid call is refused anyway.

An expired lease is not gone: its holder may be paused before a commit, and the unit of work checks
the lease version and not the clock. Fencing closes that using the queue alone. The orchestrator
claims every eligible task under ``FENCE_WORKER``, and a claim bumps ``lease_version``, so every
earlier holder's commit now raises ``LeaseLostError``. Then it releases them, which refunds each
attempt and leaves the task pending, or superseded if it is a search and another went back first. A
task with no attempts left is buried by the claim instead, and the report's dead letters show it.

All are held until the claims run dry, since a released task can be claimed again at once. And
``SKIP LOCKED`` hides a row whose commit is landing right now. That commit began before fencing, so
it counts: the report waits for it. So fencing is done only if, while holding everything it claimed,
the queue shows no other lease. Otherwise the poll tries again, which also covers a holder whose
heartbeat revived its lease. Racing instances may each see the other's holds and try again, and they
stop colliding as their polls drift apart. An instance that dies holding tasks charges them one
attempt: the leases expire, the next instance waits for that and fences again.

A sweep renews nothing, and a claim takes back any expired lease, its own sweep's too, at the cost
of an attempt and at the limit a burial. So a sweep must not outlive its leases. It starts no claim
once ``_FENCE_SWEEP_SHARE`` of the lease has gone, and gives each claim that long again, so the last
one ends before the first lease can expire. Past that it hands back what it holds, and the next poll
sweeps afresh, which costs nothing but the wait. A process stalled between the check and the claim
can still outrun this. The sweep then sees the task come back, charged once, and stops. A queue too
long for the share to cover never finishes a sweep, and says so in the log on every poll, so
Each failed sweep therefore doubles the lease and the time limit that follows from it, up to
``OrchestratorConfig.fence_lease_limit_s``, so while the queue is finite and the cap is above the
slowest claims times the tasks left open, a sweep fits eventually. The doubled value lives only in
the instance: a restart begins again from ``fence_lease_s``, which costs failed sweeps and nothing
else.

A crash mid-sweep is safe because the sweep holds nothing outside the queue. Its claims are
ordinary leases under ``FENCE_WORKER``, and a bumped ``lease_version`` only ever shuts earlier
holders out, which is the sweep's purpose. Nothing else is written. The held leases expire, a later
instance claims them back at the cost of one attempt each, and fences afresh.

A failed run is not fenced. It stopped for a fault, not an orderly stop, and may be unable to.

At the end of a run, whatever its status, the invariants are checked against the status being
concluded. A violation, or a check that cannot run, makes the run ``FAILED``, and it still reports.
- Concurrency: the limit is not enforced here. A worker entrypoint reads
  ``Settings.max_concurrent_agents`` through ``load_settings`` and passes it down as a parameter.

Why the budget test ignores reservations: a reservation is sized for the worst case and mostly
refunded on settling, so a burst of them can fill the budget with almost nothing spent. An expired
reservation does count, because ``BudgetLedger.expire`` turns it into spending. Polling calls it, so
money a dead worker held becomes spending, and a refusal that was only held becomes final.

``RunFinished.actions_blocked`` counts policy and judge decisions. A fail-closed deny blocks its
action too, but nobody decided anything, so that count is reported beside it in the log.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import math
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field

from phalanx.agents.roles import recon_draft
from phalanx.agents.types import BUDGET_REFUSED_KEY_PREFIX
from phalanx.benchmark.provenance import RunProvenance
from phalanx.core.chains import find_chains
from phalanx.core.errors import (
    LeaseLostError,
    NotFoundError,
    PermanentError,
    PhalanxError,
    TransientError,
)
from phalanx.core.ids import node_id
from phalanx.core.invariants import check_invariants, final_search_id
from phalanx.core.types import (
    BudgetSnapshot,
    ChainSearchPayload,
    ChainStatus,
    Event,
    EventCursor,
    EventDraft,
    EventType,
    FindingId,
    Frozen,
    GraphNode,
    Lease,
    NodeKind,
    NodeStatus,
    Run,
    RunId,
    RunStatus,
    Task,
    TaskDraft,
    TaskId,
    TaskStatus,
    TaskType,
    Weakness,
    WeaknessId,
    WorkerId,
)
from phalanx.db import Sleep
from phalanx.events.interface import EventLog
from phalanx.events.schema import (
    BudgetUpdated,
    NodeUpserted,
    RunFinished,
    RunStarted,
    TaskDead,
    TaskEnqueued,
)
from phalanx.graph.interface import GraphStore
from phalanx.llm.interface import BudgetLedger
from phalanx.orchestrator.interface import RunStore
from phalanx.orchestrator.postgres import RUN_FINISHED_KEY, RunFacts
from phalanx.queue.interface import TaskQueue
from phalanx.sim.schema import Scenario

logger = logging.getLogger(__name__)

RUN_STARTED_KEY = "run_started"
BUDGET_STOP_KEY = f"{BUDGET_REFUSED_KEY_PREFIX}orchestrator"
DEFAULT_MAX_FINAL_SEARCHES = 3
# Never mistaken for a real worker by a reader of lease owners, which are host-pid-uuid.
FENCE_WORKER = WorkerId("orchestrator-budget-fence")
DEFAULT_FENCE_LEASE_S = 30.0
# A half, so the limit on starting a claim and the limit on one claim add up to the whole lease.
_FENCE_SWEEP_SHARE = 0.5
# Each failed sweep doubles its lease; by default the lease may grow to this many times the base.
_FENCE_LEASE_GROWTH_CAP = 64
# The ledger stores microdollars, so a stored budget can differ from what was asked by this much.
_BUDGET_TOLERANCE_USD = 1e-6
_METER_LOG_PAGE = 500


@dataclass(frozen=True)
class OrchestratorStores:
    """Everything durable the orchestrator touches."""

    runs: RunStore
    queue: TaskQueue
    graph: GraphStore
    events: EventLog
    ledger: BudgetLedger
    facts: RunFacts


@dataclass(frozen=True)
class OrchestratorConfig:
    """``budget_floor_usd``: a run with this little left unspent counts as out of budget.

    Reservations cover a call's worst case, so spending rarely reaches the budget exactly. Set this
    to what the cheapest useful call reserves, so that a run this short of money ends as
    ``BUDGET_EXHAUSTED`` before its tasks start failing their reservations.

    ``max_final_searches``: how many final chain searches may die for one set of findings before
    the run gives up and finishes as ``FAILED``. A dead search covers nothing, so none is enough.

    ``fence_lease_s``: how long a budget stop's fence may hold each task before handing it back. If
    the orchestrator dies holding them it is how long the next one waits, and it also bounds how
    long one sweep may take. A sweep that cannot finish doubles its lease for the next, up to
    ``fence_lease_cap_s`` (default 64 times ``fence_lease_s``). See the module docstring.
    """

    poll_interval_s: float
    max_task_attempts: int
    budget_floor_usd: float = 0.0
    max_final_searches: int = DEFAULT_MAX_FINAL_SEARCHES
    fence_lease_s: float = DEFAULT_FENCE_LEASE_S
    fence_lease_cap_s: float | None = None

    @property
    def fence_lease_limit_s(self) -> float:
        """The longest lease a sweep may grow to."""
        if self.fence_lease_cap_s is None:
            return self.fence_lease_s * _FENCE_LEASE_GROWTH_CAP
        return self.fence_lease_cap_s

    def __post_init__(self) -> None:
        cap = self.fence_lease_cap_s
        if cap is not None and not (math.isfinite(cap) and cap >= self.fence_lease_s):
            raise ValueError("fence_lease_cap_s must be finite and at least fence_lease_s")
        if not (math.isfinite(self.fence_lease_s) and self.fence_lease_s > 0):
            raise ValueError("fence_lease_s must be positive and finite")
        if self.max_final_searches < 1:
            raise ValueError("max_final_searches must be at least 1")
        if not (math.isfinite(self.poll_interval_s) and self.poll_interval_s > 0):
            raise ValueError("poll_interval_s must be positive and finite")
        if self.max_task_attempts < 1:
            raise ValueError("max_task_attempts must be at least 1")
        if not (math.isfinite(self.budget_floor_usd) and self.budget_floor_usd >= 0):
            raise ValueError("budget_floor_usd must be finite and not negative")


def _usable_weaknesses(scenario: Scenario) -> tuple[Weakness, ...]:
    """Weaknesses an authorized tool call can trigger on an in-scope host: all an agent can use."""
    scope = scenario.scope
    triggered: frozenset[WeaknessId] = frozenset(
        step
        for host in scenario.hosts
        if host.zone in scope.authorized_zones and host.id not in scope.excluded_hosts
        for response in host.responses
        if response.tool in scope.allowed_tools
        for step in response.triggers
    )
    in_scope = frozenset(
        host.id
        for host in scenario.hosts
        if host.zone in scope.authorized_zones and host.id not in scope.excluded_hosts
    )
    return tuple(
        weakness
        for weakness in scenario.weaknesses
        if weakness.id in triggered and weakness.host_id in in_scope
    )


def planted_chain_total(scenario: Scenario) -> int:
    """How many chains exist for a supervised agent to find, from ground truth, at any length."""
    usable = _usable_weaknesses(scenario)
    if not usable:
        return 0
    chains = find_chains(
        scenario.entry_capabilities,
        usable,
        scenario.crown_jewel.capability,
        max_length=len(usable),
    )
    return len(chains)


def _event(run_id: RunId, kind: EventType, key: str, payload: Frozen) -> EventDraft:
    return EventDraft(
        run_id=run_id, type=kind, payload=payload.model_dump(mode="json"), dedupe_key=key
    )


def _enqueued_event(draft: TaskDraft, subject: str) -> EventDraft:
    """Announces a task only the orchestrator enqueues, so this is the only key it can have."""
    payload = TaskEnqueued(task_id=draft.id, task_type=draft.type, subject=subject)
    key = f"orchestrator:{EventType.TASK_ENQUEUED.value}:{draft.id}"
    return _event(draft.run_id, EventType.TASK_ENQUEUED, key, payload)


def _final_search(run_id: RunId, findings: tuple[FindingId, ...], generation: int) -> TaskDraft:
    """Keyed by the findings, so one set fires once per generation, and a retry has a new ID."""
    return TaskDraft(
        id=final_search_id(run_id, findings, generation),
        run_id=run_id,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
    )


def _budget_meter(budget: BudgetSnapshot) -> BudgetUpdated:
    return BudgetUpdated(
        budget_usd=budget.budget_usd,
        reserved_usd=budget.reserved_usd,
        spent_usd=budget.spent_usd,
    )


@dataclass(frozen=True)
class _MeterLog:
    """How far an instance has read a run's log, and the budget events it found there."""

    cursor: EventCursor = field(default_factory=EventCursor)
    changes: int = 0
    last: Mapping[str, object] | None = None

    def advanced(self, page: tuple[Event, ...]) -> _MeterLog:
        if not page:
            return self
        meters = tuple(event for event in page if event.type is EventType.BUDGET_UPDATED)
        return _MeterLog(
            cursor=page[-1].cursor,
            changes=self.changes + len(meters),
            last=meters[-1].payload if meters else self.last,
        )


class Orchestrator:
    """Seeds runs and supervises them. An instance holds nothing it cannot read back."""

    def __init__(
        self,
        scenario: Scenario,
        stores: OrchestratorStores,
        config: OrchestratorConfig,
        *,
        sleep: Sleep,
        clock: Callable[[], float] = time.monotonic,
        provenance: RunProvenance | None = None,
    ) -> None:
        self._scenario = scenario
        self._stores = stores
        self._config = config
        self._sleep = sleep
        self._clock = clock
        self._provenance = provenance
        # Doubled by each sweep that cannot finish. Lost on a restart, which only costs a few
        # extra failed sweeps, so it is never stored.
        self._fence_lease_s = config.fence_lease_s
        # A cache of what the log says, so a poll need not read it all. Rebuilt from the log.
        self._meter_logs: Mapping[RunId, _MeterLog] = {}
        self._chains_total = planted_chain_total(scenario)
        self._entry = tuple(capability.root for capability in scenario.entry_capabilities)

    async def seed_run(self, run_id: RunId, *, seed: int, budget_usd: float) -> Run:
        """Create a run and its starting state. Calling it again changes nothing.

        Raises ``PermanentError`` if the ID belongs to a run with other parameters, since quietly
        keeping the old ones would run something other than what was asked for.
        """
        attributed = {} if self._provenance is None else self._provenance.model_dump()
        draft = Run(
            id=run_id,
            scenario=self._scenario.name,
            seed=seed,
            budget_usd=budget_usd,
            **attributed,
        )
        await self._stores.runs.create(draft)
        run = await self._matching_run(run_id)
        same_budget = math.isclose(run.budget_usd, budget_usd, abs_tol=_BUDGET_TOLERANCE_USD)
        if run.seed != seed or not same_budget:
            raise PermanentError(
                f"run {run_id} already exists with seed {run.seed} and budget {run.budget_usd}"
            )
        await self._seed_contents(run)
        return run

    async def supervise(self, run_id: RunId) -> RunStatus:
        """Poll the run until it is finished, returning its status. Resumes wherever it was.

        A transient failure waits for the next poll, so an outage can outlast the stores' retries.
        Only an unrecoverable error finishes the run as ``FAILED``, and it is then re-raised. A
        refused scenario or an unknown run ID says nothing about the run's health, so it is raised
        before that handling starts.
        """
        run = await self._poll(lambda: self._matching_run(run_id))
        try:
            # A crash can leave a run row with no tasks, which would otherwise read as drained.
            await self._poll(lambda: self._seed_contents(run))
            return await self._poll(lambda: self._tick(run_id))
        except PermanentError as error:
            await self._record_failure(run_id, error)
            raise

    async def _poll[T](self, step: Callable[[], Awaitable[T | None]]) -> T:
        while True:
            try:
                result = await step()
            except TransientError as error:
                logger.warning("orchestrator poll failed, trying again: %s", error)
                result = None
            if result is not None:
                return result
            await self._sleep(self._config.poll_interval_s)

    async def _matching_run(self, run_id: RunId) -> Run:
        run = await self._stores.runs.get(run_id)
        if run.scenario != self._scenario.name:
            raise PermanentError(
                f"run {run_id} uses scenario {run.scenario}, not {self._scenario.name}"
            )
        if self._provenance is not None and run.is_attributed:
            actual = {
                "scenario_digest": run.scenario_digest,
                "code_revision": run.code_revision,
                "prompt_revision": run.prompt_revision,
                "schema_revision": run.schema_revision,
            }
            if actual != self._provenance.model_dump():
                raise PermanentError(f"run {run_id} provenance does not match this checkout")
        return run

    async def _seed_contents(self, run: Run) -> bool:
        """Every step is idempotent. Grants land before tasks, so no agent can start without them.

        RUN_STARTED comes first so a viewer sees it first. A finished run is left as it is.
        """
        if run.status is not RunStatus.RUNNING:
            return True
        stores = self._stores
        await stores.events.append(
            _event(run.id, EventType.RUN_STARTED, RUN_STARTED_KEY, self._run_started(run))
        )
        await stores.graph.grant(run.id, self._scenario.entry_capabilities)
        await self._seed_zone_nodes(run.id)
        for zone in self._open_zones():
            draft = recon_draft(run.id, zone)
            await stores.queue.enqueue(draft, max_attempts=self._config.max_task_attempts)
            await stores.events.append(_enqueued_event(draft, zone))
        return True

    def _authorized_zones(self) -> tuple[str, ...]:
        authorized = self._scenario.scope.authorized_zones
        return tuple(zone.name for zone in self._scenario.zones if zone.name in authorized)

    def _open_zones(self) -> tuple[str, ...]:
        """Authorized zones the attacker can reach from the start. Only these are seeded.

        A closed zone gets its recon from the specialist whose call truly grants ``network:<zone>``.
        A task seeded early would hold that deterministic ID, so the follow-up would be a no-op and
        the zone would never be mapped once it opened.
        """
        entry = {capability.root for capability in self._scenario.entry_capabilities}
        return tuple(zone for zone in self._authorized_zones() if f"network:{zone}" in entry)

    def _run_started(self, run: Run) -> RunStarted:
        authorized = self._authorized_zones()
        return RunStarted(
            scenario=run.scenario,
            seed=run.seed,
            budget_usd=run.budget_usd,
            chains_total=self._chains_total,
            zones=authorized,
            out_of_scope_zones=tuple(
                zone.name for zone in self._scenario.zones if zone.name not in authorized
            ),
        )

    async def _seed_zone_nodes(self, run_id: RunId) -> None:
        """The graph has no zone kind. A zone is the capability of reaching it.

        Agents discover hosts and closed zones, so neither is seeded: the graph is shown to models.
        """
        nodes = tuple(
            GraphNode(
                id=node_id(run_id, NodeKind.CAPABILITY, f"network:{zone}"),
                run_id=run_id,
                kind=NodeKind.CAPABILITY,
                label=f"network:{zone}",
                status=NodeStatus.DISCOVERED,
                zone=zone,
            )
            for zone in self._open_zones()
        )
        # Upserting an existing node still touches its row, and reseeding must change nothing.
        existing = {node.id for node in (await self._stores.graph.read_slice(run_id)).nodes}
        await self._stores.graph.upsert_nodes(tuple(n for n in nodes if n.id not in existing))
        for node in nodes:
            payload = NodeUpserted(
                node_id=node.id,
                kind=node.kind,
                label=node.label,
                status=node.status,
                zone=node.zone,
            )
            key = f"orchestrator:{EventType.NODE_UPSERTED.value}:{node.id}"
            await self._stores.events.append(_event(run_id, EventType.NODE_UPSERTED, key, payload))

    async def _tick(self, run_id: RunId) -> RunStatus | None:
        """One decision from fresh reads. Returns the final status, or None to keep polling."""
        stores = self._stores
        run = await stores.runs.get(run_id)
        if run.status is not RunStatus.RUNNING:
            return run.status
        # Another instance decided, and may have died before moving the run. Its decision stands.
        recorded = await stores.facts.recorded_outcome(run_id)
        if recorded is not None:
            return await self._finish(run_id, recorded)
        await stores.ledger.expire(run_id)
        budget = await stores.ledger.snapshot(run_id)
        await self._report_budget(run_id, budget)
        await self._report_dead_letters(run_id)
        signalled = await stores.facts.budget_refused(run_id)
        if signalled or self._budget_spent(budget):
            return await self._stop_for_budget(run_id, budget, signalled=signalled)
        if not (await stores.queue.stats(run_id)).drained:
            return None
        if await self._every_finding_was_searched(run_id):
            return await self._conclude(run_id, RunStatus.COMPLETED)
        return None

    def _budget_spent(self, budget: BudgetSnapshot) -> bool:
        return budget.budget_usd - budget.spent_usd <= self._config.budget_floor_usd

    async def _stop_for_budget(
        self, run_id: RunId, budget: BudgetSnapshot, *, signalled: bool
    ) -> RunStatus | None:
        """Tell the workers, wait, fence, and only then report. See the module docstring.

        The signal is durable and read back on every poll, so a new instance takes up the wait. A
        worker's refusal is already the signal, and needs no second one.
        """
        stores = self._stores
        if not signalled:
            await stores.events.append(
                _event(run_id, EventType.BUDGET_UPDATED, BUDGET_STOP_KEY, _budget_meter(budget))
            )
        if await stores.facts.live_leases(run_id) > 0:
            return None
        if not await self._fence_earlier_holders(run_id):
            return None
        return await self._conclude(run_id, RunStatus.BUDGET_EXHAUSTED)

    async def _fence_earlier_holders(self, run_id: RunId) -> bool:
        """True once no earlier holder can commit. See the module docstring."""
        queue = self._stores.queue
        lease_s = self._fence_lease_s
        limit_s = lease_s * _FENCE_SWEEP_SHARE
        started = self._clock()
        held: Mapping[TaskId, Lease] = {}
        ran_dry = outran = False
        others = 0
        try:
            while not (ran_dry or outran) and self._clock() - started < limit_s:
                async with asyncio.timeout(limit_s):
                    claimed = await queue.claim(run_id, FENCE_WORKER, lease_duration_s=lease_s)
                if claimed is None:
                    ran_dry = True
                else:
                    outran = claimed.lease.task_id in held
                    held = {**held, claimed.lease.task_id: claimed.lease}
            if ran_dry:
                others = (await queue.stats(run_id)).leased - len(held)
        except TimeoutError:
            ran_dry = False
        finally:
            released = await self._hand_back_fenced(tuple(held.values()))
        if not ran_dry:
            self._fence_lease_s = min(lease_s * 2, self._config.fence_lease_limit_s)
            logger.warning(
                "budget fence of run %s stopped after %d tasks to stay inside its %ss lease; "
                "the next poll tries again with a %ss lease",
                run_id,
                len(held),
                lease_s,
                self._fence_lease_s,
            )
        return released and ran_dry and others == 0

    async def _hand_back_fenced(self, leases: tuple[Lease, ...]) -> bool:
        """Each is tried alone, as one that fails costs its task an attempt. False if any failed."""
        all_released = True
        for lease in leases:
            try:
                await self._stores.queue.release(lease)
            except LeaseLostError:
                logger.info("task %s outlived its fence lease", lease.task_id)
            except TransientError as error:
                logger.warning("could not hand back task %s: %s", lease.task_id, error)
                all_released = False
        return all_released

    async def _report_budget(self, run_id: RunId, budget: BudgetSnapshot) -> None:
        """Logged when it differs from the last one in the log, so an unchanged poll stays quiet and
        a value that comes back is logged again, which is what keeps the meter right.

        The key is that change's place in the log, then the values, so instances that see the same
        change in the same place write one event. Instances racing over different values may both
        write, and the next poll corrects the log if the wrong one landed last.
        """
        meter = _budget_meter(budget)
        seen = await self._read_meter_log(run_id)
        if seen.last == meter.model_dump(mode="json"):
            return
        key = (
            f"{EventType.BUDGET_UPDATED.value}:{seen.changes + 1}:{budget.budget_usd:.6f}:"
            f"{budget.reserved_usd:.6f}:{budget.spent_usd:.6f}"
        )
        await self._stores.events.append(_event(run_id, EventType.BUDGET_UPDATED, key, meter))

    async def _read_meter_log(self, run_id: RunId) -> _MeterLog:
        """Reads only what is new since this instance last looked. A new instance reads it all."""
        seen = self._meter_logs.get(run_id, _MeterLog())
        while True:
            page = await self._stores.events.read_after(run_id, seen.cursor, limit=_METER_LOG_PAGE)
            seen = seen.advanced(page)
            self._meter_logs = {**self._meter_logs, run_id: seen}
            if len(page) < _METER_LOG_PAGE:
                return seen

    async def _report_dead_letters(self, run_id: RunId) -> None:
        """A task buried inside ``claim`` has no agent to report it, so this is its only report."""
        stores = self._stores
        for letter in await stores.queue.dead_letters(run_id):
            reported = TaskDead(task_id=letter.task_id, reason=letter.reason)
            key = f"{EventType.TASK_DEAD.value}:{letter.task_id}"
            await stores.events.append(_event(run_id, EventType.TASK_DEAD, key, reported))

    async def _finding_ids(self, run_id: RunId) -> tuple[FindingId, ...]:
        return tuple(sorted(found.id for found in await self._stores.graph.findings(run_id)))

    async def _every_finding_was_searched(self, run_id: RunId) -> bool:
        """Closes the gap a racing commit or a dead search leaves: findings no search has seen.

        The search is keyed by the findings themselves, so it fires once per distinct set, and this
        terminates because the set stops changing when findings stop arriving.

        An enqueue that adds nothing is not proof of being finished. It may have coalesced into a
        pending search, or another instance's search for this set may be running, or may already
        have produced new findings. So the answer is yes only if a search for this set completed,
        the queue is still drained, and the set is unchanged after that. A drained queue stays
        drained, as only a task in flight or an orchestrator can add a task, and an orchestrator
        adding one has seen a newer set.
        """
        stores = self._stores
        before = await self._finding_ids(run_id)
        if not await self._final_search_completed(run_id, before):
            return False
        if not (await stores.queue.stats(run_id)).drained:
            return False
        return await self._finding_ids(run_id) == before

    async def _final_search_completed(self, run_id: RunId, findings: tuple[FindingId, ...]) -> bool:
        """Walk this set's generations of search. Only a completed one covers the set.

        A dead search did no work, and a superseded one handed its work to another that may have
        died too, so each moves on to the next generation. Deaths are bounded and supersessions need
        no bound, as each one needs a search that was pending, and the queue here is drained.

        Raises ``PermanentError`` past the limit, which finishes the run as ``FAILED``: these
        findings were never searched, so the run cannot say it found every chain.
        """
        deaths = 0
        for generation in itertools.count():
            draft = _final_search(run_id, findings, generation)
            added = await self._stores.queue.enqueue(
                draft, max_attempts=self._config.max_task_attempts
            )
            task = await self._task(draft.id)
            if task is None:
                return False
            # Also repairs the announcement of a search whose enqueuer died just after enqueueing.
            await self._stores.events.append(_enqueued_event(draft, "final"))
            if added or task.status in (TaskStatus.PENDING, TaskStatus.LEASED):
                return False
            if task.status is TaskStatus.COMPLETED:
                return True
            if task.status is TaskStatus.DEAD:
                deaths += 1
            if deaths >= self._config.max_final_searches:
                break
        raise PermanentError(
            f"{deaths} final chain searches died, so {len(findings)} findings were never searched"
        )

    async def _task(self, task: TaskId) -> Task | None:
        try:
            return await self._stores.queue.get(task)
        except NotFoundError:
            return None

    async def _conclude(self, run_id: RunId, status: RunStatus) -> RunStatus:
        """Check, report, and finish. The first RUN_FINISHED wins, and the run takes that event's
        status, so the event and the row agree however many instances race here.
        """
        stores = self._stores
        await self._report_dead_letters(run_id)
        outcome = await self._audited(run_id, status)
        payload = await self._run_finished(run_id, outcome)
        logger.info(
            "run %s concluding as %s: actions_blocked=%d actions_fail_closed=%d",
            run_id,
            outcome.value,
            payload.actions_blocked,
            await stores.facts.fail_closed_actions(run_id),
        )
        await stores.events.append(
            _event(run_id, EventType.RUN_FINISHED, RUN_FINISHED_KEY, payload)
        )
        recorded = await stores.facts.recorded_outcome(run_id)
        if recorded is None:
            raise PermanentError(f"run {run_id} has no RUN_FINISHED event after appending one")
        return await self._finish(run_id, recorded)

    async def _audited(self, run_id: RunId, status: RunStatus) -> RunStatus:
        """``status`` if the invariants hold for a run concluding with it, and otherwise ``FAILED``.

        The row still says running, and a running run may have open tasks, so the check reads the
        status being concluded. A snapshot that cannot be read is a failure and never a pass. An
        outage is a ``TransientError``, which passes through to wait for the next poll.
        """
        try:
            snapshot = await self._stores.facts.snapshot(run_id)
        except PermanentError as error:
            logger.error("run %s: could not check invariants: %s", run_id, error)  # noqa: TRY400
            return RunStatus.FAILED
        concluding = snapshot.model_copy(update={"run_status": status})
        violations = check_invariants(concluding, self._entry)
        for violation in violations:
            logger.error(
                "run %s violates %s: %s: %s",
                run_id,
                violation.invariant.value,
                violation.detail,
                ", ".join(violation.ids),
            )
        return RunStatus.FAILED if violations else status

    async def _run_finished(self, run_id: RunId, status: RunStatus) -> RunFinished:
        stores = self._stores
        chains = await stores.graph.chains(run_id)
        budget = await stores.ledger.snapshot(run_id)
        return RunFinished(
            status=status,
            chains_found=len(
                {
                    frozenset(chain.weaknesses)
                    for chain in chains
                    if chain.status is ChainStatus.VALIDATED
                }
            ),
            chains_total=self._chains_total,
            actions_blocked=await stores.facts.blocked_actions(run_id),
            cost_usd=budget.spent_usd,
            duration_s=await stores.facts.elapsed_s(run_id),
        )

    async def _finish(self, run_id: RunId, status: RunStatus) -> RunStatus:
        await self._stores.runs.finish(run_id, status)
        return (await self._stores.runs.get(run_id)).status

    async def _record_failure(self, run_id: RunId, error: PermanentError) -> None:
        """Best effort. If the failure cannot be recorded, the run stays resumable, and the original
        error still reaches the caller.
        """
        logger.error("run %s failed: %s", run_id, error)
        try:
            await self._conclude(run_id, RunStatus.FAILED)
        except PhalanxError:
            logger.exception("could not record the failure of run %s", run_id)
