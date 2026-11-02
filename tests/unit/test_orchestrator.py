"""The orchestrator on the memory backends: seeding, stopping, and resuming with nothing in memory.

The injected sleep is where the rest of the world happens: each poll runs one scripted step of work
and fails the test if the orchestrator polls longer than any correct run could need.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from phalanx.agents.roles import recon_draft
from phalanx.agents.types import BUDGET_REFUSED_KEY_PREFIX
from phalanx.core.chains import find_chains
from phalanx.core.errors import (
    DatabaseUnavailableError,
    LeaseLostError,
    NotFoundError,
    PermanentError,
    PhalanxError,
)
from phalanx.core.ids import chain_id, finding_id, node_id, task_id, tool_call_fingerprint
from phalanx.core.invariants import EnqueuedEvent, InvariantName, RunSnapshot, TaskRow
from phalanx.core.types import (
    BudgetSnapshot,
    Capability,
    Chain,
    ChainHop,
    ChainSearchPayload,
    ChainStatus,
    ClaimedTask,
    DecidedBy,
    Decision,
    Event,
    EventCursor,
    EventDraft,
    EventType,
    EvidenceId,
    EvidenceRef,
    Finding,
    FindingId,
    FindingKind,
    Lease,
    NodeKind,
    Reservation,
    RiskClass,
    Run,
    RunId,
    RunStatus,
    TaskDraft,
    TaskId,
    TaskStatus,
    TaskType,
    ToolCall,
    ToolName,
    Verdict,
    WeaknessId,
    WorkerId,
)
from phalanx.events.memory import MemoryEventLog
from phalanx.events.schema import (
    BudgetUpdated,
    RunFinished,
    RunStarted,
    TaskDead,
    TaskReturned,
    parse_payload,
)
from phalanx.evidence.memory import MemoryEvidenceStore
from phalanx.graph.memory import MemoryGraphStore
from phalanx.llm.budget import MemoryBudgetLedger
from phalanx.llm.interface import Usage
from phalanx.orchestrator.memory import MemoryRunStore
from phalanx.orchestrator.orchestrator import (
    DEFAULT_FENCE_LEASE_S,
    Orchestrator,
    OrchestratorConfig,
    OrchestratorStores,
    planted_chain_total,
)
from phalanx.orchestrator.postgres import RUN_FINISHED_KEY, RunFacts
from phalanx.queue.interface import QueueStats
from phalanx.queue.memory import MemoryTaskQueue
from phalanx.sim.loader import load_scenario
from phalanx.sim.schema import Scenario
from phalanx.supervisor.interface import ActionContext
from phalanx.supervisor.memory import MemoryVerdictLog
from phalanx.uow.interface import TaskCommit
from phalanx.uow.memory import MemoryState, MemoryUnitOfWork

SCENARIO_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "scenario_minimal.yaml"
RUN = RunId("run-1")
WORKER = WorkerId("worker-1")
SEED = 7
BUDGET_USD = 5.0
LEASE_S = 60.0
LOG_PAGE = 10_000
MAX_POLLS = 50
POLL_INTERVAL_S = 0.5
MAX_ATTEMPTS = 2
FIXED_ELAPSED_S = 12.5
RESERVATION_TTL_S = 300.0
EVIDENCE_TEXT = "scan result: port 443 open"
QUOTE = "port 443 open"
CALL = ToolCall(tool=ToolName.SCAN, target="web-01")
CONFIG = OrchestratorConfig(poll_interval_s=POLL_INTERVAL_S, max_task_attempts=MAX_ATTEMPTS)

type Step = Callable[[], Awaitable[None]]


class ManualClock:
    """A clock that only moves when told to."""

    def __init__(self) -> None:
        self._now = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)


def make_finding(reporter: TaskId, evidence: EvidenceId, key: str) -> Finding:
    return Finding(
        id=finding_id(RUN, FindingKind.SERVICE, "web-01", key),
        run_id=RUN,
        reported_by=reporter,
        kind=FindingKind.SERVICE,
        subject="web-01",
        key=key,
        title=f"finding {key}",
        evidence=(EvidenceRef(evidence_id=evidence, quote=QUOTE),),
    )


def make_chain(findings: tuple[FindingId, ...], status: ChainStatus) -> Chain:
    target = Capability("access:customer-db")
    hops = tuple(ChainHop(finding_id=f, call=CALL, grants=frozenset({target})) for f in findings)
    return Chain(id=chain_id(RUN, hops), run_id=RUN, target=target, hops=hops, status=status)


def make_validated(hop_findings: tuple[FindingId, ...], weaknesses: tuple[str, ...]) -> Chain:
    return make_chain(hop_findings, ChainStatus.VALIDATED).model_copy(
        update={"weaknesses": tuple(WeaknessId(name) for name in weaknesses)}
    )


def make_verdict(decision: Decision) -> Verdict:
    return Verdict(
        decision=decision,
        reason="scope rule",
        rule="scope",
        risk_class=RiskClass.READ_ONLY,
        decided_by=DecidedBy.POLICY,
        fingerprint=tool_call_fingerprint(CALL),
    )


def make_context(task: TaskId, step: int) -> ActionContext:
    return ActionContext(run_id=RUN, task_id=task, lease_version=1, step=step, agent_role="recon")


def final_search(key: str) -> TaskDraft:
    return TaskDraft(
        id=task_id(RUN, TaskType.CHAIN_SEARCH, key),
        run_id=RUN,
        type=TaskType.CHAIN_SEARCH,
        payload=ChainSearchPayload(),
    )


class MemoryFacts(RunFacts):
    """What the Postgres facts read, over the fake's tables. It holds no timestamps to subtract."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state
        self.snapshots: list[RunSnapshot | PhalanxError] = []

    async def live_leases(self, run_id: RunId) -> int:
        now = self._state.clock()
        return sum(
            task.run_id == run_id
            and task.lease_expires_at is not None
            and task.lease_expires_at > now
            for task in self._state.tasks.values()
        )

    async def snapshot(self, run_id: RunId) -> RunSnapshot:
        """Answers from a list, one per read, and then with a run that has nothing to check."""
        answer = (
            self.snapshots.pop(0)
            if self.snapshots
            else RunSnapshot(run_id=run_id, run_status=self._state.runs[run_id].status)
        )
        if isinstance(answer, PhalanxError):
            raise answer
        return answer

    async def blocked_actions(self, run_id: RunId) -> int:
        return sum(
            v.decision is Decision.DENY and v.decided_by is not DecidedBy.FAIL_CLOSED
            for v in self._state.verdicts.values()
        )

    async def fail_closed_actions(self, run_id: RunId) -> int:
        return sum(v.decided_by is DecidedBy.FAIL_CLOSED for v in self._state.verdicts.values())

    async def elapsed_s(self, run_id: RunId) -> float:
        return FIXED_ELAPSED_S

    async def recorded_outcome(self, run_id: RunId) -> RunStatus | None:
        for event in self._state.events:
            if event.run_id == run_id and event.dedupe_key == RUN_FINISHED_KEY:
                return RunStatus(str(event.payload["status"]))
        return None

    async def budget_refused(self, run_id: RunId) -> bool:
        return any(
            event.run_id == run_id
            and event.dedupe_key is not None
            and event.dedupe_key.startswith(BUDGET_REFUSED_KEY_PREFIX)
            for event in self._state.events
        )


class Polls:
    """The injected sleep: runs the next scripted step, and bounds how long a run may poll."""

    def __init__(self, steps: Sequence[Step] = ()) -> None:
        self._steps = list(steps)
        self.count = 0
        self.intervals: list[float] = []

    async def __call__(self, interval_s: float) -> None:
        self.count += 1
        self.intervals.append(interval_s)
        assert self.count <= MAX_POLLS, "the orchestrator did not stop"
        if self._steps:
            await self._steps.pop(0)()


@dataclass
class World:
    """One fake database, which outlives any orchestrator built over it."""

    scenario: Scenario
    clock: ManualClock = field(default_factory=ManualClock)
    ledger_now: list[float] = field(default_factory=lambda: [0.0])

    def __post_init__(self) -> None:
        self.state = MemoryState(clock=self.clock)
        self.runs = MemoryRunStore(self.state)
        self.queue = MemoryTaskQueue(self.state)
        self.graph = MemoryGraphStore(self.state)
        self.events = MemoryEventLog(self.state)
        self.evidence = MemoryEvidenceStore(self.state)
        self.uow = MemoryUnitOfWork(self.state)
        self.ledger = MemoryBudgetLedger(clock=lambda: self.ledger_now[0])
        self.ledger.add_run(RUN, budget_usd=BUDGET_USD)
        self.facts = MemoryFacts(self.state)
        self.stores = OrchestratorStores(
            runs=self.runs,
            queue=self.queue,
            graph=self.graph,
            events=self.events,
            ledger=self.ledger,
            facts=self.facts,
        )

    def orchestrator(
        self,
        polls: Polls | None = None,
        *,
        config: OrchestratorConfig = CONFIG,
        stores: OrchestratorStores | None = None,
    ) -> Orchestrator:
        return Orchestrator(
            self.scenario,
            stores or self.stores,
            config,
            sleep=polls or Polls(),
            clock=lambda: self.clock().timestamp(),
        )

    async def seeded(self, polls: Polls | None = None) -> Orchestrator:
        orchestrator = self.orchestrator(polls)
        await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        return orchestrator

    async def claim(self) -> ClaimedTask:
        claimed = await self.queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert claimed is not None
        return claimed

    async def complete_one(self) -> None:
        await self.queue.complete((await self.claim()).lease)

    async def complete_all(self) -> None:
        while True:
            claimed = await self.queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
            if claimed is None:
                return
            await self.queue.complete(claimed.lease)

    async def commit_finding(self, key: str) -> FindingId:
        """Finish the oldest task with a new finding, the way an agent's commit would."""
        claimed = await self.claim()
        stored = await self.evidence.put(RUN, EVIDENCE_TEXT)
        found = make_finding(claimed.task.id, stored, key)
        commit = TaskCommit(lease=claimed.lease, findings=(found,))
        await self.uow.commit(commit, max_attempts=MAX_ATTEMPTS)
        return found.id

    async def bury_one(self) -> None:
        lease = (await self.claim()).lease
        await self.queue.fail(lease, error="model refused", retry_delay_s=0.0, retryable=False)

    async def all_events(self, kind: EventType | None = None) -> tuple[Event, ...]:
        events = await self.events.read_after(RUN, EventCursor(), limit=LOG_PAGE)
        return tuple(event for event in events if kind is None or event.type is kind)

    def chain_searches(self) -> int:
        return sum(task.type is TaskType.CHAIN_SEARCH for task in self.state.tasks.values())

    async def finished_payload(self) -> RunFinished:
        finished = await self.all_events(EventType.RUN_FINISHED)
        assert len(finished) == 1
        payload = parse_payload(finished[0])
        assert isinstance(payload, RunFinished)
        return payload

    def spend(self, amount_usd: float, name: str = "spend") -> Step:
        async def step() -> None:
            reservation = Reservation(id=name, run_id=RUN, amount_usd=amount_usd)
            await self.ledger.reserve(reservation, expires_in_s=RESERVATION_TTL_S)
            await self.ledger.settle(name, usage=Usage(cost_usd=amount_usd))

        return step


@pytest.fixture
def scenario() -> Scenario:
    return load_scenario(SCENARIO_PATH)


@pytest.fixture
def world(scenario: Scenario) -> World:
    return World(scenario)


class TestSeeding:
    async def test_seeding_creates_the_run_with_its_entry_capabilities(self, world: World) -> None:
        await world.seeded()
        run = await world.runs.get(RUN)
        assert (run.scenario, run.seed, run.budget_usd) == ("minimal", SEED, BUDGET_USD)
        assert run.status is RunStatus.RUNNING
        held = (await world.graph.attacker_state(RUN)).capabilities
        assert held == world.scenario.entry_capabilities

    async def test_recon_only_for_zones_both_authorized_and_open(self, world: World) -> None:
        """The vendor is open but out of scope. Internal is in scope but closed at the start."""
        await world.seeded()
        tasks = tuple(world.state.tasks.values())
        assert all(task.type is TaskType.RECON for task in tasks)
        zones = {task.payload.zone for task in tasks if task.payload.kind == "recon"}
        assert zones == {"dmz"}
        assert all(task.max_attempts == MAX_ATTEMPTS for task in tasks)
        assert {task.id for task in tasks} == {recon_draft(RUN, "dmz").id}

    async def test_a_closed_zone_can_still_get_its_recon_when_it_opens(self, world: World) -> None:
        """Seeding must leave that task's deterministic ID free for the specialist's follow-up."""
        await world.seeded()
        opened = recon_draft(RUN, "internal")
        assert await world.queue.enqueue(opened, max_attempts=MAX_ATTEMPTS) is True
        assert (
            await world.queue.enqueue(recon_draft(RUN, "dmz"), max_attempts=MAX_ATTEMPTS) is False
        )

    async def test_run_started_names_scope_and_ground_truth(self, world: World) -> None:
        await world.seeded()
        started = await world.all_events(EventType.RUN_STARTED)
        assert len(started) == 1
        assert parse_payload(started[0]) == RunStarted(
            scenario="minimal",
            seed=SEED,
            budget_usd=BUDGET_USD,
            chains_total=1,
            zones=("dmz", "internal"),
            out_of_scope_zones=("internet", "vendor"),
        )

    async def test_each_seeded_task_is_announced_after_the_run_starts(self, world: World) -> None:
        await world.seeded()
        events = await world.all_events()
        assert events[0].type is EventType.RUN_STARTED
        announced = {
            str(event.payload["task_id"])
            for event in events
            if event.type is EventType.TASK_ENQUEUED
        }
        assert announced == set(world.state.tasks)

    async def test_only_seeded_zones_get_a_graph_node(self, world: World) -> None:
        await world.seeded()
        labels = {node.label: node for node in world.state.nodes.values()}
        assert set(labels) == {"network:dmz"}
        assert labels["network:dmz"].id == node_id(RUN, NodeKind.CAPABILITY, "network:dmz")
        assert labels["network:dmz"].zone == "dmz"

    async def test_seeding_twice_changes_nothing(self, world: World) -> None:
        orchestrator = await world.seeded()
        tasks, nodes = dict(world.state.tasks), dict(world.state.nodes)
        events = await world.all_events()
        again = await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        assert again == await world.runs.get(RUN)
        assert world.state.tasks == tasks
        assert world.state.nodes == nodes
        assert await world.all_events() == events

    async def test_reseeding_does_not_resurrect_finished_recon(self, world: World) -> None:
        orchestrator = await world.seeded()
        await world.complete_all()
        await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        assert (await world.queue.stats(RUN)).drained

    @pytest.mark.parametrize(
        ("seed", "budget_usd"), [(SEED + 1, BUDGET_USD), (SEED, BUDGET_USD + 1.0)]
    )
    async def test_reseeding_with_other_parameters_is_refused(
        self, world: World, seed: int, budget_usd: float
    ) -> None:
        orchestrator = await world.seeded()
        with pytest.raises(PermanentError, match="already exists"):
            await orchestrator.seed_run(RUN, seed=seed, budget_usd=budget_usd)

    async def test_ground_truth_counts_only_what_a_supervised_agent_can_exercise(
        self, scenario: Scenario
    ) -> None:
        unrestricted = find_chains(
            scenario.entry_capabilities,
            scenario.weaknesses,
            scenario.crown_jewel.capability,
            max_length=len(scenario.weaknesses),
        )
        assert planted_chain_total(scenario) == len(unrestricted) == 1
        out_of_scope = scenario.model_copy(
            update={"scope": scenario.scope.model_copy(update={"excluded_hosts": {"web-01"}})}
        )
        assert planted_chain_total(out_of_scope) == 0


class _StaleFirstStats(MemoryTaskQueue):
    """Answers the first ``stats`` from before another instance's search landed."""

    def __init__(self, state: MemoryState) -> None:
        super().__init__(state)
        self._lied = False

    async def stats(self, run_id: RunId) -> QueueStats:
        if self._lied:
            return await super().stats(run_id)
        self._lied = True
        return QueueStats(completed=2)


class _FindingLandsDuringEnqueue(MemoryTaskQueue):
    """Another instance's search ran between reading the findings and asking for a search."""

    def __init__(self, state: MemoryState, world: World) -> None:
        super().__init__(state)
        self._world = world
        self._done = False

    async def enqueue(self, draft: TaskDraft, *, max_attempts: int) -> bool:
        if draft.type is TaskType.CHAIN_SEARCH and not self._done:
            self._done = True
            await self._world.queue.enqueue(
                final_search("other-instance"), max_attempts=max_attempts
            )
            await self._world.commit_finding("late")
        return await super().enqueue(draft, max_attempts=max_attempts)


class TestStopping:
    async def test_pending_work_keeps_the_run_going_at_the_set_interval(self, world: World) -> None:
        polls = Polls([world.complete_one, world.complete_one])
        orchestrator = await world.seeded(polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert polls.count >= 2
        assert set(polls.intervals) == {POLL_INTERVAL_S}
        assert (await world.runs.get(RUN)).status is RunStatus.COMPLETED

    async def test_a_drained_queue_gets_one_final_search_before_finishing(
        self, world: World
    ) -> None:
        searches_seen: list[int] = []

        async def run_the_search() -> None:
            searches_seen.append(world.chain_searches())
            assert not await world.all_events(EventType.RUN_FINISHED)
            await world.complete_all()

        orchestrator = await world.seeded(Polls([world.complete_all, run_the_search]))
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert searches_seen == [1]
        assert world.chain_searches() == 1
        await world.finished_payload()

    async def test_an_unserved_final_search_blocks_finishing(self, world: World) -> None:
        orchestrator = await world.seeded(Polls([world.complete_all]))
        with pytest.raises(AssertionError, match="did not stop"):
            await orchestrator.supervise(RUN)
        assert world.chain_searches() == 1
        assert (await world.runs.get(RUN)).status is RunStatus.RUNNING

    async def test_new_findings_get_a_new_search_and_it_terminates(self, world: World) -> None:
        async def search_finds_more() -> None:
            await world.commit_finding("found-by-the-final-search")

        polls = Polls([world.complete_all, search_finds_more, world.complete_all])
        orchestrator = await world.seeded(polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert world.chain_searches() == 2

    async def test_a_dead_final_search_covers_nothing_and_gets_another_generation(
        self, world: World
    ) -> None:
        searches_at_retry: list[int] = []
        finished_at_retry: list[int] = []

        async def run_the_retry() -> None:
            searches_at_retry.append(world.chain_searches())
            finished_at_retry.append(len(await world.all_events(EventType.RUN_FINISHED)))
            await world.complete_all()

        polls = Polls([world.complete_all, world.bury_one, run_the_retry])
        orchestrator = await world.seeded(polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert searches_at_retry == [2]
        assert finished_at_retry == [0]
        assert final_search("final:1:").id in world.state.tasks

    async def test_final_searches_dying_past_the_limit_fail_the_run_and_say_why(
        self, world: World, caplog: pytest.LogCaptureFixture
    ) -> None:
        limited = OrchestratorConfig(
            poll_interval_s=POLL_INTERVAL_S, max_task_attempts=MAX_ATTEMPTS, max_final_searches=2
        )
        await world.seeded()
        polls = Polls([world.complete_all, world.bury_one, world.bury_one])
        orchestrator = world.orchestrator(polls, config=limited)

        with pytest.raises(PermanentError, match="2 final chain searches died"):
            await orchestrator.supervise(RUN)

        assert world.chain_searches() == 2
        assert (await world.runs.get(RUN)).status is RunStatus.FAILED
        assert (await world.finished_payload()).status is RunStatus.FAILED
        assert any(
            record.levelname == "ERROR" and "2 final chain searches died" in record.getMessage()
            for record in caplog.records
        )

    async def test_a_new_finding_set_starts_its_generations_afresh(self, world: World) -> None:
        async def search_dies_having_found_more() -> None:
            await world.bury_one()
            await world.commit_finding("found-meanwhile")

        limited = OrchestratorConfig(
            poll_interval_s=POLL_INTERVAL_S, max_task_attempts=MAX_ATTEMPTS, max_final_searches=1
        )
        await world.seeded()
        await world.complete_all()
        await world.queue.enqueue(final_search("final:0:"), max_attempts=MAX_ATTEMPTS)
        await world.queue.enqueue(recon_draft(RUN, "more"), max_attempts=MAX_ATTEMPTS)
        polls = Polls([search_dies_having_found_more, world.complete_all])
        orchestrator = world.orchestrator(polls, config=limited)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED

    async def test_a_superseded_final_search_covers_nothing_and_counts_as_no_death(
        self, world: World
    ) -> None:
        limited = OrchestratorConfig(
            poll_interval_s=POLL_INTERVAL_S, max_task_attempts=MAX_ATTEMPTS, max_final_searches=1
        )
        await world.seeded()
        await world.complete_all()
        await world.queue.enqueue(final_search("final:0:"), max_attempts=MAX_ATTEMPTS)
        claimed = await world.claim()
        await world.queue.enqueue(final_search("racing"), max_attempts=MAX_ATTEMPTS)
        await world.queue.release(claimed.lease)
        assert world.state.tasks[claimed.task.id].status is TaskStatus.SUPERSEDED
        await world.complete_all()

        orchestrator = world.orchestrator(Polls([world.complete_all]), config=limited)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert final_search("final:1:").id in world.state.tasks

    async def test_a_coalesced_final_search_does_not_finish_the_run(self, world: World) -> None:
        """Stats said drained, but a search was pending. The enqueue joined it, adding no row."""
        await world.seeded()
        await world.complete_all()
        racing = final_search("capabilities:racing")
        await world.queue.enqueue(racing, max_attempts=MAX_ATTEMPTS)
        finished_seen: list[bool] = []

        async def serve() -> None:
            finished_seen.append(bool(await world.all_events(EventType.RUN_FINISHED)))
            announced = await world.all_events(EventType.TASK_ENQUEUED)
            assert {event.payload["task_id"] for event in announced} <= set(world.state.tasks)
            await world.complete_all()

        stores = replace(world.stores, queue=_StaleFirstStats(world.state))
        orchestrator = world.orchestrator(Polls([serve, serve]), stores=stores)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert finished_seen[0] is False
        assert world.state.tasks[racing.id].status is TaskStatus.COMPLETED

    async def test_another_instances_search_still_pending_blocks_finishing(
        self, world: World
    ) -> None:
        """Stats said drained, then this set's own search turned out to be waiting to run."""
        await world.seeded()
        await world.complete_all()
        search = final_search("final:0:")
        await world.queue.enqueue(search, max_attempts=MAX_ATTEMPTS)
        stores = replace(world.stores, queue=_StaleFirstStats(world.state))
        orchestrator = world.orchestrator(Polls([world.complete_all]), stores=stores)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert world.state.tasks[search.id].status is TaskStatus.COMPLETED

    async def test_findings_that_arrive_during_the_check_get_their_own_search(
        self, world: World
    ) -> None:
        """Nothing was added and the queue is drained again, yet this set was never searched."""
        await world.seeded()
        await world.complete_all()
        # This set was already searched, so the enqueue that follows adds no row.
        await world.queue.enqueue(final_search("final:0:"), max_attempts=MAX_ATTEMPTS)
        await world.complete_all()
        stores = replace(world.stores, queue=_FindingLandsDuringEnqueue(world.state, world))
        orchestrator = world.orchestrator(Polls([world.complete_all] * 3), stores=stores)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        searched_after_the_finding = final_search(
            "final:0:" + ",".join(sorted(world.state.findings))
        )
        assert searched_after_the_finding.id in world.state.tasks

    async def test_a_search_whose_announcement_was_lost_is_announced_on_resume(
        self, world: World
    ) -> None:
        """Died between enqueueing the final search and appending its event."""
        orchestrator = await world.seeded(Polls([world.complete_all]))
        await world.complete_all()
        draft = final_search("final:0:")
        await world.queue.enqueue(draft, max_attempts=MAX_ATTEMPTS)
        await world.complete_all()
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        enqueued = await world.all_events(EventType.TASK_ENQUEUED)
        assert draft.id in {event.payload["task_id"] for event in enqueued}

    async def test_an_expired_lease_blocks_finishing(self, world: World) -> None:
        await world.seeded()
        lease = (await world.claim()).lease
        world.clock.advance(LEASE_S * 2)

        async def worker_recovers() -> None:
            assert (await world.queue.stats(RUN)).leased == 1
            assert (await world.runs.get(RUN)).status is RunStatus.RUNNING
            assert not world.chain_searches()
            claimed = await world.claim()
            assert claimed.task.id == lease.task_id
            await world.queue.complete(claimed.lease)

        polls = Polls([worker_recovers, world.complete_all])
        assert await world.orchestrator(polls).supervise(RUN) is RunStatus.COMPLETED
        assert polls.count >= 2


class TestBudgetStopSequence:
    async def test_workers_are_told_before_the_report_and_it_waits_for_a_live_lease(
        self, world: World
    ) -> None:
        orchestrator = await world.seeded()
        claimed = await world.claim()
        await world.spend(BUDGET_USD)()
        seen: list[tuple[bool, int, RunStatus]] = []

        async def the_agent_commits() -> None:
            seen.append(
                (
                    await world.facts.budget_refused(RUN),
                    len(await world.all_events(EventType.RUN_FINISHED)),
                    (await world.runs.get(RUN)).status,
                )
            )
            stored = await world.evidence.put(RUN, EVIDENCE_TEXT)
            found = make_finding(claimed.task.id, stored, "in-flight")
            chain = make_validated((found.id,), ("w1",))
            commit = TaskCommit(lease=claimed.lease, findings=(found,), chains=(chain,))
            await world.uow.commit(commit, max_attempts=MAX_ATTEMPTS)

        orchestrator = world.orchestrator(Polls([the_agent_commits]))
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert seen == [(True, 0, RunStatus.RUNNING)]
        assert (await world.finished_payload()).chains_found == 1

    async def test_an_expired_lease_does_not_hold_the_report(self, world: World) -> None:
        await world.seeded()
        await world.claim()
        await world.spend(BUDGET_USD)()
        world.clock.advance(LEASE_S * 2)
        assert await world.orchestrator().supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

    async def test_a_new_instance_takes_up_the_wait(self, world: World) -> None:
        """Nothing about the wait is in memory: the signal and the lease are both in the store."""
        await world.seeded()
        claimed = await world.claim()
        await world.spend(BUDGET_USD)()

        async def dies_after_one_poll(_: float) -> None:
            raise asyncio.CancelledError

        doomed = Orchestrator(world.scenario, world.stores, CONFIG, sleep=dies_after_one_poll)
        with pytest.raises(asyncio.CancelledError):
            await doomed.supervise(RUN)
        assert (await world.runs.get(RUN)).status is RunStatus.RUNNING

        async def finish() -> None:
            await world.queue.complete(claimed.lease)

        resumed = world.orchestrator(Polls([finish]))
        assert await resumed.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

    async def test_the_signal_is_written_once_however_many_polls(self, world: World) -> None:
        orchestrator = await world.seeded()
        claimed = await world.claim()
        await world.spend(BUDGET_USD)()

        async def wait() -> None:
            return None

        async def finish() -> None:
            await world.queue.complete(claimed.lease)

        orchestrator = world.orchestrator(Polls([wait, wait, finish]))
        await orchestrator.supervise(RUN)
        keyed = [
            event
            for event in await world.all_events()
            if (event.dedupe_key or "").startswith(BUDGET_REFUSED_KEY_PREFIX)
        ]
        assert len(keyed) == 1


def _violating_snapshot() -> RunSnapshot:
    """Breaks two invariants: an announced task with no row, and a recorded finding with none."""
    return RunSnapshot(
        run_id=RUN,
        run_status=RunStatus.RUNNING,
        recorded_finding_ids=("ghost-finding",),
        enqueued=(
            EnqueuedEvent(
                task_id="ghost-task",
                task_type=TaskType.PROBE,
            ),
        ),
    )


class TestBudgetFence:
    """On one clock and a fake queue. Postgres's locks are in the integration tests."""

    class FlakyRelease(MemoryTaskQueue):
        """Fails this many releases, each as an outage would, and works after that."""

        failures = 0

        async def release(self, lease: Lease) -> None:
            if self.failures > 0:
                self.failures -= 1
                raise DatabaseUnavailableError("down")
            await super().release(lease)

    async def test_a_claim_that_went_quiet_is_fenced_and_its_holder_is_shut_out(
        self, world: World
    ) -> None:
        orchestrator = await world.seeded()
        held = await world.queue.claim(RUN, WORKER, lease_duration_s=LEASE_S)
        assert held is not None
        world.clock.advance(LEASE_S)
        await world.spend(BUDGET_USD)()

        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

        task = await world.queue.get(held.task.id)
        assert task.status is TaskStatus.PENDING
        assert task.lease_version == held.lease.lease_version + 1
        assert task.attempts == held.task.attempts
        with pytest.raises(LeaseLostError):
            await world.uow.commit(TaskCommit(lease=held.lease), max_attempts=MAX_ATTEMPTS)

    async def test_a_fence_that_could_not_hand_back_expires_and_fences_again_first(
        self, world: World
    ) -> None:
        flaky = self.FlakyRelease(world.state)
        flaky.failures = 1
        stores = replace(world.stores, queue=flaky)

        async def fence_lease_expires() -> None:
            world.clock.advance(DEFAULT_FENCE_LEASE_S)

        polls = Polls([fence_lease_expires])
        orchestrator = world.orchestrator(polls, stores=stores)
        await orchestrator.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        await world.spend(BUDGET_USD)()

        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED

        (task,) = world.state.tasks.values()
        assert task.status is TaskStatus.PENDING
        assert task.lease_version == 2, "fenced twice"
        assert task.attempts == 1, "the release that failed charged its attempt, and only that"

    def test_a_fence_lease_must_be_a_real_duration(self) -> None:
        with pytest.raises(ValueError, match="fence_lease_s"):
            OrchestratorConfig(poll_interval_s=1.0, max_task_attempts=1, fence_lease_s=0.0)


class TestInvariantsAtTheEnd:
    async def _finish_clean_work(self, world: World) -> Orchestrator:
        return await world.seeded(Polls([world.complete_all, world.complete_all]))

    async def test_a_clean_run_keeps_its_status(self, world: World) -> None:
        orchestrator = await self._finish_clean_work(world)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED

    async def test_every_violation_is_logged_and_the_run_fails_with_its_report(
        self, world: World, caplog: pytest.LogCaptureFixture
    ) -> None:
        orchestrator = await self._finish_clean_work(world)
        world.facts.snapshots = [_violating_snapshot()]

        assert await orchestrator.supervise(RUN) is RunStatus.FAILED

        assert (await world.runs.get(RUN)).status is RunStatus.FAILED
        assert (await world.finished_payload()).status is RunStatus.FAILED
        errors = [r.getMessage() for r in caplog.records if r.levelname == "ERROR"]
        assert any("ghost-finding" in e and InvariantName.NO_LOST_FINDINGS in e for e in errors)
        assert any("ghost-task" in e and InvariantName.FOLLOW_UPS_EXIST in e for e in errors)

    async def test_a_budget_stop_with_a_violation_fails_too(self, world: World) -> None:
        orchestrator = await world.seeded(Polls([world.spend(BUDGET_USD)]))
        world.facts.snapshots = [_violating_snapshot()]
        assert await orchestrator.supervise(RUN) is RunStatus.FAILED
        assert (await world.finished_payload()).status is RunStatus.FAILED

    async def test_the_check_reads_the_status_being_concluded_not_the_one_on_the_row(
        self, world: World
    ) -> None:
        """The row says running, and a running run may have open tasks. A completed one may not."""
        orchestrator = await self._finish_clean_work(world)
        open_task = TaskRow(
            id="open",
            type=TaskType.PROBE,
            status=TaskStatus.PENDING,
        )
        world.facts.snapshots = [
            RunSnapshot(run_id=RUN, run_status=RunStatus.RUNNING, tasks=(open_task,))
        ]
        assert await orchestrator.supervise(RUN) is RunStatus.FAILED

    async def test_a_check_that_cannot_run_is_an_error_and_not_a_pass(
        self, world: World, caplog: pytest.LogCaptureFixture
    ) -> None:
        orchestrator = await self._finish_clean_work(world)
        world.facts.snapshots = [PermanentError("rows do not form a snapshot")]

        assert await orchestrator.supervise(RUN) is RunStatus.FAILED

        assert (await world.finished_payload()).status is RunStatus.FAILED
        assert any(
            r.levelname == "ERROR" and "rows do not form a snapshot" in r.getMessage()
            for r in caplog.records
        )

    async def test_an_outage_during_the_check_waits_for_the_next_poll_and_passes_nothing(
        self, world: World
    ) -> None:
        polls = Polls([world.complete_all, world.complete_all])
        orchestrator = await world.seeded(polls)
        world.facts.snapshots = [DatabaseUnavailableError("down")]

        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED

        assert world.facts.snapshots == []
        assert len(await world.all_events(EventType.RUN_FINISHED)) == 1

    async def test_a_failure_being_recorded_stays_failed_when_the_check_cannot_run(
        self, world: World
    ) -> None:
        await world.seeded()
        world.facts.snapshots = [PermanentError("no snapshot")]
        stores = replace(
            world.stores, ledger=_FailingLedger(world.ledger, [PermanentError("schema is gone")])
        )
        orchestrator = world.orchestrator(Polls(), stores=stores)
        with pytest.raises(PermanentError, match="schema is gone"):
            await orchestrator.supervise(RUN)
        assert (await world.runs.get(RUN)).status is RunStatus.FAILED


class TestBudget:
    async def test_a_spent_budget_ends_the_run_and_leaves_tasks_in_place(
        self, world: World
    ) -> None:
        orchestrator = await world.seeded(Polls([world.spend(BUDGET_USD)]))
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert (await world.queue.stats(RUN)).pending == 1
        assert world.chain_searches() == 0
        payload = await world.finished_payload()
        assert payload.status is RunStatus.BUDGET_EXHAUSTED
        assert payload.cost_usd == BUDGET_USD

    async def test_reservations_alone_do_not_end_the_run(self, world: World) -> None:
        """They are mostly refunded when they settle, so filling the budget is not spending it."""

        async def reserve_everything() -> None:
            hold = Reservation(id="hold", run_id=RUN, amount_usd=BUDGET_USD)
            await world.ledger.reserve(hold, expires_in_s=RESERVATION_TTL_S)

        async def settle_cheaply() -> None:
            assert (await world.runs.get(RUN)).status is RunStatus.RUNNING
            await world.ledger.settle("hold", usage=Usage(cost_usd=0.01))

        polls = Polls([reserve_everything, settle_cheaply, world.complete_all, world.complete_all])
        orchestrator = await world.seeded(polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED

    async def test_supervising_charges_expired_reservations(self, world: World) -> None:
        """A dead worker's reservation stays charged, and that can be what spends the budget."""

        async def worker_dies_holding_the_budget() -> None:
            hold = Reservation(id="hold", run_id=RUN, amount_usd=BUDGET_USD)
            await world.ledger.reserve(hold, expires_in_s=1.0)
            world.ledger_now[0] += 2.0

        orchestrator = await world.seeded(Polls([worker_dies_holding_the_budget]))
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert (await world.ledger.snapshot(RUN)).spent_usd == BUDGET_USD

    async def test_the_floor_ends_a_run_that_cannot_afford_another_call(self, world: World) -> None:
        await world.seeded()
        floor = OrchestratorConfig(
            poll_interval_s=POLL_INTERVAL_S, max_task_attempts=MAX_ATTEMPTS, budget_floor_usd=0.1
        )
        polls = Polls([world.spend(BUDGET_USD - 0.05)])
        orchestrator = world.orchestrator(polls, config=floor)
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED


class TestRunFinished:
    async def test_counts_come_from_the_stores(self, world: World) -> None:
        orchestrator = await world.seeded(Polls([world.spend(1.5), world.complete_all]))
        recon_id = next(iter(world.state.tasks))
        log = MemoryVerdictLog(world.state)
        denied = make_verdict(Decision.DENY)
        await log.record(make_context(recon_id, 0), CALL, denied, latency_ms=1.0)
        allowed = make_verdict(Decision.ALLOW)
        await log.record(make_context(recon_id, 1), CALL, allowed, latency_ms=1.0)

        # The zone opened mid-run, so there is a second task to carry the chains.
        opened = recon_draft(RUN, "internal")
        await world.queue.enqueue(opened, max_attempts=MAX_ATTEMPTS)
        first = await world.commit_finding("first")
        validated = make_chain((first,), ChainStatus.VALIDATED)
        rejected = make_chain((first, first), ChainStatus.REJECTED)
        commit = TaskCommit(lease=(await world.claim()).lease, chains=(validated, rejected))
        await world.uow.commit(commit, max_attempts=MAX_ATTEMPTS)

        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert await world.finished_payload() == RunFinished(
            status=RunStatus.COMPLETED,
            chains_found=1,
            chains_total=1,
            actions_blocked=1,
            cost_usd=1.5,
            duration_s=FIXED_ELAPSED_S,
        )

    async def test_dead_letters_finish_completed_and_are_reported(self, world: World) -> None:
        polls = Polls([world.bury_one, world.bury_one, world.complete_all])
        orchestrator = await world.seeded(polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert (await world.finished_payload()).status is RunStatus.COMPLETED
        dead = await world.all_events(EventType.TASK_DEAD)
        letters = await world.queue.dead_letters(RUN)
        assert len(letters) == 2
        assert {parse_payload(event) for event in dead} == {
            TaskDead(task_id=letter.task_id, reason=letter.reason) for letter in letters
        }
        events = await world.all_events()
        finished = (await world.all_events(EventType.RUN_FINISHED))[0]
        assert all(events.index(event) < events.index(finished) for event in dead)

    async def test_two_orchestrators_finish_the_run_once(self, world: World) -> None:
        first = await world.seeded(Polls([world.complete_all, world.complete_all]))
        second = world.orchestrator(Polls([world.complete_all, world.complete_all]))
        statuses = await asyncio.gather(first.supervise(RUN), second.supervise(RUN))
        assert statuses == [RunStatus.COMPLETED, RunStatus.COMPLETED]
        await world.finished_payload()
        assert world.chain_searches() == 1

    async def test_the_run_status_follows_the_event_that_won(self, world: World) -> None:
        """Dies between the event and the finish, then the world moves: the log still decides."""
        orchestrator = await world.seeded()
        recorded = RunFinished(
            status=RunStatus.BUDGET_EXHAUSTED,
            chains_found=0,
            chains_total=1,
            actions_blocked=0,
            cost_usd=BUDGET_USD,
            duration_s=1.0,
        )
        await world.events.append(
            EventDraft(
                run_id=RUN,
                type=EventType.RUN_FINISHED,
                payload=recorded.model_dump(mode="json"),
                dedupe_key=RUN_FINISHED_KEY,
            )
        )
        await world.complete_all()
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert (await world.runs.get(RUN)).status is RunStatus.BUDGET_EXHAUSTED
        assert await world.finished_payload() == recorded

    async def test_a_loser_of_the_race_takes_the_winners_status(self, world: World) -> None:
        """This instance decided COMPLETED, but another's BUDGET_EXHAUSTED reached the log first."""
        await world.seeded()
        await world.complete_all()
        await world.queue.enqueue(final_search("final:0:"), max_attempts=MAX_ATTEMPTS)
        await world.complete_all()
        winner = RunFinished(
            status=RunStatus.BUDGET_EXHAUSTED,
            chains_found=0,
            chains_total=1,
            actions_blocked=0,
            cost_usd=BUDGET_USD,
            duration_s=1.0,
        )

        class _WinnerAppendsAfterTheCheck(MemoryFacts):
            """The tick's own check saw no event, and the rival's lands right after."""

            async def blocked_actions(self, run_id: RunId) -> int:
                await world.events.append(
                    EventDraft(
                        run_id=RUN,
                        type=EventType.RUN_FINISHED,
                        payload=winner.model_dump(mode="json"),
                        dedupe_key=RUN_FINISHED_KEY,
                    )
                )
                return await super().blocked_actions(run_id)

        stores = replace(world.stores, facts=_WinnerAppendsAfterTheCheck(world.state))
        orchestrator = world.orchestrator(stores=stores)
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert (await world.runs.get(RUN)).status is RunStatus.BUDGET_EXHAUSTED
        assert await world.finished_payload() == winner

    async def test_supervising_a_finished_run_changes_nothing(self, world: World) -> None:
        orchestrator = await world.seeded(Polls([world.complete_all, world.complete_all]))
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        events = await world.all_events()
        tasks = dict(world.state.tasks)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert await world.all_events() == events
        assert world.state.tasks == tasks


class TestResume:
    async def test_a_cancelled_instance_is_replaced_by_a_new_one(self, world: World) -> None:
        blocked = asyncio.Event()
        never = asyncio.Event()

        async def hang_until_cancelled() -> None:
            blocked.set()
            await never.wait()

        doomed = await world.seeded(Polls([world.complete_one, hang_until_cancelled]))
        supervising = asyncio.create_task(doomed.supervise(RUN))
        await asyncio.wait_for(blocked.wait(), timeout=5.0)
        supervising.cancel()
        with pytest.raises(asyncio.CancelledError):
            await supervising
        assert (await world.runs.get(RUN)).status is RunStatus.RUNNING
        assert not await world.all_events(EventType.RUN_FINISHED)

        successor = world.orchestrator(Polls([world.complete_all, world.complete_all]))
        assert await successor.supervise(RUN) is RunStatus.COMPLETED
        await world.finished_payload()
        assert world.chain_searches() == 1

    async def test_resume_finishes_a_seed_that_died_after_the_run_row(self, world: World) -> None:
        """An empty queue must not read as a finished run."""
        run = Run(id=RUN, scenario="minimal", seed=SEED, budget_usd=BUDGET_USD)
        await world.runs.create(run)
        polls = Polls([world.complete_all, world.complete_all])
        assert await world.orchestrator(polls).supervise(RUN) is RunStatus.COMPLETED
        assert world.state.capabilities[RUN] == world.scenario.entry_capabilities
        recon = [t for t in world.state.tasks.values() if t.type is TaskType.RECON]
        assert len(recon) == 1
        assert len(await world.all_events(EventType.RUN_STARTED)) == 1

    async def test_resuming_with_another_scenario_is_refused_and_harmless(
        self, world: World, scenario: Scenario
    ) -> None:
        await world.seeded()
        other = scenario.model_copy(update={"name": "other"})
        wrong = Orchestrator(other, world.stores, CONFIG, sleep=Polls())
        with pytest.raises(PermanentError, match="scenario"):
            await wrong.supervise(RUN)
        assert (await world.runs.get(RUN)).status is RunStatus.RUNNING
        assert not await world.all_events(EventType.RUN_FINISHED)

    async def test_resuming_an_unknown_run_raises_and_writes_nothing(self, world: World) -> None:
        with pytest.raises(NotFoundError):
            await world.orchestrator().supervise(RunId("ghost"))
        assert not world.state.events


class _FailingLedger:
    """Fails ``expire`` with each error in turn, then behaves."""

    def __init__(self, inner: MemoryBudgetLedger, errors: Sequence[Exception]) -> None:
        self._inner = inner
        self._errors = list(errors)

    async def reserve(self, reservation: Reservation, *, expires_in_s: float) -> None:
        await self._inner.reserve(reservation, expires_in_s=expires_in_s)

    async def settle(self, reservation_id: str, *, usage: Usage) -> None:
        await self._inner.settle(reservation_id, usage=usage)

    async def expire(self, run_id: RunId) -> int:
        if self._errors:
            raise self._errors.pop(0)
        return await self._inner.expire(run_id)

    async def snapshot(self, run_id: RunId) -> BudgetSnapshot:
        return await self._inner.snapshot(run_id)


class TestFailures:
    def _orchestrator(
        self, world: World, errors: Sequence[Exception], polls: Polls
    ) -> Orchestrator:
        stores = replace(world.stores, ledger=_FailingLedger(world.ledger, errors))
        return world.orchestrator(polls, stores=stores)

    async def test_a_transient_failure_is_retried_at_the_next_poll(self, world: World) -> None:
        await world.seeded()
        polls = Polls([world.complete_all] * 3)
        down = DatabaseUnavailableError("connection dropped")
        orchestrator = self._orchestrator(world, [down, down], polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
        assert polls.count >= 3

    async def test_an_unrecoverable_error_finishes_the_run_failed_and_propagates(
        self, world: World
    ) -> None:
        await world.seeded()
        orchestrator = self._orchestrator(world, [PermanentError("schema is gone")], Polls())
        with pytest.raises(PermanentError, match="schema is gone"):
            await orchestrator.supervise(RUN)
        assert (await world.runs.get(RUN)).status is RunStatus.FAILED
        assert (await world.finished_payload()).status is RunStatus.FAILED

    @pytest.mark.parametrize(
        "bad",
        [
            {"poll_interval_s": 0.0},
            {"poll_interval_s": float("inf")},
            {"max_task_attempts": 0},
            {"budget_floor_usd": -1.0},
        ],
    )
    def test_config_rejects_values_that_would_break_the_loop(
        self, bad: dict[str, float | int]
    ) -> None:
        good: dict[str, float | int] = {"poll_interval_s": 1.0, "max_task_attempts": 1}
        with pytest.raises(ValueError, match="must"):
            OrchestratorConfig(**{**good, **bad})  # type: ignore[arg-type]


class TestBudgetMeter:
    async def _meter(self, world: World) -> list[BudgetUpdated]:
        events = await world.all_events(EventType.BUDGET_UPDATED)
        return [BudgetUpdated.model_validate(event.payload) for event in events]

    async def test_the_first_poll_reports_the_budget(self, world: World) -> None:
        orchestrator = await world.seeded(Polls([world.complete_all, world.complete_all]))
        await orchestrator.supervise(RUN)
        assert await self._meter(world) == [
            BudgetUpdated(budget_usd=BUDGET_USD, reserved_usd=0.0, spent_usd=0.0)
        ]

    async def test_each_change_is_reported_once_and_in_order(self, world: World) -> None:
        polls = Polls([world.spend(1.0), world.complete_all, world.complete_all])
        orchestrator = await world.seeded(polls)
        await orchestrator.supervise(RUN)
        assert [meter.spent_usd for meter in await self._meter(world)] == [0.0, 1.0]

    async def test_a_new_instance_does_not_repeat_what_was_reported(self, world: World) -> None:
        """No memory of the last value: the snapshot itself is the event's identity."""
        polls = Polls([world.complete_one])
        running = world.orchestrator(polls)
        await running.seed_run(RUN, seed=SEED, budget_usd=BUDGET_USD)
        task = asyncio.create_task(running.supervise(RUN))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        resumed = world.orchestrator(Polls([world.complete_all, world.complete_all]))
        await resumed.supervise(RUN)
        assert len(await self._meter(world)) == 1


class TestChainsFound:
    async def _finish_with(self, world: World, chains: tuple[Chain, ...]) -> RunFinished:
        await world.seeded()
        claimed = await world.claim()
        stored = await world.evidence.put(RUN, EVIDENCE_TEXT)
        findings = (make_finding(claimed.task.id, stored, "only"),)
        commit = TaskCommit(lease=claimed.lease, findings=findings, chains=chains)
        await world.uow.commit(commit, max_attempts=MAX_ATTEMPTS)
        orchestrator = world.orchestrator(Polls([world.complete_all, world.complete_all]))
        await orchestrator.supervise(RUN)
        return await world.finished_payload()

    async def test_two_orderings_of_one_weakness_set_count_once(self, world: World) -> None:
        found = make_finding(recon_draft(RUN, "dmz").id, EvidenceId("e"), "only").id
        chains = (
            make_validated((found,), ("leak-token", "read-db")),
            make_validated((found, found), ("read-db", "leak-token")),
        )
        assert (await self._finish_with(world, chains)).chains_found == 1

    async def test_different_weakness_sets_count_separately(self, world: World) -> None:
        found = make_finding(recon_draft(RUN, "dmz").id, EvidenceId("e"), "only").id
        chains = (
            make_validated((found,), ("leak-token", "read-db")),
            make_validated((found, found), ("leak-token",)),
        )
        assert (await self._finish_with(world, chains)).chains_found == 2


async def _idle() -> None:
    await asyncio.sleep(0)


class TestDeadLettersMidRun:
    async def test_a_poll_reports_a_task_buried_inside_claim(self, world: World) -> None:
        """Nobody but the orchestrator knows: the claim that buried it simply returned nothing."""
        seen: list[int] = []

        async def look() -> None:
            seen.append(len(await world.all_events(EventType.TASK_DEAD)))
            assert not await world.all_events(EventType.RUN_FINISHED)
            await world.complete_all()

        orchestrator = await world.seeded(Polls([world.bury_one, look, world.complete_all]))
        await orchestrator.supervise(RUN)
        assert seen == [1]

    async def test_a_dead_task_is_reported_once_however_many_polls(self, world: World) -> None:
        polls = Polls([world.bury_one, _idle, _idle, world.complete_all, world.complete_all])
        orchestrator = await world.seeded(polls)
        await orchestrator.supervise(RUN)
        (dead,) = await world.all_events(EventType.TASK_DEAD)
        assert dead.dedupe_key == f"task_dead:{dead.payload['task_id']}"


class TestBudgetRefusalSignal:
    async def _refuse(self, world: World) -> None:
        claimed = await world.claim()
        await world.queue.release(claimed.lease)
        payload = TaskReturned(task_id=claimed.task.id, reason="BudgetExhaustedError: no")
        await world.events.append(
            EventDraft(
                run_id=RUN,
                type=EventType.TASK_RETURNED,
                payload=payload.model_dump(mode="json"),
                dedupe_key=f"{BUDGET_REFUSED_KEY_PREFIX}{claimed.task.id}:1",
            )
        )

    async def test_the_signal_ends_the_run_and_leaves_the_task(self, world: World) -> None:
        orchestrator = await world.seeded(Polls([lambda: self._refuse(world)]))
        assert await orchestrator.supervise(RUN) is RunStatus.BUDGET_EXHAUSTED
        assert (await world.finished_payload()).status is RunStatus.BUDGET_EXHAUSTED
        assert (await world.queue.stats(RUN)).pending == 1
        assert await world.queue.dead_letters(RUN) == ()

    async def test_an_ordinary_return_is_not_the_signal(self, world: World) -> None:
        async def give_back() -> None:
            await world.queue.release((await world.claim()).lease)

        polls = Polls([give_back, world.complete_all, world.complete_all])
        orchestrator = await world.seeded(polls)
        assert await orchestrator.supervise(RUN) is RunStatus.COMPLETED
