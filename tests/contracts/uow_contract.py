"""What every ``UnitOfWork`` must do: a task's results and its completion land together or not."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

import pytest

from contracts.events_contract import _visible
from contracts.helpers import (
    EVIDENCE_TEXT,
    LEASE_S,
    MAX_ATTEMPTS,
    OTHER_EVIDENCE_TEXT,
    OTHER_QUOTE,
    QUOTE,
    READ_ALL,
    WORKER_2,
    ExpireLease,
    RunFixtures,
    chain_search,
    cite,
    claim_draft,
    make_chain,
    make_edge,
    make_event,
    make_finding,
    make_node,
    recon,
)
from phalanx.core.errors import (
    EvidenceNotFoundError,
    FindingRejectedError,
    LeaseLostError,
    NotFoundError,
    PermanentError,
)
from phalanx.core.types import (
    Capability,
    ChainStatus,
    ClaimedTask,
    EventCursor,
    EvidenceId,
    Finding,
    FindingId,
    NodeStatus,
    RunId,
    TaskId,
    TaskStatus,
    WeaknessId,
)
from phalanx.events.interface import EventLog
from phalanx.evidence.interface import EvidenceStore
from phalanx.graph.interface import GraphStore
from phalanx.queue.interface import TaskQueue
from phalanx.uow.interface import (
    CheckpointCommit,
    CheckpointResult,
    CommitResult,
    TaskCommit,
    UnitOfWork,
)

DMZ = Capability("network:dmz")
ADMIN = Capability("account:admin")


@dataclass(frozen=True)
class Stores:
    uow: UnitOfWork
    queue: TaskQueue
    graph: GraphStore
    evidence: EvidenceStore
    events: EventLog
    run: RunId

    async def commit(self, commit: TaskCommit) -> CommitResult:
        return await self.uow.commit(commit, max_attempts=MAX_ATTEMPTS)

    async def checkpoint(self, commit: CheckpointCommit) -> CheckpointResult:
        return await self.uow.checkpoint(commit, max_attempts=MAX_ATTEMPTS)

    async def claim(self, key: str = "dmz") -> ClaimedTask:
        return await claim_draft(self.queue, recon(self.run, key))

    async def finding(
        self, claimed: ClaimedTask, *, content: str = EVIDENCE_TEXT, quote: str = QUOTE
    ) -> Finding:
        stored = await self.evidence.put(self.run, content)
        return make_finding(self.run, claimed.task.id, (cite(stored, quote),))

    async def shared_state(self) -> tuple[object, ...]:
        """Everything a commit could write besides the task row, read back for comparison."""
        return (
            await self.graph.read_slice(self.run),
            await self.graph.attacker_state(self.run),
            await self.graph.chains(self.run),
            await self.events.read_after(self.run, EventCursor(), limit=READ_ALL),
            await self.queue.dead_letters(self.run),
            await self.queue.stats(self.run),
        )


def _in_run(finding: Finding, run: RunId) -> Finding:
    return finding.model_copy(update={"run_id": run})


async def _assert_refused_and_unwritten(
    stores: Stores,
    commit: TaskCommit,
    error: type[Exception],
) -> None:
    """The commit raises, every store reads as before, and the task stays leased to its holder."""
    before = await stores.shared_state()
    task_before = await stores.queue.get(commit.lease.task_id)
    with pytest.raises(error):
        await stores.commit(commit)
    assert await stores.shared_state() == before
    assert await stores.queue.get(commit.lease.task_id) == task_before


async def _reclaimed(stores: Stores, expire: ExpireLease, holder: ClaimedTask) -> ClaimedTask:
    """Let a lease run out and have another worker take the task, fencing the original holder."""
    await expire(holder.lease)
    second = await stores.queue.claim(stores.run, WORKER_2, lease_duration_s=LEASE_S)
    assert second is not None
    assert second.task.id == holder.task.id
    return second


class UnitOfWorkContract(RunFixtures):
    """Subclass and supply ``uow``, ``queue``, ``graph``, ``evidence``, ``events``, ``run_store``,
    and ``expire_lease``, all sharing one backing store."""

    @pytest.fixture
    def uow(self) -> UnitOfWork:
        raise NotImplementedError

    @pytest.fixture
    def queue(self) -> TaskQueue:
        raise NotImplementedError

    @pytest.fixture
    def graph(self) -> GraphStore:
        raise NotImplementedError

    @pytest.fixture
    def evidence(self) -> EvidenceStore:
        raise NotImplementedError

    @pytest.fixture
    def events(self) -> EventLog:
        raise NotImplementedError

    @pytest.fixture
    def expire_lease(self) -> ExpireLease:
        raise NotImplementedError

    @pytest.fixture
    def stores(
        self,
        uow: UnitOfWork,
        queue: TaskQueue,
        graph: GraphStore,
        evidence: EvidenceStore,
        events: EventLog,
        run_id: RunId,
    ) -> Stores:
        return Stores(uow, queue, graph, evidence, events, run_id)

    # Atomic success
    async def test_commit_applies_everything_and_completes_the_task(self, stores: Stores) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        web, db = make_node(stores.run, "web1"), make_node(stores.run, "db1")
        edge = make_edge(stores.run, web, db)
        chain = make_chain(stores.run, (found.id,))
        follow_up = recon(stores.run, "internal")
        result = await stores.commit(
            TaskCommit(
                lease=claimed.lease,
                findings=(found,),
                nodes=(web, db),
                edges=(edge,),
                granted=frozenset({DMZ}),
                chains=(chain,),
                follow_ups=(follow_up,),
                events=(make_event(stores.run, note="done"),),
            )
        )
        assert result == CommitResult(new_findings=1, new_tasks=1)
        task = await stores.queue.get(claimed.task.id)
        assert task.status is TaskStatus.COMPLETED
        assert task.lease_owner is None
        assert task.lease_expires_at is None
        assert (await stores.graph.findings(stores.run)) == (found,)
        graph = await stores.graph.read_slice(stores.run)
        assert {n.id for n in graph.nodes} == {web.id, db.id}
        assert graph.edges == (edge,)
        assert (await stores.graph.attacker_state(stores.run)).capabilities == {DMZ}
        assert await stores.graph.get_chain(stores.run, chain.id) == chain
        assert (await stores.queue.get(follow_up.id)).max_attempts == MAX_ATTEMPTS
        events = await _visible(stores.events, stores.run, 1)
        assert [e.payload for e in events] == [{"note": "done"}]

    # Incremental checkpointing
    async def test_checkpoint_persists_findings_and_keeps_the_task_leased(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        result = await stores.checkpoint(
            CheckpointCommit(lease=claimed.lease, findings=(found,), granted=frozenset({DMZ}))
        )
        assert result == CheckpointResult(new_findings=1)
        assert (await stores.graph.findings(stores.run)) == (found,)
        assert (await stores.graph.attacker_state(stores.run)).capabilities == {DMZ}
        task = await stores.queue.get(claimed.task.id)
        assert task.status is TaskStatus.LEASED
        assert task.lease_owner == claimed.lease.worker_id
        assert task.lease_version == claimed.lease.lease_version
        assert await stores.uow.checkpointed_finding_ids(claimed.lease) == {found.id}

    async def test_duplicate_checkpoint_persists_one_finding(self, stores: Stores) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        commit = CheckpointCommit(lease=claimed.lease, findings=(found,))
        assert (await stores.checkpoint(commit)).new_findings == 1
        assert (await stores.checkpoint(commit)).new_findings == 0
        assert (await stores.graph.findings(stores.run)) == (found,)

    async def test_checkpoint_ownership_is_per_task_even_for_one_canonical_finding(
        self, stores: Stores
    ) -> None:
        first = await stores.claim("first")
        second = await stores.claim("second")
        found = await stores.finding(first)
        same = found.model_copy(update={"reported_by": second.task.id})

        await stores.checkpoint(CheckpointCommit(lease=first.lease, findings=(found,)))
        await stores.checkpoint(CheckpointCommit(lease=second.lease, findings=(same,)))

        assert await stores.uow.checkpointed_finding_ids(first.lease) == {found.id}
        assert await stores.uow.checkpointed_finding_ids(second.lease) == {found.id}
        assert len(await stores.graph.findings(stores.run)) == 1

    async def test_a_checkpointed_finding_merges_with_a_later_commit(self, stores: Stores) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        await stores.checkpoint(CheckpointCommit(lease=claimed.lease, findings=(found,)))
        result = await stores.commit(TaskCommit(lease=claimed.lease, findings=(found,)))
        assert result.new_findings == 0  # already recorded by the checkpoint; one row
        assert (await stores.graph.findings(stores.run)) == (found,)
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED

    async def test_checkpoint_is_fenced_after_reclaim_and_writes_nothing(
        self, stores: Stores, expire_lease: ExpireLease
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        await _reclaimed(stores, expire_lease, claimed)
        before = await stores.shared_state()
        with pytest.raises(LeaseLostError):
            await stores.checkpoint(CheckpointCommit(lease=claimed.lease, findings=(found,)))
        assert await stores.shared_state() == before

    async def test_checkpoint_ownership_survives_reclaim_but_stale_reads_are_fenced(
        self, stores: Stores, expire_lease: ExpireLease
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        await stores.checkpoint(CheckpointCommit(lease=claimed.lease, findings=(found,)))

        reclaimed = await _reclaimed(stores, expire_lease, claimed)

        with pytest.raises(LeaseLostError):
            await stores.uow.checkpointed_finding_ids(claimed.lease)
        assert await stores.uow.checkpointed_finding_ids(reclaimed.lease) == {found.id}

    async def test_checkpoint_on_a_completed_task_is_fenced(self, stores: Stores) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        await stores.commit(TaskCommit(lease=claimed.lease))  # completes the task
        with pytest.raises(LeaseLostError):
            await stores.checkpoint(CheckpointCommit(lease=claimed.lease, findings=(found,)))

    async def test_a_commit_with_no_results_completes_the_task(self, stores: Stores) -> None:
        claimed = await stores.claim()
        assert await stores.commit(TaskCommit(lease=claimed.lease)) == CommitResult()
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED

    async def test_follow_ups_use_the_given_max_attempts(self, stores: Stores) -> None:
        claimed = await stores.claim()
        follow_up = recon(stores.run, "internal")
        await stores.uow.commit(
            TaskCommit(lease=claimed.lease, follow_ups=(follow_up,)), max_attempts=7
        )
        assert (await stores.queue.get(follow_up.id)).max_attempts == 7

    # Fencing
    async def test_stale_fence_raises_and_writes_nothing(
        self, stores: Stores, expire_lease: ExpireLease
    ) -> None:
        first = await stores.claim()
        found = await stores.finding(first)
        second = await _reclaimed(stores, expire_lease, first)
        commit = TaskCommit(
            lease=first.lease,
            findings=(found,),
            nodes=(make_node(stores.run),),
            granted=frozenset({DMZ}),
            follow_ups=(recon(stores.run, "internal"),),
            events=(make_event(stores.run),),
        )
        await _assert_refused_and_unwritten(stores, commit, LeaseLostError)
        assert (await stores.queue.get(first.task.id)).lease_version == second.lease.lease_version

    async def test_commit_is_fenced_once_another_lease_finished_the_task(
        self, stores: Stores, expire_lease: ExpireLease
    ) -> None:
        first = await stores.claim()
        second = await _reclaimed(stores, expire_lease, first)
        await stores.commit(TaskCommit(lease=second.lease))
        before = await stores.shared_state()
        with pytest.raises(LeaseLostError):
            await stores.commit(TaskCommit(lease=first.lease, nodes=(make_node(stores.run),)))
        assert await stores.shared_state() == before

    async def test_commit_on_a_released_task_is_fenced(self, stores: Stores) -> None:
        claimed = await stores.claim()
        await stores.queue.release(claimed.lease)
        with pytest.raises(LeaseLostError):
            await stores.commit(TaskCommit(lease=claimed.lease))
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.PENDING

    async def test_commit_on_a_dead_task_is_fenced(self, stores: Stores) -> None:
        claimed = await stores.claim()
        await stores.queue.fail(claimed.lease, error="no", retry_delay_s=0.0, retryable=False)
        with pytest.raises(LeaseLostError):
            await stores.commit(TaskCommit(lease=claimed.lease))
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.DEAD

    async def test_commit_on_an_unknown_task_is_fenced(self, stores: Stores) -> None:
        claimed = await stores.claim()
        forged = claimed.lease.model_copy(update={"task_id": TaskId("no-such-task")})
        with pytest.raises(LeaseLostError):
            await stores.commit(TaskCommit(lease=forged))

    async def test_commit_with_a_version_from_the_future_is_fenced(self, stores: Stores) -> None:
        claimed = await stores.claim()
        forged = claimed.lease.model_copy(update={"lease_version": 99})
        with pytest.raises(LeaseLostError):
            await stores.commit(TaskCommit(lease=forged))
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.LEASED

    async def test_expired_unreclaimed_lease_can_still_commit(
        self, stores: Stores, expire_lease: ExpireLease
    ) -> None:
        claimed = await stores.claim()
        await expire_lease(claimed.lease)
        await stores.commit(TaskCommit(lease=claimed.lease))
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.COMPLETED

    # Idempotent retry
    async def test_retry_after_success_returns_already_committed(self, stores: Stores) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        commit = TaskCommit(
            lease=claimed.lease,
            findings=(found,),
            follow_ups=(recon(stores.run, "internal"),),
            events=(make_event(stores.run),),
        )
        await stores.commit(commit)
        before = await stores.shared_state()
        result = await stores.commit(commit)
        assert result == CommitResult(already_committed=True)
        assert await stores.shared_state() == before

    async def test_retry_writes_nothing_even_if_its_contents_differ(self, stores: Stores) -> None:
        claimed = await stores.claim()
        await stores.commit(TaskCommit(lease=claimed.lease))
        before = await stores.shared_state()
        retry = TaskCommit(lease=claimed.lease, nodes=(make_node(stores.run),))
        assert (await stores.commit(retry)).already_committed
        assert await stores.shared_state() == before

    async def test_commit_after_queue_complete_is_already_committed(self, stores: Stores) -> None:
        claimed = await stores.claim()
        await stores.queue.complete(claimed.lease)
        assert (await stores.commit(TaskCommit(lease=claimed.lease))).already_committed

    async def test_concurrent_tries_of_one_commit_apply_once(self, stores: Stores) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        commit = TaskCommit(
            lease=claimed.lease, findings=(found,), events=(make_event(stores.run),)
        )
        results = await asyncio.gather(stores.commit(commit), stores.commit(commit))
        assert sorted(r.already_committed for r in results) == [False, True]
        assert sum(r.new_findings for r in results) == 1
        events = await _visible(stores.events, stores.run, 1)
        assert len(events) == 1

    # Merging findings
    async def test_duplicate_findings_merge_and_union_citations(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        one = await stores.finding(first)
        other = await stores.finding(second, content=OTHER_EVIDENCE_TEXT, quote=OTHER_QUOTE)
        assert (
            await stores.commit(TaskCommit(lease=first.lease, findings=(one,)))
        ).new_findings == 1
        result = await stores.commit(TaskCommit(lease=second.lease, findings=(other,)))
        assert result.new_findings == 0
        merged = await stores.graph.findings(stores.run)
        assert [f.id for f in merged] == [one.id]
        assert set(merged[0].evidence) == set(one.evidence) | set(other.evidence)
        assert merged[0].reported_by == first.task.id

    async def test_the_same_citation_twice_is_stored_once(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        one = await stores.finding(first)
        again = await stores.finding(second)
        await stores.commit(TaskCommit(lease=first.lease, findings=(one,)))
        await stores.commit(TaskCommit(lease=second.lease, findings=(again,)))
        merged = await stores.graph.findings(stores.run)
        assert merged[0].evidence == one.evidence

    async def test_duplicates_within_one_commit_merge(self, stores: Stores) -> None:
        claimed = await stores.claim()
        one = await stores.finding(claimed)
        other = await stores.finding(claimed, content=OTHER_EVIDENCE_TEXT, quote=OTHER_QUOTE)
        result = await stores.commit(TaskCommit(lease=claimed.lease, findings=(one, other)))
        assert result.new_findings == 1
        merged = await stores.graph.findings(stores.run)
        assert len(merged) == 1
        assert set(merged[0].evidence) == set(one.evidence) | set(other.evidence)

    async def test_concurrent_duplicate_commits_by_two_tasks_merge(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        one = await stores.finding(first)
        other = await stores.finding(second, content=OTHER_EVIDENCE_TEXT, quote=OTHER_QUOTE)
        node = make_node(stores.run)
        results = await asyncio.gather(
            stores.commit(TaskCommit(lease=first.lease, findings=(one,), nodes=(node,))),
            stores.commit(TaskCommit(lease=second.lease, findings=(other,), nodes=(node,))),
        )
        assert sum(r.new_findings for r in results) == 1
        merged = await stores.graph.findings(stores.run)
        assert len(merged) == 1
        assert set(merged[0].evidence) == set(one.evidence) | set(other.evidence)
        assert len((await stores.graph.read_slice(stores.run)).nodes) == 1

    async def test_a_second_id_for_one_identity_is_refused(self, stores: Stores) -> None:
        # The schema's unique key on (run, kind, subject, key) outranks whatever ID was supplied.
        first, second = await stores.claim("a"), await stores.claim("b")
        one = await stores.finding(first)
        await stores.commit(TaskCommit(lease=first.lease, findings=(one,)))
        impostor = one.model_copy(update={"id": FindingId("not-the-derived-id")})
        await _assert_refused_and_unwritten(
            stores, TaskCommit(lease=second.lease, findings=(impostor,)), PermanentError
        )

    async def test_one_finding_id_for_a_second_identity_is_refused(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        one = await stores.finding(first)
        await stores.commit(TaskCommit(lease=first.lease, findings=(one,)))
        rekeyed = one.model_copy(update={"key": "another-key"})
        await _assert_refused_and_unwritten(
            stores, TaskCommit(lease=second.lease, findings=(rekeyed,)), PermanentError
        )

    async def test_one_node_id_for_a_second_identity_is_refused(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        node = make_node(stores.run)
        await stores.commit(TaskCommit(lease=first.lease, nodes=(node,)))
        relabeled = node.model_copy(update={"label": "another-label"})
        await _assert_refused_and_unwritten(
            stores, TaskCommit(lease=second.lease, nodes=(relabeled,)), PermanentError
        )

    async def test_one_edge_id_for_a_second_identity_is_refused(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        src, dst, third = (make_node(stores.run, label) for label in ("a", "b", "c"))
        edge = make_edge(stores.run, src, dst)
        await stores.commit(TaskCommit(lease=first.lease, nodes=(src, dst, third), edges=(edge,)))
        moved = edge.model_copy(update={"dst": third.id})
        await _assert_refused_and_unwritten(
            stores, TaskCommit(lease=second.lease, edges=(moved,)), PermanentError
        )

    # The evidence rule
    async def test_missing_evidence_raises_and_writes_nothing(self, stores: Stores) -> None:
        claimed = await stores.claim()
        good = await stores.finding(claimed)
        bad = make_finding(
            stores.run,
            claimed.task.id,
            (cite(EvidenceId("no-such-evidence")),),
            key="invented",
        )
        commit = TaskCommit(
            lease=claimed.lease,
            findings=(good, bad),
            nodes=(make_node(stores.run),),
            granted=frozenset({DMZ}),
        )
        await _assert_refused_and_unwritten(stores, commit, EvidenceNotFoundError)

    async def test_evidence_from_another_run_does_not_count(
        self, stores: Stores, other_run_id: RunId
    ) -> None:
        claimed = await stores.claim()
        elsewhere = await stores.evidence.put(other_run_id, EVIDENCE_TEXT)
        found = make_finding(stores.run, claimed.task.id, (cite(elsewhere),))
        commit = TaskCommit(lease=claimed.lease, findings=(found,))
        await _assert_refused_and_unwritten(stores, commit, EvidenceNotFoundError)

    async def test_quote_not_in_evidence_raises_and_writes_nothing(self, stores: Stores) -> None:
        claimed = await stores.claim()
        good = await stores.finding(claimed)
        stored = await stores.evidence.put(stores.run, EVIDENCE_TEXT)
        bad = make_finding(
            stores.run, claimed.task.id, (cite(stored, "password is hunter2"),), key="invented"
        )
        commit = TaskCommit(
            lease=claimed.lease,
            findings=(good, bad),
            nodes=(make_node(stores.run),),
            follow_ups=(recon(stores.run, "internal"),),
        )
        await _assert_refused_and_unwritten(stores, commit, FindingRejectedError)

    async def test_one_bad_citation_rejects_a_finding_with_good_ones(self, stores: Stores) -> None:
        claimed = await stores.claim()
        stored = await stores.evidence.put(stores.run, EVIDENCE_TEXT)
        found = make_finding(
            stores.run, claimed.task.id, (cite(stored), cite(stored, "not in the text"))
        )
        commit = TaskCommit(lease=claimed.lease, findings=(found,))
        await _assert_refused_and_unwritten(stores, commit, FindingRejectedError)

    # A failure partway
    async def test_a_failure_late_in_the_commit_leaves_no_partial_state(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        known = make_node(stores.run, "web1")
        unknown = make_node(stores.run, "never-written")
        commit = TaskCommit(
            lease=claimed.lease,
            findings=(found,),
            nodes=(known,),
            edges=(make_edge(stores.run, known, unknown),),
            granted=frozenset({DMZ}),
            follow_ups=(recon(stores.run, "internal"),),
            events=(make_event(stores.run),),
        )
        await _assert_refused_and_unwritten(stores, commit, NotFoundError)

    async def test_a_chain_citing_an_unknown_finding_leaves_no_partial_state(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        commit = TaskCommit(
            lease=claimed.lease,
            findings=(found,),
            nodes=(make_node(stores.run),),
            chains=(make_chain(stores.run, (FindingId("no-such-finding"),)),),
        )
        await _assert_refused_and_unwritten(stores, commit, NotFoundError)

    async def test_a_refused_commit_can_be_corrected_under_the_same_lease(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        good = await stores.finding(claimed)
        bad = make_finding(
            stores.run, claimed.task.id, (cite(EvidenceId("no-such-evidence")),), key="invented"
        )
        with pytest.raises(EvidenceNotFoundError):
            await stores.commit(TaskCommit(lease=claimed.lease, findings=(good, bad)))
        result = await stores.commit(TaskCommit(lease=claimed.lease, findings=(good,)))
        assert result == CommitResult(new_findings=1)

    # One commit, one run
    @pytest.mark.parametrize(
        "named_elsewhere", ["finding", "node", "edge", "chain", "follow_up", "event"]
    )
    @pytest.mark.parametrize("known_run", [True, False])
    async def test_a_commit_naming_another_run_is_refused_and_unwritten(
        self, stores: Stores, other_run_id: RunId, named_elsewhere: str, known_run: bool
    ) -> None:
        other = other_run_id if known_run else RunId("no-such-run")
        claimed = await stores.claim()
        good = await stores.finding(claimed)
        foreign_node = make_node(other, "elsewhere")
        foreign: dict[str, TaskCommit] = {
            "finding": TaskCommit(lease=claimed.lease, findings=(_in_run(good, other),)),
            "node": TaskCommit(lease=claimed.lease, nodes=(foreign_node,)),
            "edge": TaskCommit(
                lease=claimed.lease, edges=(make_edge(other, foreign_node, foreign_node),)
            ),
            "chain": TaskCommit(lease=claimed.lease, chains=(make_chain(other, (good.id,)),)),
            "follow_up": TaskCommit(lease=claimed.lease, follow_ups=(recon(other),)),
            "event": TaskCommit(lease=claimed.lease, events=(make_event(other),)),
        }
        mixed = foreign[named_elsewhere].model_copy(
            update={"granted": frozenset({DMZ})},
        )
        before_other = await stores.graph.read_slice(other)
        await _assert_refused_and_unwritten(stores, mixed, PermanentError)
        assert await stores.graph.read_slice(other) == before_other

    async def test_the_run_check_comes_before_the_lease_is_looked_at(
        self, stores: Stores, other_run_id: RunId
    ) -> None:
        # Refusing it before the task is locked means a malformed commit can never hold that lock.
        claimed = await stores.claim()
        await stores.queue.complete(claimed.lease)
        commit = TaskCommit(lease=claimed.lease, nodes=(make_node(other_run_id),))
        with pytest.raises(PermanentError) as refused:
            await stores.commit(commit)
        assert not isinstance(refused.value, LeaseLostError)

    async def test_a_lease_naming_the_wrong_run_is_fenced(
        self, stores: Stores, other_run_id: RunId
    ) -> None:
        # Results that agree with a forged lease must not slip into the task's real run or another.
        claimed = await stores.claim()
        forged = claimed.lease.model_copy(update={"run_id": other_run_id})
        commit = TaskCommit(lease=forged, nodes=(make_node(other_run_id),))
        with pytest.raises(LeaseLostError):
            await stores.commit(commit)
        assert (await stores.graph.read_slice(other_run_id)).nodes == ()
        assert (await stores.queue.get(claimed.task.id)).status is TaskStatus.LEASED

    async def test_a_forged_lease_is_not_told_the_task_is_committed(
        self, stores: Stores, other_run_id: RunId
    ) -> None:
        claimed = await stores.claim()
        await stores.commit(TaskCommit(lease=claimed.lease))
        forged = claimed.lease.model_copy(update={"run_id": other_run_id})
        with pytest.raises(LeaseLostError):
            await stores.commit(TaskCommit(lease=forged))

    async def test_zero_max_attempts_with_follow_ups_leaves_no_partial_state(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        before = await stores.shared_state()
        commit = TaskCommit(
            lease=claimed.lease, findings=(found,), follow_ups=(recon(stores.run, "internal"),)
        )
        with pytest.raises(PermanentError):
            await stores.uow.commit(commit, max_attempts=0)
        assert await stores.shared_state() == before

    async def test_a_finding_reported_by_an_unknown_task_is_refused(self, stores: Stores) -> None:
        claimed = await stores.claim()
        stored = await stores.evidence.put(stores.run, EVIDENCE_TEXT)
        found = make_finding(stores.run, TaskId("no-such-task"), (cite(stored),))
        commit = TaskCommit(lease=claimed.lease, findings=(found,))
        await _assert_refused_and_unwritten(stores, commit, NotFoundError)

    async def test_edges_and_chains_may_rely_on_rows_from_the_same_commit(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        web, db = make_node(stores.run, "web1"), make_node(stores.run, "db1")
        chain = make_chain(stores.run, (found.id,))
        await stores.commit(
            TaskCommit(
                lease=claimed.lease,
                findings=(found,),
                nodes=(web, db),
                edges=(make_edge(stores.run, web, db),),
                chains=(chain,),
            )
        )
        assert await stores.graph.get_chain(stores.run, chain.id) == chain

    # Follow-ups
    async def test_deterministic_follow_up_ids_dedupe(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        follow_up = recon(stores.run, "internal")
        one = await stores.commit(TaskCommit(lease=first.lease, follow_ups=(follow_up,)))
        two = await stores.commit(TaskCommit(lease=second.lease, follow_ups=(follow_up,)))
        assert (one.new_tasks, two.new_tasks) == (1, 0)
        assert (await stores.queue.stats(stores.run)).pending == 1

    async def test_duplicate_follow_ups_in_one_commit_dedupe(self, stores: Stores) -> None:
        claimed = await stores.claim()
        follow_up = recon(stores.run, "internal")
        result = await stores.commit(
            TaskCommit(lease=claimed.lease, follow_ups=(follow_up, follow_up))
        )
        assert result.new_tasks == 1

    async def test_a_chain_search_follow_up_coalesces(self, stores: Stores) -> None:
        claimed = await stores.claim()
        await stores.queue.enqueue(chain_search(stores.run, "pending"), max_attempts=MAX_ATTEMPTS)
        trigger = chain_search(stores.run, "trigger")
        result = await stores.commit(TaskCommit(lease=claimed.lease, follow_ups=(trigger,)))
        assert result.new_tasks == 0
        assert (await stores.queue.stats(stores.run)).pending == 1
        with pytest.raises(NotFoundError):
            await stores.queue.get(trigger.id)

    async def test_chain_search_follow_ups_in_one_commit_coalesce(self, stores: Stores) -> None:
        claimed = await stores.claim()
        result = await stores.commit(
            TaskCommit(
                lease=claimed.lease,
                follow_ups=(chain_search(stores.run, "a"), chain_search(stores.run, "b")),
            )
        )
        assert result.new_tasks == 1
        assert (await stores.queue.stats(stores.run)).pending == 1

    async def test_a_chain_search_follow_up_does_not_join_a_running_search(
        self, stores: Stores
    ) -> None:
        # The running search may have read the graph already, so this trigger needs its own.
        claimed = await stores.claim()
        await claim_draft(stores.queue, chain_search(stores.run, "running"))
        result = await stores.commit(
            TaskCommit(lease=claimed.lease, follow_ups=(chain_search(stores.run, "trigger"),))
        )
        assert result.new_tasks == 1

    async def test_a_coalesced_trigger_is_visible_to_a_search_claimed_after_commit(
        self, stores: Stores
    ) -> None:
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        pending = chain_search(stores.run, "pending")
        await stores.queue.enqueue(pending, max_attempts=MAX_ATTEMPTS)
        result = await stores.commit(
            TaskCommit(
                lease=claimed.lease,
                findings=(found,),
                granted=frozenset({DMZ}),
                follow_ups=(chain_search(stores.run, "trigger"),),
            )
        )
        assert result.new_tasks == 0
        search = await stores.queue.claim(stores.run, WORKER_2, lease_duration_s=LEASE_S)
        assert search is not None
        assert search.task.id == pending.id
        assert [f.id for f in (await stores.graph.read_slice(stores.run)).findings] == [found.id]
        assert (await stores.graph.attacker_state(stores.run)).capabilities == {DMZ}

    async def test_a_trigger_racing_a_claim_is_never_lost(self, stores: Stores) -> None:
        # Whichever lands first, a search must start after the commit: either the pending search
        # is claimed later, or it was already running and the trigger made a new pending one.
        claimed = await stores.claim()
        found = await stores.finding(claimed)
        pending = chain_search(stores.run, "pending")
        await stores.queue.enqueue(pending, max_attempts=MAX_ATTEMPTS)
        result, search = await asyncio.gather(
            stores.commit(
                TaskCommit(
                    lease=claimed.lease,
                    findings=(found,),
                    follow_ups=(chain_search(stores.run, "trigger"),),
                )
            ),
            stores.queue.claim(stores.run, WORKER_2, lease_duration_s=LEASE_S),
        )
        stats = await stores.queue.stats(stores.run)
        if result.new_tasks == 1:
            assert search is not None
            assert search.task.id == pending.id
            assert stats.pending == 1
        elif search is None:
            assert stats.pending == 1
        else:
            assert search.task.id == pending.id
            assert stats.pending == 0

    # Forward-only status
    async def test_chain_status_moves_forward(self, stores: Stores) -> None:
        proposer, validator = await stores.claim("a"), await stores.claim("b")
        found = await stores.finding(proposer)
        proposed = make_chain(stores.run, (found.id,))
        validated = make_chain(
            stores.run,
            (found.id,),
            status=ChainStatus.VALIDATED,
            weaknesses=(WeaknessId("w1"),),
            evidence=(found.evidence[0].evidence_id,),
        )
        await stores.commit(TaskCommit(lease=proposer.lease, findings=(found,), chains=(proposed,)))
        await stores.commit(TaskCommit(lease=validator.lease, chains=(validated,)))
        assert await stores.graph.get_chain(stores.run, proposed.id) == validated

    async def test_proposing_a_proposed_chain_again_changes_nothing(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        found = await stores.finding(first)
        proposed = make_chain(stores.run, (found.id,), weaknesses=(WeaknessId("w1"),))
        again = make_chain(stores.run, (found.id,), weaknesses=(WeaknessId("w2"),))
        await stores.commit(TaskCommit(lease=first.lease, findings=(found,), chains=(proposed,)))
        await stores.commit(TaskCommit(lease=second.lease, chains=(again,)))
        assert await stores.graph.get_chain(stores.run, proposed.id) == proposed

    @pytest.mark.parametrize("terminal", [ChainStatus.VALIDATED, ChainStatus.REJECTED])
    async def test_a_decided_chain_never_returns_to_proposed(
        self, stores: Stores, terminal: ChainStatus
    ) -> None:
        decider, proposer = await stores.claim("a"), await stores.claim("b")
        found = await stores.finding(decider)
        decided = make_chain(
            stores.run, (found.id,), status=terminal, weaknesses=(WeaknessId("w1"),)
        )
        await stores.commit(TaskCommit(lease=decider.lease, findings=(found,), chains=(decided,)))
        again = make_chain(stores.run, (found.id,))
        await stores.commit(TaskCommit(lease=proposer.lease, chains=(again,)))
        assert await stores.graph.get_chain(stores.run, decided.id) == decided

    async def test_a_validated_chain_is_not_later_rejected(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        found = await stores.finding(first)
        validated = make_chain(stores.run, (found.id,), status=ChainStatus.VALIDATED)
        rejected = make_chain(stores.run, (found.id,), status=ChainStatus.REJECTED)
        await stores.commit(TaskCommit(lease=first.lease, findings=(found,), chains=(validated,)))
        await stores.commit(TaskCommit(lease=second.lease, chains=(rejected,)))
        assert (await stores.graph.get_chain(stores.run, validated.id)).status is (
            ChainStatus.VALIDATED
        )

    async def test_node_status_moves_forward_only(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        compromised = make_node(stores.run, status=NodeStatus.COMPROMISED)
        await stores.commit(TaskCommit(lease=first.lease, nodes=(compromised,)))
        await stores.commit(
            TaskCommit(lease=second.lease, nodes=(make_node(stores.run, status=NodeStatus.PROBED),))
        )
        graph = await stores.graph.read_slice(stores.run)
        assert [n.status for n in graph.nodes] == [NodeStatus.COMPROMISED]

    async def test_node_status_moves_forward(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        await stores.commit(TaskCommit(lease=first.lease, nodes=(make_node(stores.run),)))
        await stores.commit(
            TaskCommit(lease=second.lease, nodes=(make_node(stores.run, status=NodeStatus.PROBED),))
        )
        graph = await stores.graph.read_slice(stores.run)
        assert [n.status for n in graph.nodes] == [NodeStatus.PROBED]

    # Capabilities and events
    async def test_granted_capabilities_appear_in_attacker_state(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        await stores.commit(TaskCommit(lease=first.lease, granted=frozenset({DMZ})))
        await stores.commit(TaskCommit(lease=second.lease, granted=frozenset({DMZ, ADMIN})))
        assert (await stores.graph.attacker_state(stores.run)).capabilities == {DMZ, ADMIN}

    async def test_commit_events_honor_dedupe_and_stay_in_order(self, stores: Stores) -> None:
        first, second = await stores.claim("a"), await stores.claim("b")
        await stores.events.append(make_event(stores.run, note="before"))
        await stores.commit(
            TaskCommit(
                lease=first.lease,
                events=(
                    make_event(stores.run, dedupe_key="once", note="one"),
                    make_event(stores.run, note="two"),
                    make_event(stores.run, dedupe_key="once", note="dropped"),
                ),
            )
        )
        await stores.commit(
            TaskCommit(
                lease=second.lease,
                events=(make_event(stores.run, dedupe_key="once", note="also dropped"),),
            )
        )
        events = await _visible(stores.events, stores.run, 3)
        assert [e.payload["note"] for e in events] == ["before", "one", "two"]
        assert events[1].tx == events[2].tx
        assert events[0].tx != events[1].tx
