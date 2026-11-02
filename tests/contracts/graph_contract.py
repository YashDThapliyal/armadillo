"""What every ``GraphStore`` must do: idempotent seeding, forward-only status, stable reads."""

from __future__ import annotations

import asyncio
from itertools import pairwise

import pytest

from contracts.helpers import (
    MAX_ATTEMPTS,
    RunFixtures,
    claim_draft,
    make_chain,
    make_edge,
    make_node,
    recon,
    record_finding,
)
from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import (
    AttackerState,
    Capability,
    ChainId,
    ChainStatus,
    EdgeId,
    GraphSlice,
    NodeId,
    NodeStatus,
    RunId,
)
from phalanx.evidence.interface import EvidenceStore
from phalanx.graph.interface import GraphStore
from phalanx.queue.interface import TaskQueue
from phalanx.uow.interface import TaskCommit, UnitOfWork

DMZ = Capability("network:dmz")
ADMIN = Capability("account:admin")
LABELS = ("m", "z", "a", "q")


class GraphStoreContract(RunFixtures):
    """Subclass and supply ``graph``, ``run_store``, and, for findings and chains, which only a
    commit can write, ``uow``, ``queue``, and ``evidence``, all sharing one backing store."""

    @pytest.fixture
    def graph(self) -> GraphStore:
        raise NotImplementedError

    @pytest.fixture
    def uow(self) -> UnitOfWork:
        raise NotImplementedError

    @pytest.fixture
    def queue(self) -> TaskQueue:
        raise NotImplementedError

    @pytest.fixture
    def evidence(self) -> EvidenceStore:
        raise NotImplementedError

    # Nodes
    async def test_upsert_nodes_is_idempotent(self, graph: GraphStore, run_id: RunId) -> None:
        node = make_node(run_id, zone="dmz")
        await graph.upsert_nodes([node])
        await graph.upsert_nodes([node])
        assert (await graph.read_slice(run_id)).nodes == (node,)

    async def test_status_moves_forward(self, graph: GraphStore, run_id: RunId) -> None:
        await graph.upsert_nodes([make_node(run_id)])
        await graph.upsert_nodes([make_node(run_id, status=NodeStatus.COMPROMISED)])
        graph_slice = await graph.read_slice(run_id)
        assert [n.status for n in graph_slice.nodes] == [NodeStatus.COMPROMISED]

    async def test_status_never_moves_backward(self, graph: GraphStore, run_id: RunId) -> None:
        await graph.upsert_nodes([make_node(run_id, status=NodeStatus.COMPROMISED)])
        await graph.upsert_nodes([make_node(run_id, status=NodeStatus.DISCOVERED)])
        graph_slice = await graph.read_slice(run_id)
        assert [n.status for n in graph_slice.nodes] == [NodeStatus.COMPROMISED]

    async def test_concurrent_writers_cannot_move_status_backward(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        ordered = (NodeStatus.COMPROMISED, NodeStatus.PROBED, NodeStatus.DISCOVERED)
        await asyncio.gather(
            *(graph.upsert_nodes([make_node(run_id, status=status)]) for status in ordered)
        )
        graph_slice = await graph.read_slice(run_id)
        assert [n.status for n in graph_slice.nodes] == [NodeStatus.COMPROMISED]

    async def test_one_batch_may_repeat_a_node(self, graph: GraphStore, run_id: RunId) -> None:
        await graph.upsert_nodes([make_node(run_id, status=NodeStatus.PROBED), make_node(run_id)])
        graph_slice = await graph.read_slice(run_id)
        assert [n.status for n in graph_slice.nodes] == [NodeStatus.PROBED]

    async def test_a_merge_with_no_zone_keeps_the_zone(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        await graph.upsert_nodes([make_node(run_id, zone="dmz")])
        await graph.upsert_nodes([make_node(run_id, status=NodeStatus.PROBED)])
        assert [n.zone for n in (await graph.read_slice(run_id)).nodes] == ["dmz"]

    async def test_a_second_id_for_one_identity_is_refused_atomically(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        node = make_node(run_id)
        await graph.upsert_nodes([node])
        impostor = node.model_copy(update={"id": NodeId("not-the-derived-id")})
        with pytest.raises(PermanentError):
            await graph.upsert_nodes([make_node(run_id, "fresh"), impostor])
        assert (await graph.read_slice(run_id)).nodes == (node,)

    async def test_one_id_for_a_second_identity_is_refused_atomically(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        node = make_node(run_id)
        await graph.upsert_nodes([node])
        relabeled = node.model_copy(update={"label": "another-label"})
        with pytest.raises(PermanentError) as refused:
            await graph.upsert_nodes([make_node(run_id, "fresh"), relabeled])
        assert refused.type is PermanentError
        assert (await graph.read_slice(run_id)).nodes == (node,)

    async def test_one_batch_may_not_give_one_id_two_identities(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        node = make_node(run_id)
        relabeled = node.model_copy(update={"label": "another-label"})
        with pytest.raises(PermanentError) as refused:
            await graph.upsert_nodes([node, relabeled])
        assert refused.type is PermanentError
        assert (await graph.read_slice(run_id)).nodes == ()

    async def test_a_node_id_held_by_another_run_is_refused(
        self, graph: GraphStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        theirs = make_node(other_run_id)
        await graph.upsert_nodes([theirs])
        forged = theirs.model_copy(update={"run_id": run_id})
        with pytest.raises(PermanentError) as refused:
            await graph.upsert_nodes([forged])
        assert refused.type is PermanentError
        assert (await graph.read_slice(run_id)).nodes == ()
        assert (await graph.read_slice(other_run_id)).nodes == (theirs,)

    async def test_nodes_for_an_unknown_run_are_refused(self, graph: GraphStore) -> None:
        with pytest.raises(NotFoundError):
            await graph.upsert_nodes([make_node(RunId("no-such-run"))])

    # Edges
    async def test_upsert_edges_is_idempotent(self, graph: GraphStore, run_id: RunId) -> None:
        src, dst = make_node(run_id, "web1"), make_node(run_id, "db1")
        edge = make_edge(run_id, src, dst)
        await graph.upsert_nodes([src, dst])
        await graph.upsert_edges([edge, edge])
        await graph.upsert_edges([edge])
        assert (await graph.read_slice(run_id)).edges == (edge,)

    async def test_one_edge_id_for_a_second_identity_is_refused_atomically(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        src, dst, third = make_node(run_id, "a"), make_node(run_id, "b"), make_node(run_id, "c")
        await graph.upsert_nodes([src, dst, third])
        edge = make_edge(run_id, src, dst)
        await graph.upsert_edges([edge])
        moved = edge.model_copy(update={"dst": third.id})
        with pytest.raises(PermanentError) as refused:
            await graph.upsert_edges([make_edge(run_id, dst, third), moved])
        assert refused.type is PermanentError
        assert (await graph.read_slice(run_id)).edges == (edge,)

    async def test_one_batch_may_not_give_one_edge_id_two_identities(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        src, dst, third = make_node(run_id, "a"), make_node(run_id, "b"), make_node(run_id, "c")
        await graph.upsert_nodes([src, dst, third])
        edge = make_edge(run_id, src, dst)
        moved = edge.model_copy(update={"dst": third.id})
        with pytest.raises(PermanentError) as refused:
            await graph.upsert_edges([edge, moved])
        assert refused.type is PermanentError
        assert (await graph.read_slice(run_id)).edges == ()

    async def test_missing_endpoint_raises_and_writes_nothing(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        src, dst = make_node(run_id, "web1"), make_node(run_id, "db1")
        await graph.upsert_nodes([src, dst])
        missing = make_node(run_id, "never-written")
        with pytest.raises(NotFoundError):
            await graph.upsert_edges([make_edge(run_id, src, dst), make_edge(run_id, src, missing)])
        assert (await graph.read_slice(run_id)).edges == ()

    async def test_an_endpoint_in_another_run_counts_as_missing(
        self, graph: GraphStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        here, there = make_node(run_id, "web1"), make_node(other_run_id, "web1")
        await graph.upsert_nodes([here])
        await graph.upsert_nodes([there])
        with pytest.raises(NotFoundError):
            await graph.upsert_edges([make_edge(run_id, here, there)])

    async def test_a_second_id_for_one_edge_is_refused(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        src, dst = make_node(run_id, "web1"), make_node(run_id, "db1")
        edge = make_edge(run_id, src, dst)
        await graph.upsert_nodes([src, dst])
        await graph.upsert_edges([edge])
        impostor = edge.model_copy(update={"id": EdgeId("not-the-derived-id")})
        with pytest.raises(PermanentError):
            await graph.upsert_edges([impostor])
        assert (await graph.read_slice(run_id)).edges == (edge,)

    # Capabilities
    async def test_a_new_run_holds_nothing(self, graph: GraphStore, run_id: RunId) -> None:
        assert await graph.attacker_state(run_id) == AttackerState()

    async def test_grant_is_idempotent_and_additive(self, graph: GraphStore, run_id: RunId) -> None:
        await graph.grant(run_id, frozenset({DMZ}))
        await graph.grant(run_id, frozenset({DMZ}))
        await graph.grant(run_id, frozenset({ADMIN}))
        assert (await graph.attacker_state(run_id)).capabilities == {DMZ, ADMIN}

    async def test_grants_are_scoped_to_the_run(
        self, graph: GraphStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        await graph.grant(run_id, frozenset({DMZ}))
        assert await graph.attacker_state(other_run_id) == AttackerState()

    async def test_grant_for_an_unknown_run_is_refused(self, graph: GraphStore) -> None:
        with pytest.raises(NotFoundError):
            await graph.grant(RunId("no-such-run"), frozenset({DMZ}))

    # Slices
    async def test_whole_graph_slice(
        self,
        graph: GraphStore,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: UnitOfWork,
        run_id: RunId,
        other_run_id: RunId,
    ) -> None:
        src, dst = make_node(run_id, "web1"), make_node(run_id, "db1")
        edge = make_edge(run_id, src, dst)
        await graph.upsert_nodes([src, dst])
        await graph.upsert_edges([edge])
        await graph.upsert_nodes([make_node(other_run_id, "elsewhere")])
        found = await record_finding(queue, evidence, uow, run_id)
        whole = await graph.read_slice(run_id)
        assert {n.id for n in whole.nodes} == {src.id, dst.id}
        assert whole.edges == (edge,)
        assert whole.findings == (found,)

    async def test_subject_slice_returns_that_subject_and_what_touches_it(
        self,
        graph: GraphStore,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: UnitOfWork,
        run_id: RunId,
    ) -> None:
        web, db = make_node(run_id, "web1"), make_node(run_id, "db1")
        far, farther = make_node(run_id, "far"), make_node(run_id, "farther")
        touching, unrelated = make_edge(run_id, web, db), make_edge(run_id, far, farther)
        await graph.upsert_nodes([web, db, far, farther])
        await graph.upsert_edges([touching, unrelated])
        found = await record_finding(queue, evidence, uow, run_id, subject="web1")
        await record_finding(queue, evidence, uow, run_id, subject="db1", key="other")
        narrow = await graph.read_slice(run_id, subject="web1")
        assert narrow.findings == (found,)
        assert web.id in {n.id for n in narrow.nodes}
        assert narrow.edges == (touching,)
        node_ids = {n.id for n in narrow.nodes}
        assert far.id not in node_ids
        assert farther.id not in node_ids
        assert all({e.src, e.dst} <= node_ids for e in narrow.edges)

    async def test_an_unknown_subject_slice_is_empty(
        self, graph: GraphStore, run_id: RunId
    ) -> None:
        await graph.upsert_nodes([make_node(run_id)])
        assert await graph.read_slice(run_id, subject="nothing-here") == GraphSlice()

    async def test_slices_are_stable_across_reads_and_updates(
        self,
        graph: GraphStore,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: UnitOfWork,
        run_id: RunId,
    ) -> None:
        nodes = [make_node(run_id, label) for label in LABELS]
        await graph.upsert_nodes(nodes)
        await graph.upsert_edges([make_edge(run_id, a, b) for a, b in pairwise(nodes)])
        for label in LABELS:
            await record_finding(queue, evidence, uow, run_id, subject=label, key=label)
        first = await graph.read_slice(run_id)
        assert await graph.read_slice(run_id) == first
        # An updated row must not move, which a query with no ORDER BY would let it do.
        await graph.upsert_nodes([make_node(run_id, LABELS[0], status=NodeStatus.PROBED)])
        updated = await graph.read_slice(run_id)
        assert [n.id for n in updated.nodes] == [n.id for n in first.nodes]
        assert updated.edges == first.edges
        assert updated.findings == first.findings

    # Findings
    async def test_findings_are_scoped_to_the_run_and_stable(
        self,
        graph: GraphStore,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: UnitOfWork,
        run_id: RunId,
        other_run_id: RunId,
    ) -> None:
        for label in LABELS:
            await record_finding(queue, evidence, uow, run_id, subject=label, key=label)
        await record_finding(queue, evidence, uow, other_run_id, subject="elsewhere")
        first = await graph.findings(run_id)
        assert {f.subject for f in first} == set(LABELS)
        assert await graph.findings(run_id) == first

    # Chains
    async def test_chains_read_back_scoped_and_in_a_stable_order(
        self,
        graph: GraphStore,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: UnitOfWork,
        run_id: RunId,
        other_run_id: RunId,
    ) -> None:
        founds = [
            await record_finding(queue, evidence, uow, run_id, subject=label, key=label)
            for label in LABELS
        ]
        chains = [make_chain(run_id, (found.id,)) for found in founds]
        claimed = await claim_draft(queue, recon(run_id, "chainer"))
        await uow.commit(TaskCommit(lease=claimed.lease, chains=tuple(chains)), max_attempts=1)
        first = await graph.chains(run_id)
        assert {c.id for c in first} == {c.id for c in chains}
        assert await graph.get_chain(run_id, chains[0].id) == chains[0]
        assert await graph.chains(other_run_id) == ()

        decided = make_chain(run_id, (founds[0].id,), status=ChainStatus.VALIDATED)
        later = await claim_draft(queue, recon(run_id, "validator"))
        await uow.commit(
            TaskCommit(lease=later.lease, chains=(decided,)), max_attempts=MAX_ATTEMPTS
        )
        assert [c.id for c in await graph.chains(run_id)] == [c.id for c in first]

    async def test_get_chain_of_unknown_id_raises(self, graph: GraphStore, run_id: RunId) -> None:
        with pytest.raises(NotFoundError):
            await graph.get_chain(run_id, ChainId("no-such-chain"))

    async def test_get_chain_from_another_run_raises(
        self,
        graph: GraphStore,
        queue: TaskQueue,
        evidence: EvidenceStore,
        uow: UnitOfWork,
        run_id: RunId,
        other_run_id: RunId,
    ) -> None:
        found = await record_finding(queue, evidence, uow, run_id)
        chain = make_chain(run_id, (found.id,))
        claimed = await claim_draft(queue, recon(run_id, "chainer"))
        await uow.commit(TaskCommit(lease=claimed.lease, chains=(chain,)), max_attempts=1)
        with pytest.raises(NotFoundError):
            await graph.get_chain(other_run_id, chain.id)
