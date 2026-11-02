"""PostgresGraphStore: the contract suite, then snapshots, ranks, and the first-insert race."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg
import pytest

from contracts.graph_contract import GraphStoreContract
from contracts.helpers import make_edge, make_node, record_finding
from integration.test_uow_postgres import PostgresBackend, make_retrier
from phalanx.core.errors import PermanentError
from phalanx.core.types import Capability, EdgeId, GraphNode, NodeId, NodeStatus, RunId
from phalanx.db import Database
from phalanx.evidence.postgres import PostgresEvidenceStore
from phalanx.graph.postgres import PostgresGraphStore, write_nodes
from phalanx.queue.postgres import PostgresTaskQueue
from phalanx.uow.postgres import PostgresUnitOfWork

RACERS = 16
ROUNDS = 25


class TestPostgresGraphStore(PostgresBackend, GraphStoreContract):
    """Every sentence of the interface, against the real thing."""


class _WriteBetweenStatements:
    """A connection that lets another transaction commit right after its first read."""

    def __init__(self, conn: Any, interloper: Any) -> None:
        self._conn = conn
        self._interloper = interloper
        self.isolation: str | None = None
        self.readonly: bool | None = None

    def transaction(self, *, isolation: str, readonly: bool) -> Any:
        self.isolation, self.readonly = isolation, readonly
        return self._conn.transaction(isolation=isolation, readonly=readonly)

    async def fetch(self, *args: Any) -> Any:
        rows = await self._conn.fetch(*args)
        if self._interloper is not None:
            interloper, self._interloper = self._interloper, None
            await interloper()
        return rows


class _InterruptedDatabase:
    """Hands out one such connection, so a write lands in the middle of a multi-statement read."""

    def __init__(self, real: Database, interloper: Any) -> None:
        self._real = real
        self._interloper = interloper

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[_WriteBetweenStatements]:
        async with self._real.connection() as conn:
            yield _WriteBetweenStatements(conn, self._interloper)


class TestSliceIsASnapshot(PostgresBackend):
    @pytest.mark.parametrize("subject", [None, "web1"])
    async def test_a_commit_between_statements_is_invisible_to_the_slice(
        self,
        database: Database,
        graph: PostgresGraphStore,
        queue: PostgresTaskQueue,
        evidence: PostgresEvidenceStore,
        uow: PostgresUnitOfWork,
        run_id: RunId,
        subject: str | None,
    ) -> None:
        """Force the torn read: after the slice's first query, a new edge and finding commit.

        Read committed would return the new edge, or the finding, beside nodes from before it.
        Compared with the same slice read before the write: nothing changed. Then a plain read
        shows the write did land, so the test cannot pass by the write having failed.
        """
        web, db = make_node(run_id, "web1"), make_node(run_id, "db1")
        await graph.upsert_nodes([web, db])

        async def interloper() -> None:
            await graph.upsert_edges([make_edge(run_id, web, db)])
            await record_finding(queue, evidence, uow, run_id, subject="web1")

        before = await graph.read_slice(run_id, subject=subject)
        interrupted = PostgresGraphStore(
            _InterruptedDatabase(database, interloper),  # type: ignore[arg-type]
            retrier=make_retrier(),
        )
        assert await interrupted.read_slice(run_id, subject=subject) == before

        after = await graph.read_slice(run_id, subject=subject)
        assert len(after.edges) == 1
        assert len(after.findings) == 1

    async def test_a_slice_cannot_write(self, database: Database, run_id: RunId) -> None:
        """The transaction is opened read only, repeatable read, on the real server."""
        async with (
            database.connection() as conn,
            conn.transaction(isolation="repeatable_read", readonly=True),
        ):
            assert await conn.fetchval("SHOW transaction_isolation") == "repeatable read"
            with pytest.raises(asyncpg.ReadOnlySQLTransactionError):
                await conn.execute("UPDATE runs SET seed = 0 WHERE id = $1", run_id)


class TestNodeMerge(PostgresBackend):
    @pytest.mark.parametrize("first", list(NodeStatus))
    @pytest.mark.parametrize("second", list(NodeStatus))
    async def test_the_sql_ranks_agree_with_the_enum_for_every_pair(
        self, graph: PostgresGraphStore, run_id: RunId, first: NodeStatus, second: NodeStatus
    ) -> None:
        await graph.upsert_nodes([make_node(run_id, status=first)])
        await graph.upsert_nodes([make_node(run_id, status=second)])
        stored = (await graph.read_slice(run_id)).nodes[0].status
        assert stored is max(first, second, key=lambda status: status.rank)

    async def test_a_known_zone_is_kept_and_an_unknown_one_learned(
        self, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        await graph.upsert_nodes([make_node(run_id)])
        await graph.upsert_nodes([make_node(run_id, zone="dmz")])
        await graph.upsert_nodes([make_node(run_id, zone="other")])
        assert [n.zone for n in (await graph.read_slice(run_id)).nodes] == ["dmz"]

    async def test_a_lower_status_can_still_teach_the_zone(
        self, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        await graph.upsert_nodes([make_node(run_id, status=NodeStatus.COMPROMISED)])
        await graph.upsert_nodes([make_node(run_id, zone="dmz")])
        stored = (await graph.read_slice(run_id)).nodes[0]
        assert (stored.status, stored.zone) == (NodeStatus.COMPROMISED, "dmz")

    async def test_a_node_id_owned_by_another_run_is_refused_and_that_run_untouched(
        self, graph: PostgresGraphStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        theirs = make_node(other_run_id)
        await graph.upsert_nodes([theirs])
        forged = GraphNode(
            id=theirs.id,
            run_id=run_id,
            kind=theirs.kind,
            label=theirs.label,
            status=NodeStatus.COMPROMISED,
        )
        with pytest.raises(PermanentError):
            await graph.upsert_nodes([forged])
        assert (await graph.read_slice(other_run_id)).nodes == (theirs,)
        assert (await graph.read_slice(run_id)).nodes == ()

    async def test_batches_in_opposite_orders_take_locks_in_one_order(self, run_id: RunId) -> None:
        one, two = make_node(run_id, "one"), make_node(run_id, "two")
        order: list[NodeId] = []

        class Recording:
            async def fetchval(self, _: str, *row: Any) -> Any:
                order.append(row[0])
                return row[0]

        await write_nodes(Recording(), [one, two])  # type: ignore[arg-type]
        ascending = list(order)
        order.clear()
        await write_nodes(Recording(), [two, one])  # type: ignore[arg-type]
        assert order == ascending == sorted(ascending)


class TestEdgeIdentity(PostgresBackend):
    async def test_an_edge_id_reused_for_a_different_edge_is_refused(
        self, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        src, dst, third = make_node(run_id, "a"), make_node(run_id, "b"), make_node(run_id, "c")
        await graph.upsert_nodes([src, dst, third])
        edge = make_edge(run_id, src, dst)
        await graph.upsert_edges([edge])
        moved = edge.model_copy(update={"dst": third.id})
        with pytest.raises(PermanentError):
            await graph.upsert_edges([moved])
        assert (await graph.read_slice(run_id)).edges == (edge,)

    async def test_an_id_reused_in_another_run_writes_nothing(
        self, graph: PostgresGraphStore, run_id: RunId, other_run_id: RunId
    ) -> None:
        here_a, here_b = make_node(run_id, "a"), make_node(run_id, "b")
        there_a, there_b = make_node(other_run_id, "a"), make_node(other_run_id, "b")
        await graph.upsert_nodes([here_a, here_b])
        await graph.upsert_nodes([there_a, there_b])
        edge = make_edge(other_run_id, there_a, there_b)
        await graph.upsert_edges([edge])
        forged = make_edge(run_id, here_a, here_b).model_copy(update={"id": EdgeId(edge.id)})
        with pytest.raises(PermanentError):
            await graph.upsert_edges([forged])
        assert (await graph.read_slice(run_id)).edges == ()


class TestFirstInsertRace(PostgresBackend):
    """The race in the module note, as a stress test. A conflict target would raise here often."""

    async def test_many_writers_creating_one_node_never_fail(
        self, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        for round_number in range(ROUNDS):
            node = make_node(run_id, f"node-{round_number}")
            await asyncio.gather(*(graph.upsert_nodes([node]) for _ in range(RACERS)))
        assert len((await graph.read_slice(run_id)).nodes) == ROUNDS

    async def test_many_writers_creating_one_edge_never_fail(
        self, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        src = make_node(run_id, "src")
        destinations = [make_node(run_id, f"dst-{n}") for n in range(ROUNDS)]
        await graph.upsert_nodes([src, *destinations])
        for destination in destinations:
            edge = make_edge(run_id, src, destination)
            await asyncio.gather(*(graph.upsert_edges([edge]) for _ in range(RACERS)))
        assert len((await graph.read_slice(run_id)).edges) == ROUNDS

    async def test_many_writers_granting_one_capability_never_fail(
        self, graph: PostgresGraphStore, run_id: RunId
    ) -> None:
        capability = frozenset({Capability("network:dmz")})
        await asyncio.gather(*(graph.grant(run_id, capability) for _ in range(RACERS)))
        assert (await graph.attacker_state(run_id)).capabilities == capability
