"""The attack graph: reads, seeding, and the row writes the unit of work shares.

Why every insert says ``ON CONFLICT DO NOTHING`` with no conflict target, followed by a separate
merge: these tables have several unique indexes. A targeted ``ON CONFLICT`` handles only its own
index, so two writers racing to create one row can collide on another index and fail with a
unique violation. Sixteen writers creating one row hit this about one time in ten when measured
against Postgres 16, and ``DO UPDATE`` cannot go without a target. With no target every unique index
is an arbiter and the race cannot raise. The price is that a conflict no longer says which index
fired, so each merge then checks that the existing row really has this identity.

Batches are written in ID order, so two writers holding overlapping rows cannot deadlock.
Ordering by the "C" collation makes reads the same on every server, whatever its locale.
"""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import asyncpg

from phalanx.core.errors import NotFoundError, PermanentError
from phalanx.core.types import (
    AttackerState,
    Capability,
    Chain,
    ChainId,
    Finding,
    GraphEdge,
    GraphNode,
    GraphSlice,
    RunId,
)
from phalanx.db import Database, DbConnection, Retrier
from phalanx.graph.interface import GraphStore

_INSERT_NODE = """
INSERT INTO graph_nodes (id, run_id, kind, label, status, zone)
VALUES ($1, $2, $3, $4, $5, $6)
ON CONFLICT DO NOTHING
RETURNING id
"""

# Runs after the row lock is held, on the latest committed row, so concurrent writers cannot move a
# status backward whatever order they commit in. The array is NodeStatus's order, pinned by a test.
_MERGE_NODE = """
UPDATE graph_nodes
SET status = CASE
        WHEN array_position(ARRAY['discovered', 'probed', 'compromised'], $5::text)
             > array_position(ARRAY['discovered', 'probed', 'compromised'], status)
        THEN $5::text
        ELSE status
    END,
    zone = COALESCE(zone, $6),
    updated_at = now()
WHERE id = $1 AND run_id = $2 AND kind = $3 AND label = $4
RETURNING id
"""

_INSERT_EDGE = """
INSERT INTO graph_edges (id, run_id, kind, src, dst)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT DO NOTHING
RETURNING id
"""

_SAME_EDGE = """
SELECT id FROM graph_edges WHERE id = $1 AND run_id = $2 AND kind = $3 AND src = $4 AND dst = $5
"""

_GRANT = """
INSERT INTO attacker_capabilities (run_id, capability)
SELECT $1, capability FROM unnest($2::text[]) AS capability
ON CONFLICT DO NOTHING
"""

_ATTACKER_STATE = "SELECT capability FROM attacker_capabilities WHERE run_id = $1"

_NODE_COLUMNS = "id, run_id, kind, label, status, zone"
_RUN_NODES = f"""
SELECT {_NODE_COLUMNS} FROM graph_nodes WHERE run_id = $1 ORDER BY id COLLATE "C"
"""  # noqa: S608 - a constant column list
_SUBJECT_NODES = f"""
SELECT {_NODE_COLUMNS}
FROM graph_nodes
WHERE run_id = $1 AND (label = $2 OR id = ANY($3::text[]))
ORDER BY id COLLATE "C"
"""  # noqa: S608 - a constant column list

_RUN_EDGES = """
SELECT id, run_id, kind, src, dst FROM graph_edges WHERE run_id = $1 ORDER BY id COLLATE "C"
"""
_SUBJECT_EDGES = """
SELECT id, run_id, kind, src, dst
FROM graph_edges
WHERE run_id = $1
  AND (src IN (SELECT id FROM graph_nodes WHERE run_id = $1 AND label = $2)
       OR dst IN (SELECT id FROM graph_nodes WHERE run_id = $1 AND label = $2))
ORDER BY id COLLATE "C"
"""

# One statement is one snapshot, so a finding always reads with all of its citations.
_FINDINGS = """
SELECT f.id, f.run_id, f.reported_by, f.kind, f.subject, f.key, f.title, f.detail,
       f.requires, f.grants, f.replay, f.relations,
       (SELECT jsonb_agg(jsonb_build_object('evidence_id', c.evidence_id, 'quote', c.quote)
                         ORDER BY c.evidence_id COLLATE "C", c.quote COLLATE "C")
        FROM finding_evidence c
        WHERE c.finding_id = f.id) AS evidence
FROM findings f
WHERE f.run_id = $1 AND ($2::text IS NULL OR f.subject = $2)
ORDER BY f.id COLLATE "C"
"""

_CHAINS = """
SELECT c.id, c.run_id, c.target, c.status, c.weaknesses, c.evidence,
       (SELECT jsonb_agg(jsonb_build_object('finding_id', h.finding_id, 'call', h.call,
                                            'requires', h.requires, 'grants', h.grants)
                         ORDER BY h.position)
        FROM chain_hops h
        WHERE h.chain_id = c.id) AS hops
FROM chains c
WHERE c.run_id = $1 AND ($2::text IS NULL OR c.id = $2)
ORDER BY c.id COLLATE "C"
"""


async def write_nodes(conn: DbConnection, nodes: Sequence[GraphNode]) -> None:
    """Insert or merge, on the caller's transaction. A batch may repeat a node."""
    for node in sorted(nodes, key=lambda n: n.id):
        row = (node.id, node.run_id, node.kind.value, node.label, node.status.value, node.zone)
        if await conn.fetchval(_INSERT_NODE, *row) is not None:
            continue
        if await conn.fetchval(_MERGE_NODE, *row) is None:
            raise PermanentError(f"node {node.id} conflicts with a different stored node")


async def write_edges(conn: DbConnection, edges: Sequence[GraphEdge]) -> None:
    """Insert on the caller's transaction. A missing endpoint fails its foreign key."""
    for edge in sorted(edges, key=lambda e: e.id):
        row = (edge.id, edge.run_id, edge.kind.value, edge.src, edge.dst)
        if await conn.fetchval(_INSERT_EDGE, *row) is not None:
            continue
        if await conn.fetchval(_SAME_EDGE, *row) is None:
            raise PermanentError(f"edge {edge.id} conflicts with a different stored edge")


async def write_capabilities(
    conn: DbConnection, run_id: RunId, capabilities: frozenset[Capability]
) -> None:
    if capabilities:
        await conn.execute(_GRANT, run_id, sorted(capability.root for capability in capabilities))


def _decoded(row: asyncpg.Record, *json_columns: str) -> dict[str, Any]:
    return {**dict(row), **{column: json.loads(row[column]) for column in json_columns}}


def _finding(row: asyncpg.Record) -> Finding:
    return Finding.model_validate(
        _decoded(row, "requires", "grants", "replay", "relations", "evidence")
    )


def _chain(row: asyncpg.Record) -> Chain:
    return Chain.model_validate(_decoded(row, "weaknesses", "evidence", "hops"))


async def _whole_graph(conn: DbConnection, run_id: RunId) -> GraphSlice:
    nodes = await conn.fetch(_RUN_NODES, run_id)
    edges = await conn.fetch(_RUN_EDGES, run_id)
    findings = await conn.fetch(_FINDINGS, run_id, None)
    return _slice(nodes, edges, findings)


async def _about_subject(conn: DbConnection, run_id: RunId, subject: str) -> GraphSlice:
    """The subject's findings, its nodes by label, their edges, and those edges' other ends."""
    edges = await conn.fetch(_SUBJECT_EDGES, run_id, subject)
    endpoints = sorted({node for edge in edges for node in (edge["src"], edge["dst"])})
    nodes = await conn.fetch(_SUBJECT_NODES, run_id, subject, endpoints)
    findings = await conn.fetch(_FINDINGS, run_id, subject)
    return _slice(nodes, edges, findings)


def _slice(
    nodes: list[asyncpg.Record], edges: list[asyncpg.Record], findings: list[asyncpg.Record]
) -> GraphSlice:
    return GraphSlice(
        nodes=tuple(GraphNode.model_validate(dict(row)) for row in nodes),
        edges=tuple(GraphEdge.model_validate(dict(row)) for row in edges),
        findings=tuple(_finding(row) for row in findings),
    )


class PostgresGraphStore(GraphStore):
    """Reads and run seeding. Agent results arrive through the unit of work."""

    def __init__(self, database: Database, *, retrier: Retrier) -> None:
        self._db = database
        self._retrier = retrier

    async def _read[T](self, query: Callable[[DbConnection], Awaitable[T]]) -> T:
        async def attempt() -> T:
            async with self._db.connection() as conn:
                return await query(conn)

        return await self._retrier.run(attempt)

    async def _write(self, statements: Callable[[DbConnection], Awaitable[None]]) -> None:
        """Retried safely, because every write here is idempotent."""

        async def attempt() -> None:
            async with self._db.transaction() as conn:
                await statements(conn)

        await self._retrier.run(attempt)

    async def upsert_nodes(self, nodes: Sequence[GraphNode]) -> None:
        await self._write(lambda conn: write_nodes(conn, nodes))

    async def upsert_edges(self, edges: Sequence[GraphEdge]) -> None:
        await self._write(lambda conn: write_edges(conn, edges))

    async def grant(self, run_id: RunId, capabilities: frozenset[Capability]) -> None:
        await self._write(lambda conn: write_capabilities(conn, run_id, capabilities))

    async def attacker_state(self, run_id: RunId) -> AttackerState:
        rows = await self._read(lambda conn: conn.fetch(_ATTACKER_STATE, run_id))
        return AttackerState(capabilities=frozenset(Capability(row["capability"]) for row in rows))

    async def read_slice(self, run_id: RunId, *, subject: str | None = None) -> GraphSlice:
        """Several statements in one read-only REPEATABLE READ transaction: one true snapshot."""

        async def attempt() -> GraphSlice:
            async with (
                self._db.connection() as conn,
                conn.transaction(isolation="repeatable_read", readonly=True),
            ):
                if subject is None:
                    return await _whole_graph(conn, run_id)
                return await _about_subject(conn, run_id, subject)

        return await self._retrier.run(attempt)

    async def findings(self, run_id: RunId) -> tuple[Finding, ...]:
        rows = await self._read(lambda conn: conn.fetch(_FINDINGS, run_id, None))
        return tuple(_finding(row) for row in rows)

    async def get_chain(self, run_id: RunId, chain_id: ChainId) -> Chain:
        row = await self._read(lambda conn: conn.fetchrow(_CHAINS, run_id, chain_id))
        if row is None:
            raise NotFoundError(f"chain {chain_id} does not exist in run {run_id}")
        return _chain(row)

    async def chains(self, run_id: RunId) -> tuple[Chain, ...]:
        rows = await self._read(lambda conn: conn.fetch(_CHAINS, run_id, None))
        return tuple(_chain(row) for row in rows)
