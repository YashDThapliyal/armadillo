"""An in-memory ``GraphStore``. Reads sort by ID, the same stable order every time."""

from __future__ import annotations

from collections.abc import Sequence

from phalanx.core.errors import NotFoundError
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
from phalanx.graph.interface import GraphStore
from phalanx.uow.memory import (
    MemoryState,
    add_capabilities,
    check_edges,
    check_nodes,
    insert_edge,
    merge_node,
    require_run,
)


class MemoryGraphStore(GraphStore):
    """Reads and run seeding over the shared state. Results arrive through the unit of work."""

    def __init__(self, state: MemoryState) -> None:
        self._state = state

    async def upsert_nodes(self, nodes: Sequence[GraphNode]) -> None:
        async with self._state.transaction():
            check_nodes(self._state, nodes)
            for node in nodes:
                merge_node(self._state, node)

    async def upsert_edges(self, edges: Sequence[GraphEdge]) -> None:
        async with self._state.transaction():
            check_edges(self._state, edges)
            for edge in edges:
                insert_edge(self._state, edge)

    async def grant(self, run_id: RunId, capabilities: frozenset[Capability]) -> None:
        async with self._state.transaction():
            require_run(self._state, run_id)
            add_capabilities(self._state, run_id, capabilities)

    async def attacker_state(self, run_id: RunId) -> AttackerState:
        async with self._state.transaction():
            held = self._state.capabilities.get(run_id, frozenset())
            return AttackerState(capabilities=held)

    async def read_slice(self, run_id: RunId, *, subject: str | None = None) -> GraphSlice:
        async with self._state.transaction():
            if subject is None:
                return GraphSlice(
                    nodes=self._run_nodes(run_id),
                    edges=self._run_edges(run_id),
                    findings=self._run_findings(run_id),
                )
            return self._subject_slice(run_id, subject)

    def _subject_slice(self, run_id: RunId, subject: str) -> GraphSlice:
        """The subject's findings, its nodes by label, their edges, and those edges' other ends."""
        anchors = {node.id for node in self._run_nodes(run_id) if node.label == subject}
        edges = tuple(e for e in self._run_edges(run_id) if {e.src, e.dst} & anchors)
        reached = anchors | {endpoint for edge in edges for endpoint in (edge.src, edge.dst)}
        return GraphSlice(
            nodes=tuple(node for node in self._run_nodes(run_id) if node.id in reached),
            edges=edges,
            findings=tuple(f for f in self._run_findings(run_id) if f.subject == subject),
        )

    async def findings(self, run_id: RunId) -> tuple[Finding, ...]:
        async with self._state.transaction():
            return self._run_findings(run_id)

    async def get_chain(self, run_id: RunId, chain_id: ChainId) -> Chain:
        async with self._state.transaction():
            chain = self._state.chains.get(chain_id)
            if chain is None or chain.run_id != run_id:
                raise NotFoundError(f"chain {chain_id} does not exist in run {run_id}")
            return chain

    async def chains(self, run_id: RunId) -> tuple[Chain, ...]:
        async with self._state.transaction():
            in_run = (c for c in self._state.chains.values() if c.run_id == run_id)
            return tuple(sorted(in_run, key=lambda chain: chain.id))

    def _run_nodes(self, run_id: RunId) -> tuple[GraphNode, ...]:
        in_run = (n for n in self._state.nodes.values() if n.run_id == run_id)
        return tuple(sorted(in_run, key=lambda node: node.id))

    def _run_edges(self, run_id: RunId) -> tuple[GraphEdge, ...]:
        in_run = (e for e in self._state.edges.values() if e.run_id == run_id)
        return tuple(sorted(in_run, key=lambda edge: edge.id))

    def _run_findings(self, run_id: RunId) -> tuple[Finding, ...]:
        in_run = (f for f in self._state.findings.values() if f.run_id == run_id)
        return tuple(sorted(in_run, key=lambda finding: finding.id))
