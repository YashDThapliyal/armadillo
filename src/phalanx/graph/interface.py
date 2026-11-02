"""The blackboard contract: one shared attack graph that agents read slices of."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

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


class GraphStore(Protocol):
    """Reads, plus upserts for run seeding. Agent results are written through ``UnitOfWork``."""

    async def upsert_nodes(self, nodes: Sequence[GraphNode]) -> None:
        """Insert or merge nodes atomically. Idempotent.

        Status merges forward only: a node never moves from compromised back to discovered, no
        matter what order concurrent writers commit in.
        """
        ...

    async def upsert_edges(self, edges: Sequence[GraphEdge]) -> None:
        """Insert edges atomically. Idempotent. Raises ``NotFoundError`` on a missing endpoint."""
        ...

    async def grant(self, run_id: RunId, capabilities: frozenset[Capability]) -> None:
        """Add capabilities to the attacker's state atomically. Idempotent. Used to seed a run."""
        ...

    async def attacker_state(self, run_id: RunId) -> AttackerState:
        """Every capability granted so far, from committed results only."""
        ...

    async def read_slice(self, run_id: RunId, *, subject: str | None = None) -> GraphSlice:
        """Read a consistent slice from one snapshot, in a stable order.

        With ``subject``, returns the findings about that subject and the nodes and edges touching
        them. Without it, returns the whole graph.
        """
        ...

    async def findings(self, run_id: RunId) -> tuple[Finding, ...]:
        """Every finding in the run, in a stable order, with all merged evidence citations."""
        ...

    async def get_chain(self, run_id: RunId, chain_id: ChainId) -> Chain:
        """Read a chain. Raises ``NotFoundError`` if it does not exist."""
        ...

    async def chains(self, run_id: RunId) -> tuple[Chain, ...]:
        """Every chain in the run, in a stable order."""
        ...
