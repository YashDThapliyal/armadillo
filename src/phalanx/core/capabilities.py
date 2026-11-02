"""What an attacker can do next, and what they can eventually do. Pure functions, no I/O."""

from __future__ import annotations

from collections.abc import Iterable

from phalanx.core.types import Capability, Weakness


def applicable(held: frozenset[Capability], weaknesses: Iterable[Weakness]) -> tuple[Weakness, ...]:
    """The weaknesses whose requirements ``held`` satisfies right now, in weakness ID order.

    One step only: it does not follow what those weaknesses would grant. See ``reachable``.
    """
    return tuple(
        sorted(
            (weakness for weakness in weaknesses if weakness.requires <= held),
            key=lambda weakness: weakness.id,
        )
    )


def reachable(
    entry: frozenset[Capability], weaknesses: Iterable[Weakness]
) -> frozenset[Capability]:
    """Everything obtainable from ``entry``: the least fixpoint of applying every weakness.

    Capabilities are never lost, so applying a weakness can only enable more and the closure does
    not depend on order. A cycle adds nothing on its own: its members still need a way in.
    """
    pending = tuple(weaknesses)
    held = entry
    while True:
        ready = applicable(held, pending)
        if not ready:
            return held
        pending = tuple(weakness for weakness in pending if not weakness.requires <= held)
        held = held.union(*(weakness.grants for weakness in ready))
