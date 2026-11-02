"""Chain search: the exact ground truth of how an attacker gets from entry to a target.

Definitions used throughout:

- A **chain** is an ordered sequence of distinct weaknesses (distinct by ID) where each step's
  ``requires`` is satisfied by the entry capabilities plus the grants of the steps before it, and
  the target is held after the last step. The target must not already be in entry: an attacker who
  holds it has nothing to chain to, so no sequence, empty or not, is a chain to it.
- A set of weaknesses **works** if some ordering of it is a chain. Capabilities are never lost, so
  running a step early never blocks a later one, and the order only matters for feasibility.
- A chain is **irredundant** if removing any one step leaves a set that does not work. This is
  judged on the set, in any ordering, not on the one ordering shown. It also implies that no proper
  subset of any size works: if a working set contains a smaller working set, then the last extra
  step in its ordering can go on its own, because nothing the smaller set needs depends on it.
- Each irredundant working set is **one** chain, written in its canonical form: the
  lexicographically smallest valid ordering by weakness ID.

Search goes backward from the target, so its cost tracks the weaknesses that can matter rather than
the size of the network, and it remains exponential in the worst case because the number of chains
can be. See ``_search`` for why it finds all of them.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence

from phalanx.core.capabilities import applicable, reachable
from phalanx.core.errors import ScenarioInvalidError
from phalanx.core.types import Capability, Frozen, Weakness, WeaknessId

Chains = tuple[tuple[Weakness, ...], ...]
_Providers = Mapping[Capability, tuple[WeaknessId, ...]]


class GroundTruth(Frozen):
    """The exact answer for one scenario under one length bound.

    ``reachable`` ignores the bound. ``chains`` is what ``find_chains`` returns under it.
    ``shortest_length`` is 0 if the target is in entry, the length of the shortest chain within the
    bound if there is one, and otherwise None. So ``reachable`` with no chains and no shortest
    length means the target can be reached, but only by a chain longer than the bound.
    """

    reachable: bool
    chains: Chains
    shortest_length: int | None


def is_valid_chain(
    chain: Sequence[Weakness], entry: frozenset[Capability], target: Capability
) -> bool:
    """Whether ``chain`` is a chain as defined above, step by step, in the order given.

    It does not judge redundancy: a valid chain may carry a step it could do without.
    """
    if not chain or target in entry or len({step.id for step in chain}) != len(chain):
        return False
    held = entry
    for step in chain:
        if not step.requires <= held:
            return False
        held = held | step.grants
    return target in held


def relevant_weaknesses(
    entry: frozenset[Capability], weaknesses: Iterable[Weakness], target: Capability
) -> tuple[Weakness, ...]:
    """The weaknesses that could appear in an irredundant chain to ``target``, in ID order.

    Removes, until nothing changes, every weakness that:

    - cannot run from entry, using only the weaknesses still kept,
    - requires the target, since the steps up to the target already form a smaller chain,
    - grants nothing the target transitively needs that entry does not already hold.

    Each removal is safe: such a step can never run, or can be dropped from any chain holding it.
    A survivor is not promised a place in a chain. This is a sound filter, not the answer.
    """
    unique = _unique_by_id(weaknesses)
    if target in entry:
        return ()
    current = tuple(weakness for weakness in unique if target not in weakness.requires)
    while True:
        runnable = applicable(reachable(entry, current), current)
        distances = _distances_to_target(entry, runnable, target)
        kept = tuple(weakness for weakness in runnable if weakness.id in distances)
        if len(kept) == len(current):
            return kept
        current = kept


def find_chains(
    entry: frozenset[Capability],
    weaknesses: Iterable[Weakness],
    target: Capability,
    *,
    max_length: int,
) -> Chains:
    """Every irredundant chain of at most ``max_length`` steps, each once in canonical form.

    Ordered shortest first, then by weakness IDs, whatever order the input came in. Empty if the
    target is in entry. A repeated identical weakness counts once.

    Raises:
        ValueError: ``max_length`` is below 1, where an empty answer would wrongly read as "no
            chain exists".
        ScenarioInvalidError: two different weaknesses share an ID.
    """
    if max_length < 1:
        raise ValueError(f"max_length must be at least 1, got {max_length}")
    relevant = relevant_weaknesses(entry, weaknesses, target)
    if target in entry:
        return ()
    usable = _prune_by_length(entry, relevant, target, max_length)
    found = _search(entry, usable, target, max_length)
    canonical = (_canonical_order(entry, steps) for steps in found)
    return tuple(sorted(canonical, key=lambda chain: (len(chain), [step.id for step in chain])))


def ground_truth(
    entry: frozenset[Capability],
    weaknesses: Iterable[Weakness],
    target: Capability,
    *,
    max_length: int,
) -> GroundTruth:
    """Reachability and chains together. See ``GroundTruth`` for how to read the result."""
    materialized = tuple(weaknesses)
    chains = find_chains(entry, materialized, target, max_length=max_length)
    shortest = 0 if target in entry else min((len(chain) for chain in chains), default=None)
    return GroundTruth(
        reachable=target in reachable(entry, materialized),
        chains=chains,
        shortest_length=shortest,
    )


def _unique_by_id(weaknesses: Iterable[Weakness]) -> tuple[Weakness, ...]:
    by_id: dict[WeaknessId, Weakness] = {}
    for weakness in weaknesses:
        if by_id.setdefault(weakness.id, weakness) != weakness:
            raise ScenarioInvalidError(f"two different weaknesses share the ID {weakness.id}")
    return tuple(by_id[weakness_id] for weakness_id in sorted(by_id))


def _depths_from_entry(
    entry: frozenset[Capability], steps: tuple[Weakness, ...]
) -> dict[WeaknessId, int]:
    """Fewest steps any chain needs up to and including each step: its parallel round from entry."""
    depths: dict[WeaknessId, int] = {}
    held = entry
    pending = steps
    depth = 1
    while ready := applicable(held, pending):
        depths.update((weakness.id, depth) for weakness in ready)
        held = held.union(*(weakness.grants for weakness in ready))
        pending = tuple(weakness for weakness in pending if weakness.id not in depths)
        depth += 1
    return depths


def _distances_to_target(
    entry: frozenset[Capability], steps: tuple[Weakness, ...], target: Capability
) -> dict[WeaknessId, int]:
    """Fewest steps from each step to the target, itself included, following what each one needs.

    A step absent from the result grants nothing the target transitively needs.
    """
    distances: dict[WeaknessId, int] = {}
    needed = frozenset({target})
    pending = steps
    distance = 1
    while hits := tuple(weakness for weakness in pending if weakness.grants & needed):
        distances.update((weakness.id, distance) for weakness in hits)
        needed = frozenset[Capability]().union(*(weakness.requires for weakness in hits)) - entry
        pending = tuple(weakness for weakness in pending if weakness.id not in distances)
        distance += 1
    return distances


def _prune_by_length(
    entry: frozenset[Capability],
    relevant: tuple[Weakness, ...],
    target: Capability,
    max_length: int,
) -> tuple[Weakness, ...]:
    """Drops steps that cannot fit: any chain through one has steps both before and after it.

    What supports a step runs strictly before it, and what uses its grants on the way to the target
    runs strictly after, so a chain through it has at least depth + distance - 1 distinct steps.
    """
    current = relevant
    while True:
        depths = _depths_from_entry(entry, current)
        distances = _distances_to_target(entry, current, target)
        kept = tuple(
            weakness
            for weakness in current
            if weakness.id in depths
            and weakness.id in distances
            and depths[weakness.id] + distances[weakness.id] - 1 <= max_length
        )
        if len(kept) == len(current):
            return kept
        current = kept


def _providers(steps: tuple[Weakness, ...]) -> _Providers:
    return {
        capability: tuple(weakness.id for weakness in steps if capability in weakness.grants)
        for capability in frozenset[Capability]().union(*(weakness.grants for weakness in steps))
    }


def _min_new_steps(hard_goals: frozenset[Capability], providers: _Providers) -> int:
    """A lower bound: goals with pairwise disjoint providers each need their own new step."""
    used: frozenset[WeaknessId] = frozenset()
    count = 0
    for goal in sorted(hard_goals):
        goal_providers = frozenset(providers.get(goal, ()))
        if not goal_providers & used:
            used = used | goal_providers
            count += 1
    return max(count, 1)


def _goals_to_branch_on(
    stuck: tuple[Weakness, ...],
    held: frozenset[Capability],
    target: Capability,
    providers: _Providers,
    budget: int,
) -> tuple[Capability, ...]:
    """The capabilities whose providers are enough to branch over. See ``_search`` for why."""
    required = frozenset[Capability]().union(*(weakness.requires for weakness in stuck))
    promised = frozenset[Capability]().union(*(weakness.grants for weakness in stuck))
    unmet = (required | {target}) - held
    hard = unmet - promised
    if _min_new_steps(hard, providers) > budget:
        return ()
    if not hard:
        return tuple(sorted(unmet))
    return (min(hard, key=lambda goal: (len(providers.get(goal, ())), goal.root)),)


def _search(
    entry: frozenset[Capability],
    usable: tuple[Weakness, ...],
    target: Capability,
    max_length: int,
) -> tuple[tuple[Weakness, ...], ...]:
    """Every irredundant working set of at most ``max_length`` steps from ``usable``.

    Grows a chosen set, visiting each set once. Why no irredundant working set S can be missed, for
    a chosen set C strictly inside S, with ``held`` the closure of C and ``stuck`` the steps of C
    that closure cannot run. C does not work on its own, or S would be redundant, so the target or a
    stuck step needs something that is not held:

    - If no step of C grants some unmet capability, S must add a provider for it. Branching on that
      one capability is enough, which is what keeps a conjunction of N needs from costing 2**N.
    - Otherwise every unmet capability is promised by a stuck step, a cycle of steps waiting on each
      other. Take the stuck step that runs first in a valid ordering of S. What it needs comes from
      an earlier step, which is neither a step C can run (it would be held) nor stuck (this one is
      first), so it is outside C and directly provides an unmet capability. Branching on every unmet
      capability covers it. Stopping at "some chosen step grants this" would miss it.

    If the target is held while steps are stuck, the runnable part of C already works, so nothing
    containing C is irredundant and the branch ends.
    """
    by_id = {weakness.id: weakness for weakness in usable}
    providers = _providers(usable)
    start: frozenset[WeaknessId] = frozenset()
    seen = {start}
    frontier = [start]
    found: list[tuple[Weakness, ...]] = []
    while frontier:
        chosen = frontier.pop()
        steps = tuple(by_id[weakness_id] for weakness_id in sorted(chosen))
        held = reachable(entry, steps)
        stuck = tuple(weakness for weakness in steps if not weakness.requires <= held)
        if target in held:
            if not stuck and _is_irredundant(entry, steps, target):
                found.append(steps)
            continue
        goals = _goals_to_branch_on(stuck, held, target, providers, max_length - len(chosen))
        grown = {chosen | {step} for goal in goals for step in providers.get(goal, ())}
        fresh = grown - seen - {chosen}
        seen |= fresh
        frontier.extend(fresh)
    return tuple(found)


def _works(entry: frozenset[Capability], steps: Sequence[Weakness], target: Capability) -> bool:
    """Whether some ordering of ``steps`` is valid: all of them run, and the target is held."""
    held = reachable(entry, steps)
    return target in held and all(weakness.requires <= held for weakness in steps)


def _is_irredundant(
    entry: frozenset[Capability], steps: tuple[Weakness, ...], target: Capability
) -> bool:
    return not any(
        _works(entry, (*steps[:index], *steps[index + 1 :]), target) for index in range(len(steps))
    )


def _canonical_order(
    entry: frozenset[Capability], steps: tuple[Weakness, ...]
) -> tuple[Weakness, ...]:
    """The smallest valid ordering by ID. Greedy is exact, as taking a step never blocks another."""
    ordered: tuple[Weakness, ...] = ()
    held = entry
    pending = steps
    while pending:
        step = applicable(held, pending)[0]
        ordered = (*ordered, step)
        held = held | step.grants
        pending = tuple(weakness for weakness in pending if weakness.id != step.id)
    return ordered
