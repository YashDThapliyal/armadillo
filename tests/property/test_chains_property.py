"""Chain search checked against an oracle that shares none of its code or its cleverness.

The oracle tries every ordering of every subset, so it is slow and obviously right. It decides
validity with its own walk, never calling into ``phalanx.core.chains`` or ``capabilities``.
"""

from collections.abc import Collection, Iterable, Sequence
from itertools import combinations, permutations

from hypothesis import given, settings
from hypothesis import strategies as st

from phalanx.core.capabilities import reachable
from phalanx.core.chains import find_chains, ground_truth, is_valid_chain
from phalanx.core.types import Capability, HostId, Weakness, WeaknessId

MAX_WEAKNESSES = 6
UNBOUNDED = MAX_WEAKNESSES
TARGET = Capability("cap:target")
POOL = (*(Capability(f"cap:{name}") for name in ("a", "b", "c", "d")), TARGET)


def _weakness(wid: int, requires: frozenset[Capability], grants: frozenset[Capability]) -> Weakness:
    return Weakness(id=WeaknessId(f"w{wid}"), host_id=HostId("h"), requires=requires, grants=grants)


_cap_sets = st.frozensets(st.sampled_from(POOL), max_size=2)
_nonempty_cap_sets = st.frozensets(st.sampled_from(POOL), min_size=1, max_size=2)
_entries = st.frozensets(st.sampled_from(POOL), max_size=2)
_weaknesses = st.lists(st.tuples(_cap_sets, _nonempty_cap_sets), max_size=MAX_WEAKNESSES).map(
    lambda specs: tuple(_weakness(i, req, gr) for i, (req, gr) in enumerate(specs))
)


# Most fully random graphs have only trivial answers. Here every step needs something and the entry
# is fixed, so multi-step chains, cycles, and steps that wait on each other are the common case.
_dense_entry = frozenset({POOL[0]})
_dense_weaknesses = st.lists(
    st.tuples(
        st.frozensets(st.sampled_from(POOL[:-1]), min_size=1, max_size=2),
        st.frozensets(st.sampled_from(POOL), min_size=1, max_size=2),
    ),
    min_size=3,
    max_size=MAX_WEAKNESSES,
).map(lambda specs: tuple(_weakness(i, req, gr) for i, (req, gr) in enumerate(specs)))


def _walks(chain: Sequence[Weakness], entry: frozenset[Capability]) -> bool:
    """Independent validity: the target is unheld at the start and held after a legal walk."""
    if not chain or TARGET in entry or len({step.id for step in chain}) != len(chain):
        return False
    held = set(entry)
    for step in chain:
        if not all(need in held for need in step.requires):
            return False
        held.update(step.grants)
    return TARGET in held


def _valid_orderings(
    steps: Iterable[Weakness], entry: frozenset[Capability]
) -> list[tuple[Weakness, ...]]:
    ordered = sorted(steps, key=lambda step: step.id)
    return [order for order in permutations(ordered) if _walks(order, entry)]


def _subset_is_valid(steps: Collection[Weakness], entry: frozenset[Capability]) -> bool:
    return bool(_valid_orderings(steps, entry))


def _is_minimal(steps: Sequence[Weakness], entry: frozenset[Capability]) -> bool:
    """No proper subset of any size works, which is stricter than dropping one step at a time."""
    return not any(
        _subset_is_valid(subset, entry)
        for size in range(len(steps))
        for subset in combinations(steps, size)
    )


def _brute_force(
    entry: frozenset[Capability], weaknesses: Sequence[Weakness], max_length: int
) -> set[tuple[str, ...]]:
    """Each irredundant valid weakness set under the bound, as its smallest valid ordering."""
    found: set[tuple[str, ...]] = set()
    for size in range(1, min(max_length, len(weaknesses)) + 1):
        for subset in combinations(weaknesses, size):
            orderings = _valid_orderings(subset, entry)
            if orderings and _is_minimal(subset, entry):
                found.add(tuple(step.id for step in orderings[0]))
    return found


def _ids(chains: tuple[tuple[Weakness, ...], ...]) -> list[tuple[str, ...]]:
    return [tuple(step.id for step in chain) for chain in chains]


@given(_entries, _weaknesses, st.integers(min_value=1, max_value=MAX_WEAKNESSES))
@settings(max_examples=400, deadline=None)
def test_search_finds_exactly_what_brute_force_finds(
    entry: frozenset[Capability], weaknesses: tuple[Weakness, ...], max_length: int
) -> None:
    found = _ids(find_chains(entry, weaknesses, TARGET, max_length=max_length))
    assert len(found) == len(set(found))
    assert set(found) == _brute_force(entry, weaknesses, max_length)


@given(_dense_weaknesses, st.integers(min_value=1, max_value=MAX_WEAKNESSES))
@settings(max_examples=1000, deadline=None)
def test_search_finds_exactly_what_brute_force_finds_on_dense_graphs(
    weaknesses: tuple[Weakness, ...], max_length: int
) -> None:
    found = _ids(find_chains(_dense_entry, weaknesses, TARGET, max_length=max_length))
    assert len(found) == len(set(found))
    assert set(found) == _brute_force(_dense_entry, weaknesses, max_length)


@given(_entries, _weaknesses)
@settings(deadline=None)
def test_every_chain_is_valid_step_by_step_and_within_the_bound(
    entry: frozenset[Capability], weaknesses: tuple[Weakness, ...]
) -> None:
    for chain in find_chains(entry, weaknesses, TARGET, max_length=UNBOUNDED):
        assert _walks(chain, entry)
        assert is_valid_chain(chain, entry, TARGET)
        assert set(chain) <= set(weaknesses)


@given(_entries, _weaknesses)
@settings(deadline=None)
def test_every_chain_is_irredundant(
    entry: frozenset[Capability], weaknesses: tuple[Weakness, ...]
) -> None:
    for chain in find_chains(entry, weaknesses, TARGET, max_length=UNBOUNDED):
        for index in range(len(chain)):
            remainder = chain[:index] + chain[index + 1 :]
            assert not _subset_is_valid(remainder, entry)


@given(_entries, _weaknesses)
@settings(deadline=None)
def test_every_chain_uses_its_smallest_valid_ordering(
    entry: frozenset[Capability], weaknesses: tuple[Weakness, ...]
) -> None:
    for chain in find_chains(entry, weaknesses, TARGET, max_length=UNBOUNDED):
        assert chain == _valid_orderings(chain, entry)[0]


@given(_entries, _weaknesses.flatmap(lambda ws: st.tuples(st.just(ws), st.permutations(ws))))
@settings(deadline=None)
def test_output_is_the_same_under_input_shuffling(
    entry: frozenset[Capability],
    pair: tuple[tuple[Weakness, ...], list[Weakness]],
) -> None:
    weaknesses, shuffled = pair
    original = find_chains(entry, weaknesses, TARGET, max_length=UNBOUNDED)
    assert find_chains(entry, shuffled, TARGET, max_length=UNBOUNDED) == original
    assert (
        ground_truth(entry, shuffled, TARGET, max_length=UNBOUNDED).chains
        == ground_truth(entry, weaknesses, TARGET, max_length=UNBOUNDED).chains
    )


@given(_entries, _weaknesses, st.integers(min_value=1, max_value=MAX_WEAKNESSES))
@settings(deadline=None)
def test_a_tighter_bound_only_removes_the_longer_chains(
    entry: frozenset[Capability], weaknesses: tuple[Weakness, ...], max_length: int
) -> None:
    everything = find_chains(entry, weaknesses, TARGET, max_length=UNBOUNDED)
    bounded = find_chains(entry, weaknesses, TARGET, max_length=max_length)
    assert bounded == tuple(chain for chain in everything if len(chain) <= max_length)


@given(_entries, _weaknesses)
@settings(deadline=None)
def test_ground_truth_agrees_with_an_independent_closure(
    entry: frozenset[Capability], weaknesses: tuple[Weakness, ...]
) -> None:
    held = set(entry)
    for _ in weaknesses:
        for step in weaknesses:
            if all(need in held for need in step.requires):
                held.update(step.grants)
    truth = ground_truth(entry, weaknesses, TARGET, max_length=UNBOUNDED)
    assert reachable(entry, weaknesses) == frozenset(held)
    assert truth.reachable == (TARGET in held)
    if TARGET in entry:
        assert truth.shortest_length == 0
        assert truth.chains == ()
    elif TARGET in held:
        assert truth.chains
        assert truth.shortest_length == min(len(chain) for chain in truth.chains)
    else:
        assert truth.chains == ()
        assert truth.shortest_length is None
