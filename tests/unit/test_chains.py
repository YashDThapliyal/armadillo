"""Chain search on hand-built graphs small enough to verify by eye."""

import time

import pytest
from pydantic import ValidationError

from phalanx.core.chains import (
    GroundTruth,
    find_chains,
    ground_truth,
    is_valid_chain,
    relevant_weaknesses,
)
from phalanx.core.errors import ScenarioInvalidError
from phalanx.core.types import Capability, HostId, Weakness, WeaknessId

# Generous on purpose: unpruned, these searches would not finish in any human timescale.
SEARCH_DEADLINE_S = 2.0
BOUND = 10


def cap(name: str) -> Capability:
    return Capability(f"cap:{name}")


def caps(*names: str) -> frozenset[Capability]:
    return frozenset(cap(name) for name in names)


def weak(wid: str, requires: tuple[str, ...], grants: tuple[str, ...]) -> Weakness:
    return Weakness(
        id=WeaknessId(wid), host_id=HostId("h"), requires=caps(*requires), grants=caps(*grants)
    )


def ids(chains: tuple[tuple[Weakness, ...], ...]) -> list[list[str]]:
    return [[step.id for step in chain] for chain in chains]


ENTRY = caps("entry")
TARGET = cap("target")


class TestIsValidChain:
    def test_accepts_a_step_by_step_chain(self) -> None:
        chain = [weak("a", ("entry",), ("x",)), weak("b", ("x",), ("target",))]
        assert is_valid_chain(chain, ENTRY, TARGET)

    def test_rejects_a_step_whose_requirement_comes_later(self) -> None:
        chain = [weak("b", ("x",), ("target",)), weak("a", ("entry",), ("x",))]
        assert not is_valid_chain(chain, ENTRY, TARGET)

    def test_rejects_a_chain_that_does_not_reach_the_target(self) -> None:
        assert not is_valid_chain([weak("a", ("entry",), ("x",))], ENTRY, TARGET)

    def test_rejects_a_repeated_weakness(self) -> None:
        step = weak("a", ("entry",), ("target",))
        assert not is_valid_chain([step, step], ENTRY, TARGET)

    def test_rejects_two_steps_sharing_an_id(self) -> None:
        chain = [weak("a", ("entry",), ("x",)), weak("a", ("x",), ("target",))]
        assert not is_valid_chain(chain, ENTRY, TARGET)

    def test_rejects_the_empty_sequence_even_if_the_target_is_held(self) -> None:
        assert not is_valid_chain([], caps("target"), TARGET)

    def test_rejects_every_chain_when_the_target_is_already_in_entry(self) -> None:
        assert not is_valid_chain([weak("a", ("entry",), ("x",))], caps("entry", "target"), TARGET)

    def test_does_not_judge_redundancy(self) -> None:
        chain = [weak("noise", ("entry",), ("n",)), weak("a", ("entry",), ("target",))]
        assert is_valid_chain(chain, ENTRY, TARGET)


class TestFindChains:
    def test_linear_chain(self) -> None:
        weaknesses = [weak("b", ("x",), ("target",)), weak("a", ("entry",), ("x",))]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["a", "b"]]

    def test_diamond_gives_one_chain_per_route(self) -> None:
        weaknesses = [
            weak("start", ("entry",), ("s",)),
            weak("left", ("s",), ("m",)),
            weak("right", ("s",), ("m",)),
            weak("end", ("m",), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [
            ["start", "left", "end"],
            ["start", "right", "end"],
        ]

    def test_weakness_needing_two_prior_grants(self) -> None:
        weaknesses = [
            weak("a", ("entry",), ("x",)),
            weak("b", ("entry",), ("y",)),
            weak("c", ("x", "y"), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["a", "b", "c"]]

    def test_two_orderings_are_one_chain_in_lexicographically_smallest_order(self) -> None:
        weaknesses = [
            weak("z", ("entry",), ("x",)),
            weak("a", ("entry",), ("y",)),
            weak("m", ("x", "y"), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["a", "z", "m"]]

    def test_canonical_order_respects_dependencies_before_ids(self) -> None:
        weaknesses = [
            weak("a", ("y",), ("x",)),
            weak("z", ("entry",), ("y",)),
            weak("b", ("x",), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["z", "a", "b"]]

    def test_cycle_is_not_a_route_and_does_not_hang(self) -> None:
        weaknesses = [
            weak("a", ("entry",), ("x",)),
            weak("b", ("x",), ("y",)),
            weak("c", ("y",), ("x",)),
            weak("d", ("y",), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["a", "b", "d"]]

    def test_cycle_with_no_way_in_gives_nothing(self) -> None:
        weaknesses = [weak("a", ("y",), ("x",)), weak("b", ("x",), ("y", "target"))]
        assert find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND) == ()

    def test_a_grant_from_a_later_step_does_not_support_an_earlier_one(self) -> None:
        """A search that stops once some chosen step grants a need would miss ``p`` here."""
        weaknesses = [
            weak("p", ("entry",), ("g",)),
            weak("q", ("g",), ("h",)),
            weak("r", ("h",), ("g", "target")),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["p", "q", "r"]]

    def test_breaking_a_cycle_may_need_any_of_its_unmet_capabilities(self) -> None:
        """Only ``z`` has an outside provider, and ``h`` sorts first: trying one goal would stop."""
        weaknesses = [
            weak("p", ("entry",), ("z",)),
            weak("q", ("z",), ("h",)),
            weak("r", ("h",), ("z", "target")),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["p", "q", "r"]]

    def test_steps_still_stuck_when_the_target_arrives_are_not_part_of_a_chain(self) -> None:
        """Choosing t, a, b, c holds the target while a and b wait on each other.

        Each of the four looks necessary to that set, because removing a or b leaves the other
        stuck, so only the rule that every step must run keeps it out of the answer.
        """
        weaknesses = [
            weak("t", ("m",), ("target",)),
            weak("a", ("n",), ("m", "o")),
            weak("b", ("o",), ("n",)),
            weak("c", ("entry",), ("m",)),
            weak("x", ("entry",), ("n",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [
            ["c", "t"],
            ["x", "a", "t"],
        ]

    def test_dead_ends_never_appear(self) -> None:
        weaknesses = [
            weak("a", ("entry",), ("x",)),
            weak("dead1", ("x",), ("d",)),
            weak("dead2", ("d",), ("e",)),
            weak("b", ("x",), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["a", "b"]]

    def test_unreachable_target_gives_nothing(self) -> None:
        weaknesses = [weak("a", ("entry",), ("x",)), weak("b", ("missing",), ("target",))]
        assert find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND) == ()

    def test_target_in_entry_gives_nothing(self) -> None:
        weaknesses = [weak("a", ("target",), ("x",)), weak("b", ("x",), ("target",))]
        assert find_chains(caps("target"), weaknesses, TARGET, max_length=BOUND) == ()

    def test_a_route_containing_a_shorter_routes_steps_is_dropped_but_alternatives_stay(
        self,
    ) -> None:
        weaknesses = [
            weak("a", ("entry",), ("x",)),
            weak("b", ("x",), ("y",)),
            weak("c", ("y",), ("target",)),
            weak("shortcut", ("entry",), ("y",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [
            ["shortcut", "c"],
            ["a", "b", "c"],
        ]

    def test_redundancy_is_judged_on_the_set_not_one_ordering(self) -> None:
        """In the order z, e, f, g, dropping z breaks e, yet f, e, g works without z at all."""
        weaknesses = [
            weak("z", ("entry",), ("r",)),
            weak("f", ("entry",), ("r", "t1")),
            weak("e", ("r",), ("t2",)),
            weak("g", ("t1", "t2"), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["f", "e", "g"]]

    def test_steps_after_the_target_is_held_are_redundant(self) -> None:
        weaknesses = [weak("a", ("entry",), ("target",)), weak("b", ("target",), ("x",))]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [["a"]]

    def test_step_with_no_requirements_from_an_empty_entry(self) -> None:
        chains = find_chains(frozenset(), [weak("a", (), ("target",))], TARGET, max_length=BOUND)
        assert ids(chains) == [["a"]]

    def test_duplicated_input_is_one_weakness(self) -> None:
        step = weak("a", ("entry",), ("target",))
        assert ids(find_chains(ENTRY, [step, step], TARGET, max_length=BOUND)) == [["a"]]

    def test_conflicting_definitions_of_one_id_are_refused(self) -> None:
        weaknesses = [weak("a", ("entry",), ("target",)), weak("a", ("entry",), ("x",))]
        with pytest.raises(ScenarioInvalidError):
            find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)

    def test_accepts_a_one_shot_iterable(self) -> None:
        weaknesses = [weak("b", ("x",), ("target",)), weak("a", ("entry",), ("x",))]
        assert ids(find_chains(ENTRY, iter(weaknesses), TARGET, max_length=BOUND)) == [["a", "b"]]

    def test_order_is_shortest_first_then_by_ids(self) -> None:
        weaknesses = [
            weak("a", ("entry",), ("x",)),
            weak("b", ("x",), ("target",)),
            weak("z", ("entry",), ("target",)),
            weak("y", ("entry",), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)) == [
            ["y"],
            ["z"],
            ["a", "b"],
        ]

    def test_max_length_excludes_longer_chains_inclusively(self) -> None:
        weaknesses = [
            weak("a", ("entry",), ("x",)),
            weak("b", ("x",), ("target",)),
            weak("c", ("x",), ("y",)),
            weak("d", ("y",), ("target",)),
        ]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=2)) == [["a", "b"]]
        assert ids(find_chains(ENTRY, weaknesses, TARGET, max_length=3)) == [
            ["a", "b"],
            ["a", "c", "d"],
        ]
        assert find_chains(ENTRY, weaknesses, TARGET, max_length=1) == ()

    @pytest.mark.parametrize("bad", [0, -1])
    def test_a_nonpositive_bound_is_an_error_not_an_empty_answer(self, bad: int) -> None:
        with pytest.raises(ValueError, match="max_length"):
            find_chains(ENTRY, [], TARGET, max_length=bad)


class TestRelevantWeaknesses:
    def test_keeps_only_what_can_contribute(self) -> None:
        useful = [weak("a", ("entry",), ("x",)), weak("b", ("x",), ("target",))]
        noise = [
            weak("deadend", ("x",), ("n",)),
            weak("no-entry", ("missing",), ("target",)),
            weak("after", ("target",), ("x",)),
            weak("regrant", ("entry",), ("entry",)),
        ]
        assert relevant_weaknesses(ENTRY, [*noise, *useful], TARGET) == tuple(useful)

    def test_removal_cascades_through_both_directions(self) -> None:
        """``y`` is needed only by a step that can never run, so its provider must go too."""
        weaknesses = [
            weak("a", ("entry",), ("target",)),
            weak("b", ("entry",), ("y",)),
            weak("c", ("y", "missing"), ("target",)),
        ]
        assert [w.id for w in relevant_weaknesses(ENTRY, weaknesses, TARGET)] == ["a"]

    def test_requirement_filtered_by_the_target_rule_stops_counting_as_reachable(self) -> None:
        """``x`` only comes from a step that needs the target, so ``b`` can never help."""
        weaknesses = [
            weak("a", ("entry",), ("target",)),
            weak("after", ("target",), ("x",)),
            weak("b", ("x",), ("target",)),
        ]
        assert [w.id for w in relevant_weaknesses(ENTRY, weaknesses, TARGET)] == ["a"]

    def test_nothing_is_relevant_when_the_target_is_held(self) -> None:
        assert relevant_weaknesses(caps("target"), [weak("a", (), ("target",))], TARGET) == ()


class TestPruning:
    def test_300_weaknesses_with_5_relevant_is_fast(self) -> None:
        """Two kinds of decoy, each ruinous to a search that does not filter them out.

        The dead ends all run from entry, so a forward search would face 2**148 subsets. The locked
        ones grant exactly what the real route needs, but wait on each other in one big cycle, so a
        backward search would branch into them at every hop.
        """
        relevant = [
            weak("r0", ("entry",), ("n0",)),
            weak("r1", ("n0",), ("n1",)),
            weak("r2", ("n1",), ("n2",)),
            weak("r3", ("n2",), ("n3",)),
            weak("r4", ("n3",), ("target",)),
        ]
        dead_ends = [weak(f"dead{i:03d}", ("entry",), (f"dead{i}",)) for i in range(148)]
        locked_count = 147
        locked = [
            weak(
                f"lock{i:03d}",
                (f"key{(i + 1) % locked_count}",),
                (f"key{i}", "target" if i % 5 == 4 else f"n{i % 5}"),
            )
            for i in range(locked_count)
        ]
        weaknesses = [*dead_ends, *locked, *relevant]
        assert len(weaknesses) == 300
        started = time.perf_counter()
        chains = find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND)
        elapsed = time.perf_counter() - started
        assert ids(chains) == [["r0", "r1", "r2", "r3", "r4"]]
        assert elapsed < SEARCH_DEADLINE_S
        assert relevant_weaknesses(ENTRY, weaknesses, TARGET) == tuple(relevant)

    def test_max_length_prunes_routes_too_long_to_fit(self) -> None:
        """Twelve layers of six alternatives: 6**12 chains exist, but none within the bound."""
        layers, width = 12, 6
        weaknesses = [
            weak(
                f"l{layer:02d}w{alt}",
                ("entry",) if layer == 0 else (f"n{layer - 1}",),
                ("target",) if layer == layers - 1 else (f"n{layer}",),
            )
            for layer in range(layers)
            for alt in range(width)
        ]
        started = time.perf_counter()
        assert find_chains(ENTRY, weaknesses, TARGET, max_length=layers - 1) == ()
        assert time.perf_counter() - started < SEARCH_DEADLINE_S

    def test_max_length_prunes_a_wide_conjunction_that_cannot_fit(self) -> None:
        """Twenty independent needs with five providers each cannot fit in ten steps."""
        needs, width = 20, 5
        weaknesses = [
            weak("final", tuple(f"n{need}" for need in range(needs)), ("target",)),
            *(
                weak(f"p{need:02d}a{alt}", ("entry",), (f"n{need}",))
                for need in range(needs)
                for alt in range(width)
            ),
        ]
        started = time.perf_counter()
        assert find_chains(ENTRY, weaknesses, TARGET, max_length=BOUND) == ()
        assert time.perf_counter() - started < SEARCH_DEADLINE_S

    def test_max_length_keeps_short_routes_among_long_ones(self) -> None:
        long_route = [
            weak(
                f"long{i:02d}w{alt}",
                ("entry",) if i == 0 else (f"n{i - 1}",),
                ("target",) if i == 29 else (f"n{i}",),
            )
            for i in range(30)
            for alt in range(5)
        ]
        short_route = [weak("s1", ("entry",), ("m",)), weak("s2", ("m",), ("target",))]
        started = time.perf_counter()
        chains = find_chains(ENTRY, [*long_route, *short_route], TARGET, max_length=3)
        assert time.perf_counter() - started < SEARCH_DEADLINE_S
        assert ids(chains) == [["s1", "s2"]]

    def test_a_conjunction_does_not_explode_when_it_fits(self) -> None:
        """Twenty-five independent needs: every step must be taken, in any of 25! orders."""
        needs = 25
        weaknesses = [
            weak("zfinal", tuple(f"n{need}" for need in range(needs)), ("target",)),
            *(weak(f"p{need:02d}", ("entry",), (f"n{need}",)) for need in range(needs)),
        ]
        started = time.perf_counter()
        chains = find_chains(ENTRY, weaknesses, TARGET, max_length=needs + 1)
        assert time.perf_counter() - started < SEARCH_DEADLINE_S
        assert len(chains) == 1
        assert len(chains[0]) == needs + 1


class TestGroundTruth:
    def test_reachable_with_chains(self) -> None:
        short = weak("a", ("entry",), ("target",))
        first = weak("b", ("entry",), ("x",))
        second = weak("c", ("x",), ("target",))
        truth = ground_truth(ENTRY, [second, first, short], TARGET, max_length=BOUND)
        assert truth.reachable is True
        assert truth.chains == ((short,), (first, second))
        assert truth.shortest_length == 1

    def test_unreachable(self) -> None:
        truth = ground_truth(ENTRY, [weak("a", ("z",), ("target",))], TARGET, max_length=BOUND)
        assert truth.reachable is False
        assert truth.chains == ()
        assert truth.shortest_length is None

    def test_reachable_only_beyond_the_bound_is_distinguishable_from_unreachable(self) -> None:
        weaknesses = [weak("a", ("entry",), ("x",)), weak("b", ("x",), ("target",))]
        truth = ground_truth(ENTRY, weaknesses, TARGET, max_length=1)
        assert truth.reachable is True
        assert truth.chains == ()
        assert truth.shortest_length is None

    def test_target_in_entry_is_reachable_in_zero_steps(self) -> None:
        truth = ground_truth(caps("target"), [], TARGET, max_length=BOUND)
        assert truth == GroundTruth(reachable=True, chains=(), shortest_length=0)

    def test_is_frozen(self) -> None:
        truth = ground_truth(ENTRY, [], TARGET, max_length=BOUND)
        with pytest.raises(ValidationError):
            truth.reachable = True  # type: ignore[misc]
