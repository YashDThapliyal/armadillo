"""Reachability is the fixpoint every other ground-truth computation rests on."""

from phalanx.core.capabilities import applicable, reachable
from phalanx.core.types import Capability, HostId, Weakness, WeaknessId


def cap(name: str) -> Capability:
    return Capability(f"cap:{name}")


def caps(*names: str) -> frozenset[Capability]:
    return frozenset(cap(name) for name in names)


def weak(wid: str, requires: tuple[str, ...], grants: tuple[str, ...]) -> Weakness:
    return Weakness(
        id=WeaknessId(wid), host_id=HostId("h"), requires=caps(*requires), grants=caps(*grants)
    )


def test_reachable_with_no_weaknesses_is_the_entry() -> None:
    assert reachable(caps("a"), []) == caps("a")


def test_reachable_follows_a_chain_given_in_reverse_order() -> None:
    weaknesses = [
        weak("w3", ("c",), ("d",)),
        weak("w2", ("b",), ("c",)),
        weak("w1", ("a",), ("b",)),
    ]
    assert reachable(caps("a"), weaknesses) == caps("a", "b", "c", "d")


def test_reachable_requires_every_capability_a_weakness_needs() -> None:
    weaknesses = [weak("w1", ("a",), ("b",)), weak("w2", ("b", "missing"), ("c",))]
    assert reachable(caps("a"), weaknesses) == caps("a", "b")


def test_reachable_terminates_on_a_cycle_and_cycles_do_not_bootstrap_themselves() -> None:
    weaknesses = [weak("w1", ("x",), ("y",)), weak("w2", ("y",), ("x",))]
    assert reachable(caps("a"), weaknesses) == caps("a")
    assert reachable(caps("x"), weaknesses) == caps("x", "y")


def test_reachable_fires_weaknesses_with_no_requirements_from_an_empty_entry() -> None:
    assert reachable(frozenset(), [weak("w1", (), ("a",))]) == caps("a")


def test_reachable_accepts_a_one_shot_iterable() -> None:
    weaknesses = [weak("w2", ("b",), ("c",)), weak("w1", ("a",), ("b",))]
    assert reachable(caps("a"), iter(weaknesses)) == caps("a", "b", "c")


def test_applicable_returns_only_what_the_held_set_satisfies_in_id_order() -> None:
    first = weak("w1", ("a",), ("b",))
    second = weak("w2", (), ("c",))
    blocked = weak("w3", ("a", "z"), ("d",))
    assert applicable(caps("a"), [blocked, second, first]) == (first, second)


def test_applicable_does_not_chain_through_its_own_grants() -> None:
    assert applicable(caps("a"), [weak("w1", ("b",), ("c",)), weak("w2", ("a",), ("b",))]) == (
        weak("w2", ("a",), ("b",)),
    )
