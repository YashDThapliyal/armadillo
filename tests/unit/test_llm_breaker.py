"""What a hold announces: queued calls are evicted only if the provider is really blocked."""

from __future__ import annotations

from phalanx.llm.breaker import CircuitBreaker, CircuitBreakerConfig

NOW = 100.0
HOLD_S = 5.0


def _breaker() -> CircuitBreaker:
    config = CircuitBreakerConfig(failure_threshold=2, cooldown_s=10.0)
    return CircuitBreaker(config, clock=lambda: NOW)


async def test_a_zero_hold_announces_nothing_because_the_breaker_still_accepts() -> None:
    breaker = _breaker()
    block = breaker.next_block()
    breaker.hold_for(0)
    assert breaker.accepting()
    assert not block.done()


async def test_a_hold_with_time_left_announces_a_block() -> None:
    breaker = _breaker()
    block = breaker.next_block()
    breaker.hold_for(HOLD_S)
    assert not breaker.accepting()
    assert block.done()


async def test_a_zero_hold_during_a_real_hold_keeps_it_and_still_reads_as_blocked() -> None:
    breaker = _breaker()
    breaker.hold_for(HOLD_S)
    block = breaker.next_block()
    breaker.hold_for(0)
    assert not breaker.accepting()
    assert block.done()
