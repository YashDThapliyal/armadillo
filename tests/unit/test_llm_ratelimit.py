"""The token bucket on a fake clock: no test waits on real time."""

import asyncio

import pytest

from phalanx.llm.ratelimit import TokenBucket


class FakeTime:
    """A clock that moves only when someone sleeps on it or a test advances it."""

    def __init__(self) -> None:
        self.now = 100.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds
        await asyncio.sleep(0)


class ManualTime(FakeTime):
    """A clock whose sleepers stay asleep until the test releases them."""

    def __init__(self) -> None:
        super().__init__()
        self.gate = asyncio.Event()

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        await self.gate.wait()
        self.now += seconds
        await asyncio.sleep(0)


def bucket(time: FakeTime, *, rate: float = 2.0, burst: int = 2) -> TokenBucket:
    return TokenBucket(rate_per_s=rate, burst=burst, clock=time.clock, sleep=time.sleep)


async def settle_loop() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def test_burst_is_served_at_once_without_sleeping() -> None:
    time = FakeTime()
    limiter = bucket(time, burst=3)

    for _ in range(3):
        await limiter.acquire()

    assert time.sleeps == []
    assert limiter.available() == pytest.approx(0.0)


async def test_once_empty_callers_wait_for_exactly_the_refill_time() -> None:
    time = FakeTime()
    limiter = bucket(time, rate=2.0, burst=1)
    await limiter.acquire()

    await limiter.acquire()

    assert time.sleeps == [pytest.approx(0.5)]
    assert time.now == pytest.approx(100.5)


async def test_bucket_never_holds_more_than_burst() -> None:
    time = FakeTime()
    limiter = bucket(time, rate=10.0, burst=2)

    time.now += 1000.0

    assert limiter.available() == 2.0


async def test_throughput_over_many_callers_matches_the_rate() -> None:
    time = FakeTime()
    limiter = bucket(time, rate=5.0, burst=1)

    await asyncio.gather(*(limiter.acquire() for _ in range(26)))

    assert time.now == pytest.approx(105.0)


async def test_waiters_are_served_in_arrival_order() -> None:
    time = FakeTime()
    limiter = bucket(time, rate=1.0, burst=1)
    await limiter.acquire()
    served: list[int] = []

    async def wait(position: int) -> None:
        await limiter.acquire()
        served.append(position)

    await asyncio.gather(*(wait(position) for position in range(20)))

    assert served == list(range(20))


async def test_a_new_arrival_cannot_overtake_a_waiter_even_when_a_token_is_ready() -> None:
    time = ManualTime()
    limiter = bucket(time, rate=1.0, burst=1)
    await limiter.acquire()
    served: list[str] = []

    async def wait(name: str) -> None:
        await limiter.acquire()
        served.append(name)

    first = asyncio.create_task(wait("first"))
    await settle_loop()
    time.now += 1.0  # a token is now available, while "first" still sleeps
    second = asyncio.create_task(wait("second"))
    await settle_loop()
    assert served == []

    time.gate.set()
    time.now += 1.0
    await asyncio.gather(first, second)

    assert served == ["first", "second"]


async def test_only_the_head_of_the_queue_sleeps() -> None:
    time = ManualTime()
    limiter = bucket(time, rate=1.0, burst=1)
    await limiter.acquire()

    tasks = [asyncio.create_task(limiter.acquire()) for _ in range(10)]
    await settle_loop()

    assert len(time.sleeps) == 1
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


@pytest.mark.parametrize("position", [0, 1, 2], ids=["head", "middle", "tail"])
async def test_cancelled_waiter_takes_no_token_and_the_rest_still_get_served(position: int) -> None:
    time = ManualTime()
    limiter = bucket(time, rate=1.0, burst=1)
    await limiter.acquire()
    served: list[int] = []

    async def wait(index: int) -> None:
        await limiter.acquire()
        served.append(index)

    tasks = [asyncio.create_task(wait(index)) for index in range(3)]
    await settle_loop()

    tasks[position].cancel()
    await asyncio.gather(tasks[position], return_exceptions=True)
    assert tasks[position].cancelled()

    time.now += 1000.0  # plenty of refill, capped at one token per the burst
    time.gate.set()
    await asyncio.gather(*(t for i, t in enumerate(tasks) if i != position))

    assert served == [i for i in range(3) if i != position]


async def test_cancelling_every_waiter_leaves_the_bucket_as_if_they_never_came() -> None:
    time = ManualTime()
    limiter = bucket(time, rate=1.0, burst=3)
    for _ in range(3):
        await limiter.acquire()
    tasks = [asyncio.create_task(limiter.acquire()) for _ in range(50)]
    await settle_loop()

    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)

    time.now += 3.0
    assert limiter.available() == pytest.approx(3.0)
    time.gate.set()
    for _ in range(3):
        await limiter.acquire()
    assert limiter.available() == pytest.approx(0.0)


async def test_waiter_cancelled_just_after_being_woken_passes_the_turn_on() -> None:
    time = ManualTime()
    limiter = bucket(time, rate=1.0, burst=1)
    await limiter.acquire()
    head = asyncio.create_task(limiter.acquire())
    woken = asyncio.create_task(limiter.acquire())
    last = asyncio.create_task(limiter.acquire())
    await settle_loop()

    head.cancel()  # head leaves and wakes "woken" in the same step
    await asyncio.gather(head, return_exceptions=True)
    woken.cancel()
    await asyncio.gather(woken, return_exceptions=True)

    time.now += 1.0
    time.gate.set()
    await last


@pytest.mark.parametrize(("rate", "burst"), [(0.0, 1), (-1.0, 1), (1.0, 0)])
def test_nonsense_limits_are_refused(rate: float, burst: int) -> None:
    time = FakeTime()
    with pytest.raises(ValueError, match="must be"):
        TokenBucket(rate_per_s=rate, burst=burst, clock=time.clock, sleep=time.sleep)
