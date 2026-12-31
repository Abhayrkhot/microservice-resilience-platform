"""Retry budget, load shedding and rate limiting."""

import math
import random
from collections import deque

import pytest

from conftest import FakeClock
from resilience.policy import Features, RateLimitPolicy, RetryPolicy, ShedPolicy
from resilience.ratelimit import AdaptiveRateLimiter, fair_level
from resilience.retry import RetryBudget
from resilience.shedding import LoadShedder, Priority


def test_features_parse() -> None:
    assert Features.parse("resilient") == Features()
    assert Features.parse("baseline") == Features(False, False, False, False)
    assert Features.parse("breaker, shedding") == Features(True, False, True, False)
    with pytest.raises(ValueError, match="hedging"):
        Features.parse("breaker,hedging")


def test_retry_budget_allows_a_share_of_calls(clock: FakeClock) -> None:
    budget = RetryBudget(RetryPolicy(), clock)
    while budget.try_spend():
        pass
    spent = 0
    for _ in range(1000):
        budget.on_first_attempt()
        spent += budget.try_spend()
    assert spent == pytest.approx(200, abs=1)


def test_retry_budget_refills_for_quiet_callers(clock: FakeClock) -> None:
    budget = RetryBudget(RetryPolicy(), clock)
    while budget.try_spend():
        pass
    clock.advance(0.5)
    assert [budget.try_spend() for _ in range(6)] == [True] * 5 + [False]


def run_queue(
    shedder: LoadShedder, clock: FakeClock, arrivals_per_s: float, served_per_s: float
) -> tuple[float, float]:
    """Drive a first-come first-served queue for 25 s.

    Returns the share admitted and the longest wait, both after the first 5 s.
    """
    rng = random.Random(1)
    begin = clock.now
    free_at = clock.now
    running: deque[float] = deque()
    offered = admitted = 0
    longest = 0.0
    while clock.now < begin + 25:
        clock.advance(rng.expovariate(arrivals_per_s))
        while running and running[0] <= clock.now:
            running.popleft()
            shedder.done()
        settled = clock.now >= begin + 5
        offered += settled
        if shedder.try_admit(Priority.CRITICAL):
            start = max(clock.now, free_at)
            free_at = start + 1 / served_per_s
            running.append(free_at)
            shedder.observe_wait(start - clock.now)
            if settled:
                admitted += 1
                longest = max(longest, start - clock.now)
    return admitted / offered, longest


def test_shedder_admits_everything_below_capacity(clock: FakeClock) -> None:
    admitted, _ = run_queue(LoadShedder(ShedPolicy(), clock), clock, 700, 1000)
    assert admitted == 1.0


def test_shedder_bounds_the_wait_and_keeps_the_service_busy(clock: FakeClock) -> None:
    admitted, longest_wait = run_queue(LoadShedder(ShedPolicy(), clock), clock, 2000, 1000)
    assert admitted == pytest.approx(0.5, abs=0.03)
    assert longest_wait < 0.05


def test_low_priority_is_shed_first(clock: FakeClock) -> None:
    shedder = LoadShedder(ShedPolicy(initial_limit=10), clock)
    for _ in range(7):
        assert shedder.try_admit(Priority.SHEDDABLE)
    assert not shedder.try_admit(Priority.SHEDDABLE)
    assert shedder.try_admit(Priority.NORMAL)
    assert not shedder.try_admit(Priority.NORMAL)
    assert shedder.try_admit(Priority.CRITICAL)
    assert shedder.try_admit(Priority.CRITICAL)
    assert not shedder.try_admit(Priority.CRITICAL)
    shedder.done()
    assert shedder.try_admit(Priority.CRITICAL)


def test_critical_work_has_a_place_at_the_smallest_limit(clock: FakeClock) -> None:
    policy = ShedPolicy()
    shedder = LoadShedder(ShedPolicy(initial_limit=policy.min_limit), clock)
    while shedder.try_admit(Priority.NORMAL):
        pass
    assert shedder.try_admit(Priority.CRITICAL)


@pytest.mark.parametrize(
    ("demands", "total", "expected"),
    [
        ({"a": 10, "b": 10}, 30, math.inf),
        ({"a": 100, "b": 10}, 60, 50),
        ({"a": 100, "b": 100}, 60, 30),
        ({"a": 5, "b": 20, "c": 100}, 65, 40),
        ({}, 10, math.inf),
    ],
)
def test_fair_level(demands: dict[str, float], total: float, expected: float) -> None:
    level = fair_level(demands, total)
    assert level == expected
    if level < math.inf:
        assert sum(min(d, level) for d in demands.values()) == pytest.approx(total)


def drive(
    limiter: AdaptiveRateLimiter,
    clock: FakeClock,
    rates: dict[str, float],
    capacity: float,
    seconds: float,
) -> dict[str, float]:
    """Send Poisson traffic to something with a fixed capacity. Returns admitted per second."""
    rng = random.Random(2)
    end = clock.now + seconds
    admitted = dict.fromkeys(rates, 0)
    tokens, last = 0.0, clock.now
    total = sum(rates.values())
    while clock.now < end:
        clock.advance(rng.expovariate(total))
        tokens = min(capacity * 0.05, tokens + (clock.now - last) * capacity)
        last = clock.now
        tenant = rng.choices(list(rates), list(rates.values()))[0]
        if limiter.try_admit(tenant):
            admitted[tenant] += 1
            overloaded = tokens < 1
            tokens -= not overloaded
            limiter.on_result(overloaded=overloaded)
    return {name: count / seconds for name, count in admitted.items()}


def test_rate_limiter_is_idle_without_overload(clock: FakeClock) -> None:
    limiter = AdaptiveRateLimiter(RateLimitPolicy(), clock)
    drive(limiter, clock, {"a": 100, "b": 300}, capacity=10_000, seconds=10)
    assert limiter.rate == math.inf


def test_rate_limiter_protects_small_tenants_from_a_noisy_one(clock: FakeClock) -> None:
    limiter = AdaptiveRateLimiter(RateLimitPolicy(), clock)
    rates = {"small-1": 40.0, "small-2": 40.0, "noisy": 600.0}
    drive(limiter, clock, rates, capacity=300, seconds=5)
    admitted = drive(limiter, clock, rates, capacity=300, seconds=30)
    assert admitted["small-1"] > 36
    assert admitted["small-2"] > 36
    assert admitted["noisy"] < 300
    assert sum(admitted.values()) > 0.75 * 300


def test_rate_limiter_lets_go_after_the_overload(clock: FakeClock) -> None:
    limiter = AdaptiveRateLimiter(RateLimitPolicy(), clock)
    drive(limiter, clock, {"a": 400}, capacity=200, seconds=10)
    assert limiter.rate < 400
    drive(limiter, clock, {"a": 400}, capacity=10_000, seconds=10)
    assert limiter.rate == math.inf


def test_rate_limiter_forgets_tenants_that_left(clock: FakeClock) -> None:
    limiter = AdaptiveRateLimiter(RateLimitPolicy(), clock)
    for i in range(1000):
        limiter.try_admit(f"tenant-{i}")
    drive(limiter, clock, {"a": 100}, capacity=1000, seconds=20)
    assert len(limiter._tenants) == 1
