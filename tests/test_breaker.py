import random

import pytest

from conftest import FakeClock
from resilience.breaker import CircuitBreaker, State
from resilience.policy import BreakerPolicy

SLOW = 0.1


@pytest.fixture
def breaker(clock: FakeClock) -> CircuitBreaker:
    return CircuitBreaker(BreakerPolicy(), SLOW, clock, rng=random.Random(1))


def state(breaker: CircuitBreaker) -> State:
    """Reads the state anew. mypy takes a repeated property access for the same value."""
    return breaker.state


def call(breaker: CircuitBreaker, *, failed: bool = False, duration: float = 0.01) -> None:
    permit = breaker.try_acquire()
    assert permit is not None
    breaker.record(permit, failed=failed, duration_s=duration)


def trip(breaker: CircuitBreaker, clock: FakeClock) -> None:
    while state(breaker) is State.CLOSED:
        call(breaker, failed=True)
        clock.advance(0.05)


def test_opens_on_failure_rate_only_once_there_are_enough_calls(breaker: CircuitBreaker) -> None:
    for i in range(9):
        call(breaker, failed=i % 2 == 0)
    assert state(breaker) is State.CLOSED
    call(breaker, failed=True)
    assert state(breaker) is State.OPEN
    assert breaker.try_acquire() is None


def test_stays_closed_below_the_failure_rate(breaker: CircuitBreaker, clock: FakeClock) -> None:
    for i in range(500):
        call(breaker, failed=i % 5 == 4)
        clock.advance(0.01)
    assert state(breaker) is State.CLOSED


def test_opens_on_slow_calls_that_succeed(breaker: CircuitBreaker) -> None:
    for i in range(10):
        call(breaker, duration=SLOW if i % 2 else 0.01)
    assert state(breaker) is State.OPEN


def test_old_failures_leave_the_window(breaker: CircuitBreaker, clock: FakeClock) -> None:
    for _ in range(4):
        call(breaker, failed=True)
    clock.advance(2.5)
    for i in range(20):
        call(breaker, failed=i % 7 == 3)
    assert state(breaker) is State.CLOSED


def test_streak_opens_a_quiet_endpoint(breaker: CircuitBreaker, clock: FakeClock) -> None:
    for _ in range(2):
        call(breaker, failed=True)
        clock.advance(0.6)
    assert state(breaker) is State.CLOSED
    call(breaker, failed=True)
    assert state(breaker) is State.OPEN


def test_one_stall_hitting_several_calls_is_not_a_streak(breaker: CircuitBreaker) -> None:
    for _ in range(9):
        call(breaker, duration=1.0)
    assert state(breaker) is State.CLOSED


def test_a_good_call_ends_the_streak(breaker: CircuitBreaker, clock: FakeClock) -> None:
    for _ in range(5):
        for _ in range(2):
            call(breaker, failed=True)
            clock.advance(0.6)
        call(breaker)
        clock.advance(2)
    assert state(breaker) is State.CLOSED


def test_recovers_through_one_probe_at_a_time(breaker: CircuitBreaker, clock: FakeClock) -> None:
    trip(breaker, clock)
    clock.advance(2.4)
    for _ in range(3):
        probe = breaker.try_acquire()
        assert probe is not None
        assert state(breaker) is State.HALF_OPEN
        assert breaker.try_acquire() is None
        breaker.record(probe, failed=False, duration_s=0.01)
    assert state(breaker) is State.CLOSED
    call(breaker, failed=True)
    assert state(breaker) is State.CLOSED, "failures from before must be forgotten"


@pytest.mark.parametrize(("failed", "duration"), [(True, 0.01), (False, SLOW)])
def test_bad_probe_opens_for_longer(
    breaker: CircuitBreaker, clock: FakeClock, failed: bool, duration: float
) -> None:
    trip(breaker, clock)
    clock.advance(2.4)
    call(breaker, failed=failed, duration=duration)
    assert state(breaker) is State.OPEN
    clock.advance(3.1)
    assert breaker.try_acquire() is None
    clock.advance(1.7)
    assert breaker.try_acquire() is not None


def test_open_time_is_capped(breaker: CircuitBreaker, clock: FakeClock) -> None:
    trip(breaker, clock)
    for _ in range(12):
        clock.advance(15 * 1.2)
        call(breaker, failed=True)
    clock.advance(15 * 1.2)
    assert breaker.try_acquire() is not None


def test_released_probe_makes_room_for_another(breaker: CircuitBreaker, clock: FakeClock) -> None:
    trip(breaker, clock)
    clock.advance(2.4)
    probe = breaker.try_acquire()
    assert probe is not None
    breaker.release(probe)
    assert state(breaker) is State.HALF_OPEN
    assert breaker.try_acquire() is not None


def test_results_from_before_opening_are_ignored(breaker: CircuitBreaker, clock: FakeClock) -> None:
    old = breaker.try_acquire()
    assert old is not None
    trip(breaker, clock)
    clock.advance(2.4)
    probe = breaker.try_acquire()
    breaker.record(old, failed=True, duration_s=5)
    breaker.release(old)
    assert state(breaker) is State.HALF_OPEN
    assert breaker.try_acquire() is None, "the probe is still running"
    assert probe is not None


def test_reports_transitions(clock: FakeClock) -> None:
    seen: list[State] = []
    breaker = CircuitBreaker(
        BreakerPolicy(), SLOW, clock, lambda state, _reason: seen.append(state)
    )
    trip(breaker, clock)
    clock.advance(2.4)
    for _ in range(3):
        call(breaker)
    assert seen == [State.OPEN, State.HALF_OPEN, State.CLOSED]
