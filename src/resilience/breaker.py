"""Per-endpoint failure detector and circuit breaker."""

import enum
import random
from collections.abc import Callable

from resilience.policy import BreakerPolicy

Clock = Callable[[], float]


class State(enum.Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class _Window:
    """Counts of calls, failures and slow calls over the last few seconds."""

    def __init__(self, width_s: float, buckets: int) -> None:
        self._bucket_s = width_s / buckets
        self._size = buckets
        self._slots = [[-1, 0, 0, 0] for _ in range(buckets)]

    def add(self, now: float, *, failed: bool, slow: bool) -> None:
        epoch = int(now / self._bucket_s)
        slot = self._slots[epoch % self._size]
        if slot[0] != epoch:
            slot[:] = [epoch, 0, 0, 0]
        slot[1] += 1
        slot[2] += failed
        slot[3] += slow

    def totals(self, now: float) -> tuple[int, int, int]:
        oldest = int(now / self._bucket_s) - self._size + 1
        calls = failed = slow = 0
        for epoch, c, f, s in self._slots:
            if epoch >= oldest:
                calls += c
                failed += f
                slow += s
        return calls, failed, slow

    def clear(self) -> None:
        for slot in self._slots:
            slot[0] = -1


class CircuitBreaker:
    """Decides whether calls may go to one endpoint, from the outcome of earlier calls.

    A caller takes a permit with `try_acquire`, then gives it back exactly once through
    `record` (the call says something about the endpoint) or `release` (it does not). The
    permit is tied to the state it was issued in, so a slow call that started before the
    breaker opened cannot affect it after it has closed again.
    """

    def __init__(
        self,
        policy: BreakerPolicy,
        slow_call_s: float,
        clock: Clock,
        on_transition: Callable[[State, str], None] = lambda _state, _reason: None,
        rng: random.Random | None = None,
    ) -> None:
        self._policy = policy
        self._slow_call_s = slow_call_s
        self._clock = clock
        self._on_transition = on_transition
        self._rng = rng or random.Random()
        self._window = _Window(policy.window_s, policy.buckets)
        self._state = State.CLOSED
        self._generation = 0
        self._streak = 0
        self._streak_started = 0.0
        self._reopens = 0
        self._retry_at = 0.0
        self._probing = False
        self._probe_successes = 0

    @property
    def state(self) -> State:
        return self._state

    def try_acquire(self) -> int | None:
        """Return a permit, or None if the endpoint must not be called now."""
        if self._state is State.CLOSED:
            return self._generation
        if self._state is State.OPEN:
            if self._clock() < self._retry_at:
                return None
            self._enter(State.HALF_OPEN, "retry time reached")
            self._probe_successes = 0
        elif self._probing:
            return None
        self._probing = True
        return self._generation

    def release(self, permit: int) -> None:
        """Give back a permit whose call said nothing about the endpoint's health."""
        if permit == self._generation:
            self._probing = False

    def record(self, permit: int, *, failed: bool, duration_s: float) -> None:
        if permit != self._generation:
            return
        slow = duration_s >= self._slow_call_s
        if self._state is State.HALF_OPEN:
            self._probing = False
            self._record_probe(bad=failed or slow)
        else:
            self._record_closed(failed=failed, slow=slow)

    def _record_probe(self, *, bad: bool) -> None:
        if bad:
            self._reopens += 1
            self._open("probe failed")
            return
        self._probe_successes += 1
        if self._probe_successes >= self._policy.half_open_successes:
            self._reopens = 0
            self._streak = 0
            self._window.clear()
            self._enter(State.CLOSED, "probes succeeded")

    def _record_closed(self, *, failed: bool, slow: bool) -> None:
        now = self._clock()
        self._window.add(now, failed=failed, slow=slow)
        if not (failed or slow):
            self._streak = 0
            return
        if self._streak == 0:
            self._streak_started = now
        self._streak += 1

        policy = self._policy
        if self._streak >= policy.streak_calls and now - self._streak_started >= policy.streak_s:
            self._open("streak of bad calls")
            return
        calls, failures, slow_calls = self._window.totals(now)
        if calls < policy.min_calls:
            return
        if failures >= policy.failure_rate * calls:
            self._open("failure rate")
        elif slow_calls >= policy.slow_rate * calls:
            self._open("slow call rate")

    def _open(self, reason: str) -> None:
        policy = self._policy
        wait = min(policy.open_s * 2.0**self._reopens, policy.max_open_s)
        # Jitter keeps callers from probing a recovering endpoint all at once.
        self._retry_at = self._clock() + wait * self._rng.uniform(0.8, 1.2)
        self._enter(State.OPEN, reason)

    def _enter(self, state: State, reason: str) -> None:
        self._state = state
        self._generation += 1
        self._probing = False
        self._on_transition(state, reason)
