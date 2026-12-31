"""Adaptive concurrency limit with priorities.

The signal is the time a request waits for a worker. A busy service has short waits that
come and go. An overloaded one has a queue that never empties, so even the luckiest request
of an interval waits. The limit therefore reacts to the smallest wait in each interval, the
idea behind CoDel.
"""

import enum
from collections.abc import Callable

from resilience.policy import ShedPolicy


class Priority(enum.IntEnum):
    CRITICAL = 0
    NORMAL = 1
    SHEDDABLE = 2


class LoadShedder:
    """Admits work while the amount in progress is under a limit it adjusts itself."""

    def __init__(self, policy: ShedPolicy, clock: Callable[[], float]) -> None:
        self._policy = policy
        self._clock = clock
        self.limit = policy.initial_limit
        self.in_progress = 0
        self._interval_end = clock() + policy.interval_s
        self._min_wait: float | None = None
        self._peak = 0

    def try_admit(self, priority: Priority) -> bool:
        """Admit one unit of work. Every admitted unit must be followed by one `done`."""
        # Counting this request in keeps the shares apart at small limits: with a limit of 4,
        # normal work stops at 3 and leaves the last place to critical work.
        if self.in_progress + 1 > self.limit * self._policy.shares[priority]:
            return False
        self.in_progress += 1
        self._peak = max(self._peak, self.in_progress)
        return True

    def done(self) -> None:
        self.in_progress -= 1

    def observe_wait(self, wait_s: float) -> None:
        """Report how long an admitted request waited for a worker."""
        if self._min_wait is None or wait_s < self._min_wait:
            self._min_wait = wait_s
        now = self._clock()
        if now >= self._interval_end:
            self._adjust(self._min_wait)
            self._min_wait = None
            self._peak = self.in_progress
            self._interval_end = now + self._policy.interval_s

    def _adjust(self, min_wait: float) -> None:
        policy = self._policy
        if min_wait > policy.target_wait_s:
            # Start from what was really in progress: an unused limit is far above the
            # level that caused the queue, and would take many intervals to come down.
            self.limit = max(policy.min_limit, min(self.limit, self._peak) * policy.decrease)
        elif self._peak >= self.limit * policy.shares[Priority.SHEDDABLE]:
            self.limit = min(policy.max_limit, self.limit + policy.increase)
