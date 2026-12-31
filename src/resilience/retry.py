"""Retry budget: a cap on retries as a share of first attempts."""

from collections.abc import Callable

from resilience.policy import RetryPolicy


class RetryBudget:
    """Token bucket filled by first attempts and by a small constant rate."""

    def __init__(self, policy: RetryPolicy, clock: Callable[[], float]) -> None:
        self._policy = policy
        self._clock = clock
        self._cap = policy.budget_min_per_s * policy.budget_window_s
        self._tokens = self._cap
        self._updated = clock()

    def on_first_attempt(self) -> None:
        self._tokens = min(self._cap, self._tokens + self._policy.budget_ratio)

    def try_spend(self) -> bool:
        now = self._clock()
        earned = (now - self._updated) * self._policy.budget_min_per_s
        self._tokens = min(self._cap, self._tokens + earned)
        self._updated = now
        if self._tokens < 1.0:
            return False
        self._tokens -= 1.0
        return True
