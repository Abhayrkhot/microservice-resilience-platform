"""Adaptive rate limit with a fair share for each tenant.

One limiter covers one route. While nothing downstream reports overload it admits everything.
When overload appears the total rate is cut below what is being admitted, then raised slowly
until it no longer binds. The total is divided max-min fairly: a tenant that asks for less
than an equal share gets all it asks for, and the rest is split between the others.
"""

import math
from collections.abc import Callable, Mapping

from resilience.policy import RateLimitPolicy


def fair_level(demands: Mapping[str, float], total: float) -> float:
    """Return the per-tenant cap at which the capped demands add up to `total`.

    Returns infinity when the total covers every demand.
    """
    left = total
    waiting = len(demands)
    for demand in sorted(demands.values()):
        if demand * waiting > left:
            return left / waiting
        left -= demand
        waiting -= 1
    return math.inf


class _Tenant:
    __slots__ = ("asked", "demand", "tokens")

    def __init__(self) -> None:
        self.asked = 0
        self.demand = 0.0
        self.tokens = 1.0


class AdaptiveRateLimiter:
    def __init__(self, policy: RateLimitPolicy, clock: Callable[[], float]) -> None:
        self._policy = policy
        self._clock = clock
        self._tenants: dict[str, _Tenant] = {}
        # What each tenant may use per second. Infinite while the limiter is not limiting.
        self._level = math.inf
        self._refilled = self._interval_start = clock()
        self._admitted = 0
        self._finished = 0
        self._overloaded = 0
        self.rate = math.inf
        """Requests admitted per second over all tenants. Infinite while not limiting."""

    def try_admit(self, tenant: str) -> bool:
        now = self._clock()
        if now - self._interval_start >= self._policy.interval_s:
            self._end_interval(now)
        entry = self._tenants.get(tenant)
        if entry is None:
            entry = self._tenants[tenant] = _Tenant()
        entry.asked += 1
        if self._level != math.inf:
            self._refill(now)
            if entry.tokens < 1.0:
                return False
            entry.tokens -= 1.0
        self._admitted += 1
        return True

    def on_result(self, *, overloaded: bool) -> None:
        """Report whether an admitted request was refused downstream for lack of capacity."""
        self._finished += 1
        self._overloaded += overloaded

    def _refill(self, now: float) -> None:
        earned = (now - self._refilled) * self._level
        self._refilled = now
        cap = max(1.0, self._level * self._policy.burst_s)
        for entry in self._tenants.values():
            entry.tokens = min(cap, entry.tokens + earned)

    def _end_interval(self, now: float) -> None:
        elapsed = now - self._interval_start
        self._interval_start = now
        demands = self._measure_demand(elapsed)
        self._adjust_rate(admitted_rate=self._admitted / elapsed)
        self._admitted = 0
        # Well above demand the limit has no effect, so stop tracking it.
        if self.rate > 1.5 * sum(demands.values()):
            self.rate = math.inf
        was_limiting = self._level != math.inf
        self._level = fair_level(demands, self.rate)
        if not was_limiting:
            self._refilled = now

    def _measure_demand(self, elapsed: float) -> dict[str, float]:
        demands = {}
        for name, entry in list(self._tenants.items()):
            # Averaged over a few intervals: a single one holds too few requests to judge by.
            entry.demand = 0.7 * entry.demand + 0.3 * entry.asked / elapsed
            entry.asked = 0
            if entry.demand < 0.01:
                del self._tenants[name]
            else:
                demands[name] = entry.demand
        return demands

    def _adjust_rate(self, admitted_rate: float) -> None:
        policy = self._policy
        overloaded = self._overloaded >= policy.overload_rate * self._finished
        if self._finished >= policy.min_calls and overloaded:
            self.rate = max(policy.min_rate, min(self.rate, admitted_rate) * policy.decrease)
        elif self._finished >= policy.min_calls or self._overloaded == 0:
            self.rate *= policy.increase
        else:
            return  # Some overload, too few results to judge: keep counting.
        self._finished = self._overloaded = 0
