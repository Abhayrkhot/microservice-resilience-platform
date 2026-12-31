"""Tunable settings. The defaults are the ones used for every reported measurement."""

from dataclasses import dataclass, fields


@dataclass(frozen=True, slots=True)
class Features:
    """The features that separate the resilient mode from the baseline."""

    breaker: bool = True
    retry_budget: bool = True
    shedding: bool = True
    rate_limit: bool = True

    @classmethod
    def parse(cls, text: str) -> "Features":
        """Parse "resilient", "baseline" or a comma-separated list of features to turn on."""
        if text == "resilient":
            return cls()
        known = {f.name for f in fields(cls)}
        wanted = set() if text == "baseline" else {part.strip() for part in text.split(",")}
        if unknown := wanted - known:
            raise ValueError(
                f"unknown features {sorted(unknown)}, expected some of {sorted(known)}"
            )
        return cls(**{name: name in wanted for name in known})


@dataclass(frozen=True, slots=True)
class BreakerPolicy:
    window_s: float = 2.0
    buckets: int = 10
    min_calls: int = 10
    failure_rate: float = 0.25
    slow_rate: float = 0.5
    # A streak trips the breaker on endpoints too quiet to fill the window. It must also have
    # lasted streak_s, so that one short stall hitting several calls at once does not count.
    streak_calls: int = 5
    streak_s: float = 0.5
    open_s: float = 2.0
    max_open_s: float = 15.0
    half_open_successes: int = 3


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_attempts: int = 2
    min_backoff_s: float = 0.005
    max_backoff_s: float = 0.025
    # Budget: retries may use this share of first attempts, plus a floor for quiet callers.
    budget_ratio: float = 0.2
    budget_min_per_s: float = 10.0
    budget_window_s: float = 10.0


@dataclass(frozen=True, slots=True)
class ShedPolicy:
    target_wait_s: float = 0.010
    interval_s: float = 0.1
    initial_limit: float = 64.0
    min_limit: float = 4.0
    max_limit: float = 512.0
    decrease: float = 0.8
    increase: float = 2.0
    # Share of the limit each priority may fill: critical, normal, sheddable.
    shares: tuple[float, float, float] = (1.0, 0.85, 0.7)


@dataclass(frozen=True, slots=True)
class RateLimitPolicy:
    interval_s: float = 0.2
    # An interval counts as overloaded when this share of admitted requests was refused downstream.
    overload_rate: float = 0.05
    min_calls: int = 10
    decrease: float = 0.9
    increase: float = 1.05
    min_rate: float = 5.0
    burst_s: float = 0.25
