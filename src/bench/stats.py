"""Latency histograms and percentiles."""

import math
from collections import Counter
from collections.abc import Iterable


class Histogram:
    """Latencies rounded up to whole milliseconds. Small enough to keep in result files."""

    def __init__(self, counts: dict[int, int] | None = None) -> None:
        self.counts = Counter(counts or {})

    @classmethod
    def of(cls, seconds: Iterable[float]) -> "Histogram":
        return cls(Counter(math.ceil(s * 1000) for s in seconds))

    @classmethod
    def merged(cls, parts: Iterable["Histogram"]) -> "Histogram":
        total = cls()
        for part in parts:
            total.counts.update(part.counts)
        return total

    @property
    def total(self) -> int:
        return self.counts.total()

    def percentile(self, percent: float) -> int | None:
        """Smallest latency in ms that at least `percent` of the requests did not exceed."""
        if not self.counts:
            return None
        rank = math.ceil(self.total * percent / 100)
        seen = 0
        for value in sorted(self.counts):
            seen += self.counts[value]
            if seen >= rank:
                return value
        raise AssertionError("rank is never above the total")

    def share_above(self, limit_ms: int) -> float:
        above = sum(count for value, count in self.counts.items() if value > limit_ms)
        return above / self.total

    def to_json(self) -> dict[str, int]:
        return {str(value): self.counts[value] for value in sorted(self.counts)}

    @classmethod
    def from_json(cls, data: dict[str, int]) -> "Histogram":
        return cls({int(value): count for value, count in data.items()})


def reduction(baseline: float, improved: float) -> float:
    """How much lower `improved` is, as a share of the baseline."""
    return 1 - improved / baseline
