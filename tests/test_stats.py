import pytest

from bench.stats import Histogram, reduction


def test_percentiles_round_up() -> None:
    histogram = Histogram.of(i / 1000 for i in range(1, 101))
    assert histogram.percentile(50) == 50
    assert histogram.percentile(99) == 99
    assert histogram.percentile(99.5) == 100
    assert Histogram.of([0.0101]).percentile(1) == 11
    assert Histogram().percentile(99) is None


def test_merge_and_round_trip() -> None:
    a, b = Histogram.of([0.001] * 99), Histogram.of([2.0])
    merged = Histogram.merged([a, Histogram.from_json(b.to_json())])
    assert merged.total == 100
    assert merged.percentile(99) == 1
    assert merged.percentile(99.1) == 2000
    assert a.total == 99


def test_reduction() -> None:
    assert reduction(200, 100) == pytest.approx(0.5)
