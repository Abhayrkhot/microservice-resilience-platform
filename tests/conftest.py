import pytest
from prometheus_client import CollectorRegistry

from resilience.telemetry import EventLog, Metrics, Tracing


class FakeClock:
    """A clock that moves only when told to."""

    def __init__(self) -> None:
        self.now = 1000.0

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def metrics() -> Metrics:
    return Metrics(CollectorRegistry())


@pytest.fixture
def events() -> EventLog:
    return EventLog()


@pytest.fixture
def tracing() -> Tracing:
    return Tracing("test", None, 0.0)
