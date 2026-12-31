import asyncio
from collections import Counter
from collections.abc import Callable

import pytest

from resilience.client import CallFailed, DependencyClient, Outcome, Reply
from resilience.context import PRIORITY_HEADER, RequestContext
from resilience.policy import BreakerPolicy, Features, RetryPolicy
from resilience.shedding import Priority
from resilience.telemetry import EventLog, Metrics, Tracing

OK = Reply(Outcome.OK)
FAST_RETRY = RetryPolicy(min_backoff_s=0, max_backoff_s=0)
# Trips on the tenth bad call, without a wait.
QUICK_BREAKER = BreakerPolicy(streak_calls=1000)


class FakeNetwork:
    """Endpoints whose behaviour a test sets by address."""

    def __init__(self) -> None:
        self.calls: Counter[str] = Counter()
        self.headers: list[dict[str, str]] = []
        self.replies: dict[str, Outcome] = {}
        self.hung: set[str] = set()

    async def __call__(self, endpoint: str, path: str, headers: dict[str, str]) -> Reply:
        self.calls[endpoint] += 1
        self.headers.append(headers)
        if endpoint in self.hung:
            await asyncio.sleep(60)
        return Reply(self.replies.get(endpoint, Outcome.OK))


@pytest.fixture
def network() -> FakeNetwork:
    return FakeNetwork()


Build = Callable[..., DependencyClient]


@pytest.fixture
def build(network: FakeNetwork, metrics: Metrics, events: EventLog, tracing: Tracing) -> Build:
    def make(features: str = "resilient", endpoints: str = "abc") -> DependencyClient:
        client = DependencyClient(
            "dep", 0.05, network, metrics, events, tracing,
            asyncio.get_running_loop().time, Features.parse(features), QUICK_BREAKER, FAST_RETRY,
        )  # fmt: skip
        client.set_endpoints(endpoints)
        return client

    return make


async def call(
    client: DependencyClient,
    *,
    left_s: float = 1.0,
    idempotent: bool = True,
    optional: bool = False,
    priority: Priority = Priority.NORMAL,
) -> Outcome:
    context = RequestContext(asyncio.get_running_loop().time() + left_s, priority)
    try:
        reply = await client.call("/", context, optional=optional, idempotent=idempotent)
    except CallFailed as error:
        return error.outcome
    return reply.outcome


async def test_spreads_calls_evenly(build: Build, network: FakeNetwork) -> None:
    client = build()
    for _ in range(30):
        await call(client)
    assert network.calls == {"a": 10, "b": 10, "c": 10}


@pytest.mark.parametrize("features", ["resilient", "baseline"])
async def test_retries_on_another_endpoint(
    build: Build, network: FakeNetwork, features: str
) -> None:
    client = build(features)
    network.replies["a"] = Outcome.ERROR
    assert await call(client) is Outcome.OK
    assert network.calls == {"a": 1, "b": 1}


async def test_gives_up_after_one_retry(build: Build, network: FakeNetwork) -> None:
    client = build("baseline")
    network.replies = dict.fromkeys("abc", Outcome.ERROR)
    assert await call(client) is Outcome.ERROR
    assert network.calls.total() == 2


@pytest.mark.parametrize(
    ("outcome", "idempotent", "attempts"),
    [
        (Outcome.ERROR, False, 1),
        (Outcome.DISCONNECT, False, 1),
        (Outcome.CONNECT, False, 2),
        (Outcome.OVERLOAD, False, 2),
        (Outcome.UPSTREAM, True, 1),
        (Outcome.UPSTREAM_OVERLOAD, True, 1),
        (Outcome.OVERLOAD, True, 2),
        (Outcome.DISCONNECT, True, 2),
    ],
)
async def test_retries_only_when_safe_and_useful(
    build: Build, network: FakeNetwork, outcome: Outcome, idempotent: bool, attempts: int
) -> None:
    client = build()
    network.replies = dict.fromkeys("abc", outcome)
    assert await call(client, idempotent=idempotent) is outcome
    assert network.calls.total() == attempts


async def test_optional_calls_need_not_be_retried(build: Build, network: FakeNetwork) -> None:
    client = build("baseline")
    client.configure(Features.parse("baseline"), 0.05, retry_optional=False)
    network.replies = dict.fromkeys("abc", Outcome.ERROR)
    await call(client, optional=True)
    assert network.calls.total() == 1
    await call(client)
    assert network.calls.total() == 3


async def test_cancelled_calls_are_counted_as_such(
    build: Build, network: FakeNetwork, metrics: Metrics
) -> None:
    client = build(endpoints="a")
    network.hung.add("a")
    task = asyncio.create_task(call(client))
    await asyncio.sleep(0.01)
    task.cancel()
    await asyncio.wait([task])
    labels = {"dependency": "dep", "outcome": "cancelled"}
    assert metrics.registry.get_sample_value("dependency_attempts_total", labels) == 1


async def test_retry_budget_limits_retries(build: Build, network: FakeNetwork) -> None:
    client = build("retry_budget")
    network.replies = dict.fromkeys("abc", Outcome.ERROR)
    for _ in range(300):
        await call(client)
    # A full budget of 100, then a fifth of the calls.
    assert network.calls.total() == pytest.approx(300 + 100 + 60, abs=5)


async def test_stops_calling_a_bad_endpoint(
    build: Build, network: FakeNetwork, events: EventLog
) -> None:
    client = build()
    network.replies["b"] = Outcome.ERROR
    for _ in range(300):
        assert await call(client) is Outcome.OK
    assert network.calls["b"] == 10
    opened = events.since(0)
    assert [(e["endpoint"], e["state"]) for e in opened] == [("b", "open")]


async def test_fails_at_once_when_every_endpoint_is_bad(build: Build, network: FakeNetwork) -> None:
    client = build()
    network.replies = dict.fromkeys("abc", Outcome.ERROR)
    for _ in range(100):
        await call(client)
    before = network.calls.total()
    assert await call(client) is Outcome.CIRCUIT_OPEN
    assert network.calls.total() == before


@pytest.mark.parametrize("outcome", [Outcome.OVERLOAD, Outcome.UPSTREAM])
async def test_overload_and_upstream_failures_do_not_open_breakers(
    build: Build, network: FakeNetwork, events: EventLog, outcome: Outcome
) -> None:
    client = build()
    network.replies = dict.fromkeys("abc", outcome)
    for _ in range(100):
        await call(client)
    assert events.since(0) == []


async def test_timeout_is_a_failure_of_the_endpoint(
    build: Build, network: FakeNetwork, events: EventLog
) -> None:
    client = build(endpoints="a")
    network.hung.add("a")
    outcomes = await asyncio.gather(*(call(client) for _ in range(10)))
    assert set(outcomes) <= {Outcome.TIMEOUT, Outcome.CIRCUIT_OPEN}
    assert [e["state"] for e in events.since(0)] == ["open"]


async def test_running_out_of_time_is_not(
    build: Build, network: FakeNetwork, events: EventLog
) -> None:
    client = build(endpoints="a")
    network.hung.add("a")
    outcomes = await asyncio.gather(*(call(client, left_s=0.02) for _ in range(20)))
    assert set(outcomes) == {Outcome.DEADLINE}
    assert await call(client, left_s=-1) is Outcome.DEADLINE
    assert network.calls["a"] == 20, "no request goes out after the deadline"
    assert events.since(0) == []


async def test_cancelled_probe_does_not_block_recovery(
    build: Build, network: FakeNetwork, events: EventLog
) -> None:
    client = build(endpoints="a")
    network.replies["a"] = Outcome.ERROR
    for _ in range(10):
        await call(client)
    breaker = client._endpoints[0].breaker
    assert breaker is not None
    breaker._retry_at = 0
    network.hung.add("a")
    probe = asyncio.create_task(call(client))
    await asyncio.sleep(0.01)
    assert await call(client) is Outcome.CIRCUIT_OPEN
    probe.cancel()
    await asyncio.wait([probe])
    network.hung.clear()
    network.replies.clear()
    for _ in range(3):
        assert await call(client) is Outcome.OK
    assert events.since(0)[-1]["state"] == "closed"


async def test_no_endpoints(build: Build) -> None:
    assert await call(build(endpoints="")) is Outcome.NO_ENDPOINT


async def test_endpoint_updates_keep_what_is_known(build: Build, network: FakeNetwork) -> None:
    client = build()
    network.replies["b"] = Outcome.ERROR
    for _ in range(60):
        await call(client)
    client.set_endpoints("bcd")
    for _ in range(60):
        await call(client)
    assert network.calls["b"] == 10
    assert network.calls["d"] > 0


@pytest.mark.parametrize(
    ("priority", "optional", "sent"),
    [
        (Priority.NORMAL, False, Priority.NORMAL),
        (Priority.NORMAL, True, Priority.SHEDDABLE),
        (Priority.CRITICAL, True, Priority.CRITICAL),
    ],
)
async def test_priority_sent_downstream(
    build: Build, network: FakeNetwork, priority: Priority, optional: bool, sent: Priority
) -> None:
    await call(build(), priority=priority, optional=optional)
    assert network.headers[0][PRIORITY_HEADER] == str(int(sent))
