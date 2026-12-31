"""One service at a time over real sockets, with its dependencies faked."""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import aiohttp
import aiohttp.web
import pytest
from aiohttp.test_utils import unused_port
from prometheus_client import CollectorRegistry

from resilience.client import Outcome, Reply
from resilience.context import DEADLINE_HEADER, DEGRADED_HEADER, OVERLOAD_HEADER
from resilience.http import HttpTransport
from resilience.policy import Features
from resilience.telemetry import EventLog, Metrics, Tracing
from shop.main import DataServer, admin_app
from shop.service import ShopService


class FakeDependencies:
    """Answers for every dependency. Endpoints are named after their service."""

    def __init__(self) -> None:
        self.outcomes: dict[str, Outcome] = {}
        self.called: list[str] = []

    async def __call__(self, endpoint: str, path: str, headers: dict[str, str]) -> Reply:
        self.called.append(endpoint)
        return Reply(self.outcomes.get(endpoint, Outcome.OK))


class Running:
    def __init__(self, service: ShopService, metrics: Metrics, address: str, admin: str) -> None:
        self.service = service
        self.metrics = metrics
        self.address = address
        self.admin = admin
        self.http = aiohttp.ClientSession()

    async def get(self, path: str, **headers: str) -> tuple[int, dict[str, str]]:
        names = {name.replace("_", "-"): value for name, value in headers.items()}
        async with self.http.get(f"http://{self.address}{path}", headers=names) as response:
            return response.status, dict(response.headers)

    def count(self, path: str, outcome: str) -> float:
        labels = {"route": path, "outcome": outcome}
        return self.metrics.registry.get_sample_value("requests_total", labels) or 0.0


@asynccontextmanager
async def running(
    name: str, dependencies: FakeDependencies, features: str = "resilient"
) -> AsyncIterator[Running]:
    metrics = Metrics(CollectorRegistry())
    events = EventLog()
    server = DataServer("127.0.0.1", unused_port())
    service = ShopService(
        name, dependencies, metrics, events, Tracing(name, None, 0), Features.parse(features),
        asyncio.get_running_loop().time, on_crash=server.cut, on_crash_over=server.listen,
    )  # fmt: skip
    for dependency, client in service.clients.items():
        client.set_endpoints([dependency])
    await server.start(service)
    service.ready = True
    admin_port = unused_port()
    admin = aiohttp.web.AppRunner(admin_app(service, metrics, events, control=True))
    await admin.setup()
    await aiohttp.web.TCPSite(admin, "127.0.0.1", admin_port).start()
    system = Running(service, metrics, server.address, f"127.0.0.1:{admin_port}")
    try:
        yield system
    finally:
        await system.http.close()
        await service.injector.stop()
        await server.close()
        await admin.cleanup()


@pytest.fixture
def dependencies() -> FakeDependencies:
    return FakeDependencies()


async def test_page_calls_its_dependencies(dependencies: FakeDependencies) -> None:
    async with running("gateway", dependencies) as gateway:
        status, headers = await gateway.get("/page/cart")
        assert status == 200
        assert DEGRADED_HEADER not in headers
        assert dependencies.called[0] == "auth"
        assert sorted(dependencies.called[1:]) == ["cart", "promotions"]
        assert gateway.count("/page/cart", "ok") == 1
        assert (await gateway.get("/page/unknown"))[0] == 404


@pytest.mark.parametrize("features", ["resilient", "baseline"])
async def test_page_survives_without_optional_parts(
    dependencies: FakeDependencies, features: str
) -> None:
    dependencies.outcomes["promotions"] = Outcome.ERROR
    async with running("gateway", dependencies, features) as gateway:
        status, headers = await gateway.get("/page/cart")
        assert status == 200
        assert headers[DEGRADED_HEADER] == "1"


@pytest.mark.parametrize(
    ("outcome", "status", "overload"),
    [
        (Outcome.ERROR, 502, None),
        (Outcome.UPSTREAM, 502, None),
        (Outcome.OVERLOAD, 503, "upstream"),
        (Outcome.UPSTREAM_OVERLOAD, 503, "upstream"),
    ],
)
async def test_required_dependency_fails(
    dependencies: FakeDependencies, outcome: Outcome, status: int, overload: str | None
) -> None:
    dependencies.outcomes["pricing"] = outcome
    async with running("cart", dependencies) as cart:
        got, headers = await cart.get("/call")
        assert got == status
        assert headers.get(OVERLOAD_HEADER) == overload


async def test_bad_headers_and_late_requests(dependencies: FakeDependencies) -> None:
    async with running("cart", dependencies) as cart:
        assert (await cart.get("/call", x_priority="9"))[0] == 400
        assert (await cart.get("/call", **{DEADLINE_HEADER: "soon"}))[0] == 400
        assert (await cart.get("/call", **{DEADLINE_HEADER: "0"}))[0] == 504
        assert dependencies.called == []


async def fault(system: Running, **body: object) -> tuple[int, dict[str, float]]:
    async with system.http.post(f"http://{system.admin}/fault", json=body) as response:
        return response.status, await response.json()


async def test_latency_and_error_faults_end_by_themselves(dependencies: FakeDependencies) -> None:
    async with running("tax", dependencies) as tax:
        status, answer = await fault(tax, kind="latency", delay_s=0.2, duration_s=0.3)
        assert status == 200
        assert abs(answer["started_at"] - time.time()) < 0.1
        started = time.perf_counter()
        assert (await tax.get("/call"))[0] == 200
        assert time.perf_counter() - started > 0.2

        await fault(tax, kind="error", duration_s=0.1)
        assert (await tax.get("/call"))[0] == 500
        await asyncio.sleep(0.12)
        assert (await tax.get("/call"))[0] == 200


async def test_hang_covers_health_checks_and_frees_workers(dependencies: FakeDependencies) -> None:
    async with running("tax", dependencies) as tax:
        await fault(tax, kind="hang", duration_s=30)
        for path in ("/call", "/healthz"):
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.05):
                    await tax.get(path)
        await asyncio.sleep(0.05)
        assert tax.count("/call", "cancelled") == 1
        async with tax.http.delete(f"http://{tax.admin}/fault") as response:
            assert response.status == 200
        assert (await tax.get("/call"))[0] == 200


async def test_crash_cuts_and_refuses_connections(dependencies: FakeDependencies) -> None:
    async with running("tax", dependencies) as tax:
        transport = HttpTransport()
        assert (await transport(tax.address, "/call", {})).outcome is Outcome.OK
        await fault(tax, kind="crash", duration_s=0.2)
        for _ in range(3):
            assert (await transport(tax.address, "/call", {})).outcome is Outcome.CONNECT
        await asyncio.sleep(0.25)
        assert (await transport(tax.address, "/call", {})).outcome is Outcome.OK
        await transport.close()


async def test_faults_replaced_in_a_hurry_do_not_overlap(dependencies: FakeDependencies) -> None:
    async with running("tax", dependencies) as tax:
        crashes = (fault(tax, kind="crash", duration_s=0.05 * (i % 2) + 0.01) for i in range(12))
        await asyncio.gather(*crashes)
        assert (await fault(tax, kind="crash", duration_s=30))[0] == 200
        with pytest.raises(aiohttp.ClientConnectorError):
            await tax.get("/call")
        await tax.service.injector.stop()
        assert (await tax.get("/call"))[0] == 200


async def test_capacity_loss_sheds_and_recovers(dependencies: FakeDependencies) -> None:
    async with running("ranking", dependencies) as ranking:
        await fault(ranking, kind="capacity", workers=1, delay_s=0.01, duration_s=30)
        replies = await asyncio.gather(*(ranking.get("/call") for _ in range(100)))
        refused = [headers for status, headers in replies if status == 503]
        assert refused
        assert all(headers[OVERLOAD_HEADER] == "self" for headers in refused)
        await ranking.service.injector.stop()
        assert (await ranking.get("/call"))[0] == 200


@pytest.mark.parametrize(
    "body",
    [
        {"kind": "flood", "duration_s": 1},
        {"kind": "error"},
        {"kind": "error", "duration_s": 0},
        {"kind": "error", "duration_s": 5, "rate": 2},
        {"kind": "error", "duration_s": 5, "delay_s": 1},
        {"kind": "latency", "duration_s": 5},
        {"kind": "capacity", "duration_s": 5},
        {"kind": "error", "duration_s": 5, "workers": 1},
        {"kind": "error", "duration_s": 5, "colour": 1},
    ],
)
async def test_bad_faults_are_rejected(
    dependencies: FakeDependencies, body: dict[str, object]
) -> None:
    async with running("tax", dependencies) as tax:
        assert (await fault(tax, **body))[0] == 400
        assert tax.service.injector.active is None


async def test_mode_can_change_while_running(dependencies: FakeDependencies) -> None:
    async with running("gateway", dependencies) as gateway:
        url = f"http://{gateway.admin}/mode"
        for body, status in (
            ({"features": "baseline", "timeout_scale": 2, "max_queue": 8}, 200),
            ({"features": "magic"}, 400),
            ({"features": "baseline", "colour": 1}, 400),
            ({}, 400),
        ):
            async with gateway.http.post(url, json=body) as response:
                assert response.status == status
        assert (await gateway.get("/page/home"))[0] == 200
        async with gateway.http.get(f"http://{gateway.admin}/endpoints") as response:
            assert (await response.json())["catalog"] == {"catalog": None}
