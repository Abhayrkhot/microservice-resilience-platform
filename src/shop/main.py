"""Process entry point: configuration, servers and shutdown."""

import asyncio
import contextlib
import gc
import json
import logging
import os
import signal
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import uvloop
from aiohttp import web
from prometheus_client import CollectorRegistry, GCCollector, ProcessCollector, generate_latest

from resilience.discovery import SliceStore, SliceWatcher, read_endpoint_file
from resilience.faults import Fault
from resilience.http import HttpTransport
from resilience.policy import Features
from resilience.telemetry import EventLog, Metrics, Tracing
from shop.service import Mode, ShopService
from shop.topology import SERVICES

log = logging.getLogger(__name__)

DATA_PORT_NAME = "http"
ADMIN_PORT_NAME = "admin"


@dataclass(frozen=True, slots=True)
class Settings:
    service: str
    host: str
    data_port: int
    admin_port: int
    features: Features
    endpoints_file: Path | None
    """Endpoint list for running outside Kubernetes. Inside it, EndpointSlices are watched."""
    otlp_endpoint: str | None
    trace_ratio: float
    fault_injection: bool
    drain_s: float

    @classmethod
    def from_env(cls, env: Mapping[str, str]) -> "Settings":
        service = env["SERVICE"]
        if service not in SERVICES:
            raise ValueError(f"unknown service {service!r}")
        endpoints_file = env.get("ENDPOINTS_FILE")
        return cls(
            service=service,
            host=env.get("HOST", "0.0.0.0"),
            data_port=int(env.get("DATA_PORT", "8080")),
            admin_port=int(env.get("ADMIN_PORT", "9090")),
            features=Features.parse(env.get("FEATURES", "resilient")),
            endpoints_file=Path(endpoints_file) if endpoints_file else None,
            otlp_endpoint=env.get("OTLP_ENDPOINT"),
            trace_ratio=float(env.get("TRACE_RATIO", "0.01")),
            fault_injection=env.get("FAULT_INJECTION", "off") == "on",
            drain_s=float(env.get("DRAIN_S", "5")),
        )


class DataServer:
    """The port that serves requests. It can be cut off and brought back to imitate a crash."""

    def __init__(self, host: str, port: int) -> None:
        self._host = host
        self._port = port
        self.address = f"{host}:{port}"
        self._server: web.Server | None = None
        self._runner: web.ServerRunner | None = None

    async def start(self, service: ShopService) -> None:
        # Cancelling the handler when the caller gives up frees its worker at once.
        self._server = web.Server(service.handle, handler_cancellation=True, access_log=None)
        self._runner = web.ServerRunner(self._server)
        await self._runner.setup()
        await self.listen()

    async def listen(self, _fault: Fault | None = None) -> None:
        assert self._runner is not None
        await web.TCPSite(self._runner, self._host, self._port, backlog=1024).start()

    async def cut(self, _fault: Fault | None = None) -> None:
        assert self._runner is not None
        assert self._server is not None
        for site in list(self._runner.sites):
            await site.stop()
        for connection in self._server.connections:
            if connection.transport is not None:
                connection.transport.abort()

    async def close(self) -> None:
        assert self._runner is not None
        await self._runner.cleanup()


def admin_app(
    service: ShopService, metrics: Metrics, events: EventLog, *, control: bool
) -> web.Application:
    """Metrics and liveness, plus the experiment controls when `control` is set."""

    async def live(_request: web.Request) -> web.Response:
        return web.Response(text="ok")

    async def show_metrics(_request: web.Request) -> web.Response:
        body = generate_latest(metrics.registry)
        return web.Response(body=body, headers={"Content-Type": "text/plain; version=0.0.4"})

    async def show_events(request: web.Request) -> web.Response:
        return web.json_response(events.since(float(request.query.get("since", "0"))))

    async def show_endpoints(_request: web.Request) -> web.Response:
        return web.json_response({n: c.endpoint_states() for n, c in service.clients.items()})

    async def start_fault(request: web.Request) -> web.Response:
        try:
            fault = Fault.from_json(await request.json())
        except (ValueError, TypeError, KeyError) as error:
            return web.json_response({"error": str(error)}, status=400)
        return web.json_response({"started_at": await service.injector.start(fault)})

    async def stop_fault(_request: web.Request) -> web.Response:
        await service.injector.stop()
        return web.json_response({})

    async def set_mode(request: web.Request) -> web.Response:
        try:
            mode = Mode.from_json(await request.json())
        except (ValueError, TypeError, KeyError) as error:
            return web.json_response({"error": str(error)}, status=400)
        service.configure(mode)
        return web.json_response({})

    app = web.Application()
    app.router.add_get("/livez", live)
    app.router.add_get("/metrics", show_metrics)
    app.router.add_get("/events", show_events)
    app.router.add_get("/endpoints", show_endpoints)
    if control:
        app.router.add_post("/fault", start_fault)
        app.router.add_delete("/fault", stop_fault)
        app.router.add_post("/mode", set_mode)
    return app


async def _watch_endpoints(
    settings: Settings, service: ShopService, group: asyncio.TaskGroup
) -> asyncio.Task[None] | None:
    """Fill in the clients' endpoints. Returns the task that keeps them current, if any."""

    def on_change(name: str, addresses: list[str]) -> None:
        service.clients[name].set_endpoints(addresses)

    if not service.clients:
        return None
    if settings.endpoints_file:
        endpoints = read_endpoint_file(settings.endpoints_file, DATA_PORT_NAME)
        for name in service.clients:
            on_change(name, endpoints[name])
        return None
    watcher = SliceWatcher(service.clients, SliceStore(DATA_PORT_NAME, on_change))
    task = group.create_task(watcher.run())
    await watcher.synced.wait()
    return task


async def run(settings: Settings) -> None:
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signum, stop.set)

    registry = CollectorRegistry()
    ProcessCollector(registry=registry)
    GCCollector(registry=registry)
    metrics = Metrics(registry)
    events = EventLog()
    tracing = Tracing(settings.service, settings.otlp_endpoint, settings.trace_ratio)
    transport = HttpTransport()
    server = DataServer(settings.host, settings.data_port)
    service = ShopService(
        settings.service,
        transport,
        metrics,
        events,
        tracing,
        settings.features,
        loop.time,
        on_crash=server.cut,
        on_crash_over=server.listen,
    )
    admin = web.AppRunner(
        admin_app(service, metrics, events, control=settings.fault_injection), access_log=None
    )
    await admin.setup()
    await web.TCPSite(admin, settings.host, settings.admin_port).start()

    async with asyncio.TaskGroup() as group:
        await server.start(service)
        watch = await _watch_endpoints(settings, service, group)
        # Everything alive now stays alive. Keeping it out of collections shortens GC pauses.
        gc.collect()
        gc.freeze()
        service.ready = True
        log.info("%s ready", settings.service)
        await stop.wait()

        # Fail the readiness probe first, so callers move away before the port closes.
        service.ready = False
        with contextlib.suppress(TimeoutError):
            stop.clear()
            await asyncio.wait_for(stop.wait(), settings.drain_s)  # A second signal cuts it short.
        await service.injector.stop()
        await server.close()
        if watch:
            watch.cancel()
    await transport.close()
    await admin.cleanup()
    tracing.close()


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def main() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    try:
        settings = Settings.from_env(os.environ)
    except (KeyError, ValueError) as error:
        sys.exit(f"bad configuration: {error}")
    uvloop.run(run(settings))


if __name__ == "__main__":
    main()
