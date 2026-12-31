"""The program every service runs: admission, own work, downstream calls, answer."""

import asyncio
import math
import random
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from typing import Any

from aiohttp import web
from opentelemetry.context import Context as TraceContext

from resilience.client import CallFailed, DependencyClient, Outcome, Transport
from resilience.context import (
    DEGRADED_HEADER,
    OVERLOAD_HEADER,
    TENANT_HEADER,
    RequestContext,
    read_context,
)
from resilience.faults import Fault, FaultInjector, FaultKind, Hook
from resilience.http import OVERLOAD_SELF, OVERLOAD_UPSTREAM
from resilience.policy import Features, RateLimitPolicy, ShedPolicy
from resilience.ratelimit import AdaptiveRateLimiter
from resilience.shedding import LoadShedder, Priority
from resilience.telemetry import EventLog, Metrics, Tracing, end_span
from shop.topology import (
    DEADLINE_S,
    GATEWAY,
    PAGES,
    SERVICES,
    Call,
    Stage,
    dependencies,
    timeout_s,
)
from shop.workers import QueueFull, WorkerPool

CALL_PATH = "/call"
PAGE_PREFIX = "/page/"
HEALTH_PATH = "/healthz"

# Spread of the lognormal work time: the 99th percentile is about 2.5 times the median.
_WORK_SIGMA = 0.4


@dataclass(frozen=True, slots=True)
class Mode:
    """What can be changed while a service runs, to compare variants on the same processes."""

    features: Features
    timeout_scale: float = 1.0
    max_queue: int = 64
    """Requests that may wait for a worker, whatever the load shedder says."""
    retry_optional: bool = True

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> "Mode":
        """Raises ValueError, TypeError or KeyError when the data does not describe a mode."""
        types = {"timeout_scale": float, "max_queue": int, "retry_optional": bool}
        values = {name: types[name](value) for name, value in data.items() if name != "features"}
        return cls(Features.parse(data["features"]), **values)


@dataclass(frozen=True, slots=True)
class _Route:
    path: str
    stages: tuple[Stage, ...]
    # Set at the gateway, which decides priority itself. Other services take the caller's.
    priority: Priority | None = None
    limiter: AdaptiveRateLimiter | None = None


@dataclass(frozen=True, slots=True)
class _Answer:
    status: int
    outcome: str
    overload: str | None = None
    degraded: bool = False


class _Refused(Exception):
    """The request ends here, with this answer."""

    def __init__(self, answer: _Answer) -> None:
        super().__init__(answer.outcome)
        self.answer = answer


_RATE_LIMITED = _Answer(429, "rate_limited", overload=OVERLOAD_SELF)
_SHED = _Answer(503, "shed", overload=OVERLOAD_SELF)
_QUEUE_FULL = _Answer(503, "queue_full", overload=OVERLOAD_SELF)
_UPSTREAM_OVERLOAD = _Answer(503, "upstream_overload", overload=OVERLOAD_UPSTREAM)
_UPSTREAM_FAILED = _Answer(502, "upstream_failed")
_DEADLINE = _Answer(504, "deadline")
_INJECTED = _Answer(500, "injected_error")
_BAD_REQUEST = _Answer(400, "bad_request")
_CANCELLED = _Answer(499, "cancelled")


async def _no_hook(_fault: Fault) -> None:
    return


class ShopService:
    def __init__(
        self,
        name: str,
        transport: Transport,
        metrics: Metrics,
        events: EventLog,
        tracing: Tracing,
        features: Features,
        clock: Callable[[], float],
        on_crash: Hook = _no_hook,
        on_crash_over: Hook = _no_hook,
    ) -> None:
        self._spec = SERVICES[name]
        self._is_edge = name == GATEWAY
        self._metrics = metrics
        self._tracing = tracing
        self._clock = clock
        self._on_crash = on_crash
        self._on_crash_over = on_crash_over
        mode = Mode(features)
        self._workers = WorkerPool(self._spec.workers, mode.max_queue)
        self.clients = {
            dep: DependencyClient(
                dep, timeout_s(dep), transport, metrics, events, tracing, clock, features
            )
            for dep in dependencies(name)
        }
        self.injector = FaultInjector(metrics, self._start_fault, self._stop_fault)
        self.ready = False
        self.configure(mode)

    def configure(self, mode: Mode) -> None:
        """Switch to another mode, forgetting everything learned so far."""
        features = mode.features
        self._shedder = LoadShedder(ShedPolicy(), self._clock) if features.shedding else None
        self._workers.max_queue = mode.max_queue
        for name, client in self.clients.items():
            client.configure(
                features, timeout_s(name) * mode.timeout_scale, retry_optional=mode.retry_optional
            )
        self._routes = {route.path: route for route in self._build_routes(features)}

    def _build_routes(self, features: Features) -> list[_Route]:
        if not self._is_edge:
            return [_Route(CALL_PATH, self._spec.stages)]
        return [
            _Route(
                PAGE_PREFIX + page.name,
                page.stages,
                page.priority,
                AdaptiveRateLimiter(RateLimitPolicy(), self._clock)
                if features.rate_limit
                else None,
            )
            for page in PAGES.values()
        ]

    async def handle(self, request: web.BaseRequest) -> web.Response:
        if request.path == HEALTH_PATH:
            await self.injector.disturb_health()
            return web.Response(status=200 if self.ready else 503)
        route = self._routes.get(request.path)
        if route is None:
            return web.Response(status=404)

        started = self._clock()
        span, trace = self._tracing.start_request(
            f"{self._spec.name} {route.path}", request.headers, is_edge=self._is_edge
        )
        answer = _CANCELLED
        try:
            answer = await self._answer(route, request.headers, started, trace)
        finally:
            self._metrics.requests.labels(route.path, answer.outcome).inc()
            self._metrics.request_seconds.labels(route.path).observe(self._clock() - started)
            end_span(span, answer.outcome, ok=answer.status == 200)

        headers = {}
        if answer.overload:
            headers[OVERLOAD_HEADER] = answer.overload
        if answer.degraded:
            headers[DEGRADED_HEADER] = "1"
        return web.Response(status=answer.status, headers=headers)

    async def _answer(
        self, route: _Route, headers: Mapping[str, str], started: float, trace: TraceContext | None
    ) -> _Answer:
        try:
            context = read_context(headers, started, DEADLINE_S, trace)
        except ValueError:
            return _BAD_REQUEST
        if route.priority is not None:
            context = replace(context, priority=route.priority)
        if route.limiter and not route.limiter.try_admit(headers.get(TENANT_HEADER, "")):
            self._metrics.rate_limited.labels(route.path).inc()
            return _RATE_LIMITED
        try:
            degraded = await self._run(route.stages, context)
            answer = _Answer(200, "ok", degraded=degraded)
        except _Refused as refused:
            answer = refused.answer
        if route.limiter:
            route.limiter.on_result(overloaded=answer.overload is not None)
        return answer

    async def _run(self, stages: tuple[Stage, ...], context: RequestContext) -> bool:
        """Do the work of one request. Returns whether something optional is missing."""
        if self.injector.should_fail():
            raise _Refused(_INJECTED)
        if self._spec.work_ms:
            await self._work(context)
        degraded = False
        for stage in stages:
            degraded |= await self._call_all(stage, context)
        return degraded

    async def _work(self, context: RequestContext) -> None:
        shedder = self._shedder
        if shedder and not shedder.try_admit(context.priority):
            self._metrics.shed.labels(context.priority.name.lower()).inc()
            raise _Refused(_SHED)
        try:
            queued = self._clock()
            await self._workers.acquire()
            try:
                now = self._clock()
                if shedder:
                    shedder.observe_wait(now - queued)
                    self._metrics.concurrency_limit.set(shedder.limit)
                if now >= context.deadline:
                    raise _Refused(_DEADLINE)
                await self.injector.disturb_work()
                await asyncio.sleep(
                    random.lognormvariate(math.log(self._spec.work_ms / 1000), _WORK_SIGMA)
                )
            finally:
                self._workers.release()
        except QueueFull:
            raise _Refused(_QUEUE_FULL) from None
        finally:
            if shedder:
                shedder.done()

    async def _call_all(self, stage: Stage, context: RequestContext) -> bool:
        if len(stage) == 1:
            return await self._call(stage[0], context)
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(self._call(call, context)) for call in stage]
        except ExceptionGroup as errors:
            # The first failure cancelled the other calls, and its answer is the answer.
            raise errors.exceptions[0] from None
        return any(task.result() for task in tasks)

    async def _call(self, call: Call, context: RequestContext) -> bool:
        """Make one downstream call. Returns whether its answer is missing something."""
        try:
            reply = await self.clients[call.service].call(
                CALL_PATH, context, optional=call.optional, idempotent=call.idempotent
            )
        except CallFailed as error:
            if call.optional:
                return True
            if error.outcome in (Outcome.OVERLOAD, Outcome.UPSTREAM_OVERLOAD):
                raise _Refused(_UPSTREAM_OVERLOAD) from None
            if error.outcome is Outcome.DEADLINE:
                raise _Refused(_DEADLINE) from None
            raise _Refused(_UPSTREAM_FAILED) from None
        return reply.degraded

    async def _start_fault(self, fault: Fault) -> None:
        if fault.kind is FaultKind.CRASH:
            await self._on_crash(fault)
        elif fault.kind is FaultKind.CAPACITY:
            self._workers.resize(fault.workers)

    async def _stop_fault(self, fault: Fault) -> None:
        if fault.kind is FaultKind.CRASH:
            await self._on_crash_over(fault)
        elif fault.kind is FaultKind.CAPACITY:
            self._workers.resize(self._spec.workers)
