"""Client for one dependency: endpoint choice, timeout, retry and circuit breaking."""

import asyncio
import enum
import random
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from typing import Protocol

from resilience.breaker import CircuitBreaker, State
from resilience.context import RequestContext
from resilience.policy import BreakerPolicy, Features, RetryPolicy
from resilience.retry import RetryBudget
from resilience.telemetry import EventLog, Metrics, Tracing, end_span


class Outcome(enum.Enum):
    OK = "ok"
    ERROR = "error"
    """The endpoint itself failed."""
    UPSTREAM = "upstream"
    """The endpoint is fine, but something it needs is not."""
    OVERLOAD = "overload"
    """The endpoint refused the call because it has too much to do. Another may have room."""
    UPSTREAM_OVERLOAD = "upstream_overload"
    """Something the endpoint needs refused its call, and it has already tried again."""
    TIMEOUT = "timeout"
    CONNECT = "connect"
    """No connection could be made, so the request was not sent."""
    DISCONNECT = "disconnect"
    """The connection broke after the request may have been sent."""
    CIRCUIT_OPEN = "circuit_open"
    NO_ENDPOINT = "no_endpoint"
    DEADLINE = "deadline"
    """The caller's own deadline passed. Says nothing about the endpoint."""
    CANCELLED = "cancelled"
    """The caller gave up, usually because another call for the same request failed."""


# Evidence that the endpoint is unhealthy. An overloaded endpoint is not: taking it out would
# move its load to the others and overload them too.
_ENDPOINT_FAILURES = {Outcome.ERROR, Outcome.TIMEOUT, Outcome.CONNECT, Outcome.DISCONNECT}
_RETRYABLE = _ENDPOINT_FAILURES | {Outcome.OVERLOAD}
# The request was certainly not processed, so repeating it is safe whatever it does.
_NOT_STARTED = {Outcome.CONNECT, Outcome.OVERLOAD}


class CallFailed(Exception):
    def __init__(self, dependency: str, outcome: Outcome) -> None:
        super().__init__(f"{dependency}: {outcome.value}")
        self.outcome = outcome


@dataclass(frozen=True, slots=True)
class Reply:
    outcome: Outcome
    degraded: bool = False


class Transport(Protocol):
    """Sends one request. Reports connection problems as an outcome, not as an exception."""

    async def __call__(self, endpoint: str, path: str, headers: dict[str, str]) -> Reply: ...


@dataclass(slots=True)
class _Endpoint:
    address: str
    breaker: CircuitBreaker | None


class DependencyClient:
    """Calls one dependency, spreading calls over its endpoints."""

    def __init__(
        self,
        name: str,
        timeout_s: float,
        transport: Transport,
        metrics: Metrics,
        events: EventLog,
        tracing: Tracing,
        clock: Callable[[], float],
        features: Features,
        breaker_policy: BreakerPolicy | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self.name = name
        self._transport = transport
        self._metrics = metrics
        self._events = events
        self._tracing = tracing
        self._clock = clock
        self._breaker_policy = breaker_policy or BreakerPolicy()
        self._retry = retry_policy or RetryPolicy()
        self._endpoints: list[_Endpoint] = []
        self._next = 0
        self._attempts = {o: metrics.attempts.labels(name, o.value) for o in Outcome}
        self.configure(features, timeout_s, retry_optional=True)

    def configure(self, features: Features, timeout_s: float, *, retry_optional: bool) -> None:
        """Apply settings and forget everything learned so far."""
        self._timeout_s = timeout_s
        self._retry_optional = retry_optional
        self._use_breaker = features.breaker
        self._budget = RetryBudget(self._retry, self._clock) if features.retry_budget else None
        self._endpoints = [self._new_endpoint(e.address) for e in self._endpoints]
        self._count_open()

    def set_endpoints(self, addresses: Iterable[str]) -> None:
        """Replace the endpoint list, keeping what is known about endpoints that stay."""
        known = {e.address: e for e in self._endpoints}
        self._endpoints = [known.get(a) or self._new_endpoint(a) for a in sorted(set(addresses))]
        self._count_open()

    def endpoint_states(self) -> dict[str, str | None]:
        """Breaker state of every current endpoint, or None where there is no breaker."""
        return {e.address: e.breaker.state.value if e.breaker else None for e in self._endpoints}

    async def call(
        self, path: str, context: RequestContext, *, optional: bool, idempotent: bool
    ) -> Reply:
        """Call the dependency, retrying once elsewhere if that is safe. Raises CallFailed."""
        if self._budget:
            self._budget.on_first_attempt()
        attempts = self._retry.max_attempts if self._retry_optional or not optional else 1
        tried: str | None = None
        attempt = 1
        while True:
            endpoint, permit = self._choose(avoid=tried)
            reply = await self._attempt(endpoint, permit, path, context, optional=optional)
            if reply.outcome is Outcome.OK:
                return reply
            if attempt == attempts or not self._may_retry(reply.outcome, idempotent=idempotent):
                raise CallFailed(self.name, reply.outcome)
            attempt += 1
            tried = endpoint.address
            pause = random.uniform(self._retry.min_backoff_s, self._retry.max_backoff_s)
            await asyncio.sleep(pause)

    def _may_retry(self, outcome: Outcome, *, idempotent: bool) -> bool:
        if outcome not in _RETRYABLE or not (idempotent or outcome in _NOT_STARTED):
            return False
        if self._budget is None or self._budget.try_spend():
            return True
        self._metrics.retries_denied.labels(self.name).inc()
        return False

    def _choose(self, avoid: str | None) -> tuple[_Endpoint, int]:
        """Take the next endpoint that may be called, and `avoid` only if there is no other."""
        count = len(self._endpoints)
        if count == 0:
            self._attempts[Outcome.NO_ENDPOINT].inc()
            raise CallFailed(self.name, Outcome.NO_ENDPOINT)
        start = self._next
        self._next = (start + 1) % count
        order = [self._endpoints[(start + i) % count] for i in range(count)]
        if avoid is not None:
            order.sort(key=lambda e: e.address == avoid)
        for endpoint in order:
            if endpoint.breaker is None:
                return endpoint, 0
            permit = endpoint.breaker.try_acquire()
            if permit is not None:
                return endpoint, permit
        self._attempts[Outcome.CIRCUIT_OPEN].inc()
        raise CallFailed(self.name, Outcome.CIRCUIT_OPEN)

    async def _attempt(
        self,
        endpoint: _Endpoint,
        permit: int,
        path: str,
        context: RequestContext,
        *,
        optional: bool,
    ) -> Reply:
        started = self._clock()
        left = context.deadline - started
        outcome = Outcome.CANCELLED  # What it stays if this coroutine is cancelled below.
        span = None
        try:
            if left <= 0:
                outcome = Outcome.DEADLINE
                return Reply(outcome)
            headers = context.headers(started, optional=optional)
            span = self._tracing.start_call(self.name, context.trace, headers)
            if span:
                span.set_attribute("server.address", endpoint.address)
            try:
                async with asyncio.timeout(min(self._timeout_s, left)):
                    reply = await self._transport(endpoint.address, path, headers)
                outcome = reply.outcome
            except TimeoutError:
                # Only a full timeout is evidence against the endpoint.
                outcome = Outcome.TIMEOUT if left >= self._timeout_s else Outcome.DEADLINE
                reply = Reply(outcome)
            return reply
        finally:
            self._attempts[outcome].inc()
            end_span(span, outcome.value, ok=outcome is Outcome.OK)
            if endpoint.breaker:
                failed = outcome in _ENDPOINT_FAILURES
                if failed or outcome is Outcome.OK:
                    duration = self._clock() - started
                    endpoint.breaker.record(permit, failed=failed, duration_s=duration)
                else:
                    endpoint.breaker.release(permit)

    def _new_endpoint(self, address: str) -> _Endpoint:
        if not self._use_breaker:
            return _Endpoint(address, None)

        def on_transition(state: State, reason: str) -> None:
            self._events.add(self.name, address, state, reason)
            self._metrics.breaker_transitions.labels(self.name, state.value).inc()
            self._count_open()

        # Half the timeout is far above normal for any service, and still leaves the caller
        # an answer, so slowness is caught before it turns into failures.
        slow_call_s = self._timeout_s / 2
        breaker = CircuitBreaker(self._breaker_policy, slow_call_s, self._clock, on_transition)
        return _Endpoint(address, breaker)

    def _count_open(self) -> None:
        not_closed = sum(
            e.breaker is not None and e.breaker.state is not State.CLOSED for e in self._endpoints
        )
        self._metrics.breakers_open.labels(self.name).set(not_closed)
