"""Prometheus metrics, OpenTelemetry spans and the log of breaker transitions."""

import logging
import random
import time
from collections import deque
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from typing import Any

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Span, SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

from resilience.breaker import State

log = logging.getLogger(__name__)

_LATENCY_BUCKETS = (
    0.002, 0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.5, 0.75, 1.0, 1.5, 2.0,
)  # fmt: skip


class Metrics:
    """All metrics of one process. The service name is added by Prometheus from the pod label."""

    def __init__(self, registry: CollectorRegistry) -> None:
        self.registry = registry
        self.requests = Counter(
            "requests", "Requests handled", ["route", "outcome"], registry=registry
        )
        self.request_seconds = Histogram(
            "request_seconds", "Time to handle a request", ["route"],
            buckets=_LATENCY_BUCKETS, registry=registry,
        )  # fmt: skip
        self.attempts = Counter(
            "dependency_attempts", "Attempts to call a dependency", ["dependency", "outcome"],
            registry=registry,
        )  # fmt: skip
        self.retries_denied = Counter(
            "retries_denied", "Retries refused by the retry budget", ["dependency"],
            registry=registry,
        )  # fmt: skip
        self.breaker_transitions = Counter(
            "breaker_transitions", "Circuit breaker state changes", ["dependency", "to"],
            registry=registry,
        )  # fmt: skip
        self.breakers_open = Gauge(
            "breakers_open", "Endpoints whose breaker is not closed", ["dependency"],
            registry=registry,
        )  # fmt: skip
        self.shed = Counter("shed", "Requests refused for load", ["priority"], registry=registry)
        self.concurrency_limit = Gauge(
            "concurrency_limit", "Current adaptive concurrency limit", registry=registry
        )
        self.rate_limited = Counter(
            "rate_limited", "Requests refused by the rate limiter", ["route"], registry=registry
        )
        self.fault_active = Gauge(
            "fault_active", "Whether a fault is being injected", ["kind"], registry=registry
        )


@dataclass(frozen=True, slots=True)
class BreakerEvent:
    at: float
    """Wall-clock time, comparable between processes on one host."""
    dependency: str
    endpoint: str
    state: str
    reason: str


class EventLog:
    """The most recent breaker transitions, newest last."""

    def __init__(self, size: int = 1000) -> None:
        self._events: deque[BreakerEvent] = deque(maxlen=size)

    def add(self, dependency: str, endpoint: str, state: State, reason: str) -> None:
        event = BreakerEvent(time.time(), dependency, endpoint, state.value, reason)
        self._events.append(event)
        log.info("breaker %s: %s %s (%s)", state.value, dependency, endpoint, reason)

    def since(self, at: float) -> list[dict[str, Any]]:
        return [asdict(event) for event in self._events if event.at >= at]


_propagator = TraceContextTextMapPropagator()


class Tracing:
    """Creates spans for the sampled share of requests and costs almost nothing for the rest.

    The gateway decides whether a request is traced. A request without a `traceparent` header
    is untraced everywhere below it, so services never create spans just to drop them.
    """

    def __init__(self, service: str, otlp_endpoint: str | None, sample_ratio: float) -> None:
        self._sample_ratio = sample_ratio if otlp_endpoint else 0.0
        self._provider = TracerProvider(resource=Resource.create({"service.name": service}))
        if otlp_endpoint:
            exporter = OTLPSpanExporter(endpoint=f"{otlp_endpoint}/v1/traces")
            self._provider.add_span_processor(BatchSpanProcessor(exporter))
        self._tracer = self._provider.get_tracer("resilience")

    def start_request(
        self, name: str, headers: Mapping[str, str], *, is_edge: bool
    ) -> tuple[Span | None, Context | None]:
        """Start the span of an incoming request and return it with the context for children."""
        parent: Context | None = None
        if "traceparent" in headers:
            parent = _propagator.extract(headers)
            if not trace.get_current_span(parent).get_span_context().trace_flags.sampled:
                return None, None
        elif not is_edge or random.random() >= self._sample_ratio:
            return None, None
        # An empty context makes this a root span; None would mean "the current one".
        span = self._tracer.start_span(name, parent or Context(), kind=SpanKind.SERVER)
        return span, trace.set_span_in_context(span, Context())

    def start_call(self, name: str, parent: Context | None, headers: dict[str, str]) -> Span | None:
        """Start the span of an outgoing attempt and add it to the headers."""
        if parent is None:
            return None
        span = self._tracer.start_span(name, parent, kind=SpanKind.CLIENT)
        _propagator.inject(headers, trace.set_span_in_context(span, Context()))
        return span

    def close(self) -> None:
        self._provider.shutdown()


def end_span(span: Span | None, outcome: str, *, ok: bool) -> None:
    if span is None:
        return
    span.set_attribute("outcome", outcome)
    if not ok:
        span.set_status(StatusCode.ERROR, outcome)
    span.end()
