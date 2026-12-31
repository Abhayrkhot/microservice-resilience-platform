"""Fault injection inside a running service."""

import asyncio
import enum
import logging
import math
import random
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from typing import Any

from resilience.telemetry import Metrics

log = logging.getLogger(__name__)

MAX_DURATION_S = 600.0


class FaultKind(enum.Enum):
    LATENCY = "latency"
    """Work takes `delay_s` longer, and holds its worker meanwhile."""
    ERROR = "error"
    """Requests are answered with a 500."""
    HANG = "hang"
    """Requests and health checks are accepted and never answered."""
    CRASH = "crash"
    """Connections are cut and new ones refused, as if the process were gone."""
    CAPACITY = "capacity"
    """Only `workers` workers are left, and each takes `delay_s` longer."""


@dataclass(frozen=True, slots=True)
class Fault:
    kind: FaultKind
    duration_s: float
    rate: float = 1.0
    """Share of requests affected. Crash and lost workers affect all."""
    delay_s: float = 0.0
    workers: int = 0

    def __post_init__(self) -> None:
        if not 0 < self.duration_s <= MAX_DURATION_S:
            raise ValueError(f"duration_s must be above 0 and at most {MAX_DURATION_S}")
        if not 0 < self.rate <= 1:
            raise ValueError("rate must be above 0 and at most 1")
        if self.kind is FaultKind.LATENCY and not self.delay_s:
            raise ValueError("a latency fault needs delay_s")
        slows = self.kind in (FaultKind.LATENCY, FaultKind.CAPACITY)
        if not 0 <= self.delay_s < math.inf or (self.delay_s and not slows):
            raise ValueError("delay_s must not be negative, and is for latency and capacity only")
        if self.workers < 0 or (self.workers > 0) != (self.kind is FaultKind.CAPACITY):
            raise ValueError(
                "workers must be at least 1 for a capacity fault, and absent otherwise"
            )

    @classmethod
    def from_json(cls, data: Mapping[str, Any]) -> "Fault":
        """Raises ValueError, TypeError or KeyError when the data does not describe a fault."""
        types = {"duration_s": float, "rate": float, "delay_s": float, "workers": int}
        values = {name: types[name](value) for name, value in data.items() if name != "kind"}
        return cls(kind=FaultKind(data["kind"]), **values)


Hook = Callable[[Fault], Awaitable[None]]


class FaultInjector:
    """Holds at most one active fault, and removes it when its time is up."""

    def __init__(self, metrics: Metrics, on_start: Hook, on_stop: Hook) -> None:
        self._metrics = metrics
        self._on_start = on_start
        self._on_stop = on_stop
        self._fault: Fault | None = None
        self._expiry: asyncio.Task[None] | None = None
        self._over = asyncio.Event()
        # Starting and stopping take time, and must not overlap.
        self._changing = asyncio.Lock()

    @property
    def active(self) -> Fault | None:
        return self._fault

    async def start(self, fault: Fault) -> float:
        """Replace any active fault. Returns the wall-clock time the new one took effect."""
        async with self._changing:
            await self._end()
            await self._on_start(fault)
            self._fault = fault
            self._over = asyncio.Event()
            started_at = time.time()
            self._expiry = asyncio.create_task(self._expire(fault))
            self._metrics.fault_active.labels(fault.kind.value).set(1)
            log.info("fault started: %s", fault)
            return started_at

    async def stop(self) -> None:
        async with self._changing:
            if self._expiry:
                self._expiry.cancel()
            await self._end()

    async def _expire(self, fault: Fault) -> None:
        await asyncio.sleep(fault.duration_s)
        async with self._changing:
            if self._fault is fault:
                await self._end()

    async def _end(self) -> None:
        fault, self._fault = self._fault, None
        if fault is None:
            return
        self._over.set()
        self._metrics.fault_active.labels(fault.kind.value).set(0)
        await self._on_stop(fault)
        log.info("fault stopped: %s", fault)

    def should_fail(self) -> bool:
        return self._hits(FaultKind.ERROR) is not None

    async def disturb_work(self) -> None:
        """Delay or hang the calling request if the active fault says so."""
        if fault := self._hits(FaultKind.LATENCY) or self._hits(FaultKind.CAPACITY):
            await asyncio.sleep(fault.delay_s)
        elif self._hits(FaultKind.HANG):
            await self._over.wait()

    async def disturb_health(self) -> None:
        """Hang a health check while the service hangs."""
        if self._hits(FaultKind.HANG):
            await self._over.wait()

    def _hits(self, kind: FaultKind) -> Fault | None:
        fault = self._fault
        if fault is None or fault.kind is not kind:
            return None
        return fault if random.random() < fault.rate else None
