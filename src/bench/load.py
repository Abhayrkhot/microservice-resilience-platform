"""Open-loop load generator.

Requests are sent at the times of a Poisson process, whatever the system does. Latency counts
from the time a request was due, so a stall is charged to every request it delays.
"""

import asyncio
import random
import time
from array import array
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field

import aiohttp
import uvloop

from resilience.context import DEGRADED_HEADER, OVERLOAD_HEADER, TENANT_HEADER
from shop.service import PAGE_PREFIX
from shop.topology import DEADLINE_S, PAGES

CLIENT_TIMEOUT_S = DEADLINE_S

PAGE_NAMES = tuple(PAGES)
OK, REFUSED, FAILED = range(3)
"""Result codes. Refused means turned away for overload, failed means everything else."""


@dataclass(frozen=True, slots=True)
class Load:
    rate: float
    """Requests per second over all tenants."""
    duration_s: float
    tenants: tuple[tuple[str, float], ...] = tuple((f"tenant-{i}", 0.1) for i in range(10))
    """Name and share of the rate of each tenant."""


@dataclass(slots=True)
class Samples:
    """One row per request, stored by column."""

    due_at: array[float] = field(default_factory=lambda: array("d"))
    """Wall-clock time the request was due."""
    delay_s: array[float] = field(default_factory=lambda: array("f"))
    """How late it was sent."""
    latency_s: array[float] = field(default_factory=lambda: array("f"))
    page: bytearray = field(default_factory=bytearray)
    tenant: bytearray = field(default_factory=bytearray)
    result: bytearray = field(default_factory=bytearray)
    degraded: bytearray = field(default_factory=bytearray)

    def extend(self, other: "Samples") -> None:
        self.due_at.extend(other.due_at)
        self.delay_s.extend(other.delay_s)
        self.latency_s.extend(other.latency_s)
        self.page.extend(other.page)
        self.tenant.extend(other.tenant)
        self.result.extend(other.result)
        self.degraded.extend(other.degraded)

    def between(self, start: float, end: float) -> Iterator[int]:
        """Row numbers of the requests due in a time span."""
        return (i for i, due in enumerate(self.due_at) if start <= due < end)


async def _send(
    session: aiohttp.ClientSession, url: str, due_at: float, page: int, tenant: int, name: str,
    samples: Samples,
) -> None:  # fmt: skip
    sent_at = time.time()
    result, degraded = FAILED, False
    try:
        async with session.get(url, headers={TENANT_HEADER: name}) as response:
            await response.read()
            if response.status == 200:
                result = OK
                degraded = DEGRADED_HEADER in response.headers
            elif OVERLOAD_HEADER in response.headers:
                result = REFUSED
    except (aiohttp.ClientError, TimeoutError):
        pass
    samples.due_at.append(due_at)
    samples.delay_s.append(sent_at - due_at)
    samples.latency_s.append(time.time() - due_at)
    samples.page.append(page)
    samples.tenant.append(tenant)
    samples.result.append(result)
    samples.degraded.append(degraded)


async def _generate(gateways: list[str], load: Load, start_at: float, seed: int) -> Samples:
    rng = random.Random(seed)
    samples = Samples()
    pages = range(len(PAGE_NAMES))
    page_shares = [PAGES[name].share for name in PAGE_NAMES]
    tenants = range(len(load.tenants))
    tenant_shares = [share for _, share in load.tenants]
    end_at = start_at + load.duration_s
    turn = rng.randrange(len(gateways))

    async with (
        aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=0),
            timeout=aiohttp.ClientTimeout(total=CLIENT_TIMEOUT_S),
            cookie_jar=aiohttp.DummyCookieJar(),
        ) as session,
        asyncio.TaskGroup() as group,
    ):
        due_at = start_at + rng.expovariate(load.rate)
        while due_at < end_at:
            if (wait := due_at - time.time()) > 0:
                await asyncio.sleep(wait)
            page = rng.choices(pages, page_shares)[0]
            tenant = rng.choices(tenants, tenant_shares)[0]
            turn = (turn + 1) % len(gateways)
            url = f"http://{gateways[turn]}{PAGE_PREFIX}{PAGE_NAMES[page]}"
            group.create_task(
                _send(session, url, due_at, page, tenant, load.tenants[tenant][0], samples)
            )
            due_at += rng.expovariate(load.rate)
    return samples


def _generate_in_process(gateways: list[str], load: Load, start_at: float, seed: int) -> Samples:
    return uvloop.run(_generate(gateways, load, start_at, seed))


class LoadGenerator:
    """Splits a load over several processes and merges what they saw."""

    def __init__(self, gateways: list[str], processes: int, seed: int) -> None:
        self._gateways = gateways
        self._processes = processes
        self._pool = ProcessPoolExecutor(processes)
        self._seeds = random.Random(seed)

    async def run(self, load: Load) -> Samples:
        loop = asyncio.get_running_loop()
        part = Load(load.rate / self._processes, load.duration_s, load.tenants)
        start_at = time.time() + 0.5  # Leaves every process time to get ready.
        parts = await asyncio.gather(
            *(
                loop.run_in_executor(
                    self._pool,
                    _generate_in_process,
                    self._gateways,
                    part,
                    start_at,
                    self._seeds.getrandbits(32),
                )
                for _ in range(self._processes)
            )
        )
        merged = parts[0]
        for other in parts[1:]:
            merged.extend(other)
        return merged

    def close(self) -> None:
        self._pool.shutdown()
