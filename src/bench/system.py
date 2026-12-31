"""The system under test, as the experiments see it: addresses and control calls."""

import asyncio
import os
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiohttp
from prometheus_client.parser import text_string_to_metric_families

from resilience.breaker import State
from resilience.discovery import SliceStore, SliceWatcher, read_endpoint_file
from shop.main import ADMIN_PORT_NAME, DATA_PORT_NAME
from shop.topology import GATEWAY, SERVICES, callers


@dataclass(frozen=True, slots=True)
class Replica:
    service: str
    address: str
    admin: str


def _pair(data: dict[str, list[str]], admin: dict[str, list[str]]) -> dict[str, list[Replica]]:
    """Match data and admin addresses. Both lists sort the same way, by host then port."""
    return {
        name: [
            Replica(name, a, b)
            for a, b in zip(sorted(data[name]), sorted(admin[name]), strict=True)
        ]
        for name in SERVICES
    }


async def _list_slices(port_name: str) -> dict[str, list[str]]:
    found: dict[str, list[str]] = {}
    watcher = SliceWatcher(SERVICES, SliceStore(port_name, found.__setitem__))
    task = asyncio.create_task(watcher.run())
    try:
        await asyncio.wait_for(watcher.synced.wait(), 30)
    finally:
        task.cancel()
    return found


class System:
    def __init__(self, replicas: dict[str, list[Replica]], session: aiohttp.ClientSession) -> None:
        self.replicas = replicas
        self._session = session

    @classmethod
    async def find(cls, endpoints: Path | None, session: aiohttp.ClientSession) -> "System":
        """Read replicas from a local endpoint file, or from Kubernetes when there is none."""
        if endpoints:
            data = read_endpoint_file(endpoints, DATA_PORT_NAME)
            admin = read_endpoint_file(endpoints, ADMIN_PORT_NAME)
            return cls(_pair(data, admin), session)
        # A replica that an earlier experiment crashed may still be waiting for its probe.
        async with asyncio.timeout(60):
            while True:
                data = await _list_slices(DATA_PORT_NAME)
                admin = await _list_slices(ADMIN_PORT_NAME)
                if all(
                    len(data[s.name]) == len(admin[s.name]) == s.replicas for s in SERVICES.values()
                ):
                    return cls(_pair(data, admin), session)
                await asyncio.sleep(2)

    @property
    def gateways(self) -> list[str]:
        return [replica.address for replica in self.replicas[GATEWAY]]

    def all_replicas(self) -> list[Replica]:
        return [replica for group in self.replicas.values() for replica in group]

    def callers_of(self, service: str) -> list[Replica]:
        """Every process that calls this service."""
        return [replica for name in callers(service) for replica in self.replicas[name]]

    async def set_mode(self, mode: dict[str, Any]) -> None:
        await asyncio.gather(*(self._post(r, "/mode", mode) for r in self.all_replicas()))

    async def wait_in_use(self, targets: Iterable[Replica]) -> None:
        """Wait until every caller lists these replicas, with no breaker open for them.

        This reads the callers' present state. Their event logs would mislead: an endpoint that
        leaves the list takes its open breaker with it, and that is not a transition.
        """
        async with asyncio.timeout(90):
            for target in targets:
                for caller in self.callers_of(target.service):
                    while not await self._in_use(caller, target):  # noqa: ASYNC110
                        await asyncio.sleep(0.2)

    async def _in_use(self, caller: Replica, target: Replica) -> bool:
        async with self._session.get(f"http://{caller.admin}/endpoints") as response:
            response.raise_for_status()
            states = (await response.json())[target.service]
        return target.address in states and states[target.address] in (None, State.CLOSED.value)

    async def start_fault(self, replica: Replica, fault: dict[str, Any]) -> float:
        """Start a fault and return the time it took effect."""
        answer = await self._post(replica, "/fault", fault)
        return float(answer["started_at"])

    async def stop_fault(self, replica: Replica) -> None:
        async with self._session.delete(f"http://{replica.admin}/fault") as response:
            response.raise_for_status()

    async def events(self, replicas: Iterable[Replica], since: float) -> list[dict[str, Any]]:
        """Breaker transitions seen by these processes, each with the process that saw it."""

        async def fetch(replica: Replica) -> list[dict[str, Any]]:
            url = f"http://{replica.admin}/events"
            async with self._session.get(url, params={"since": repr(since)}) as response:
                response.raise_for_status()
                return [event | {"caller": replica.address} for event in await response.json()]

        found = await asyncio.gather(*(fetch(r) for r in replicas))
        return [event for events in found for event in events]

    async def counters(self) -> "Counters":
        """Read the request and CPU counters of every process."""

        async def fetch(replica: Replica) -> tuple[str, float, float]:
            async with self._session.get(f"http://{replica.admin}/metrics") as response:
                response.raise_for_status()
                text = await response.text()
            requests = cpu = 0.0
            for family in text_string_to_metric_families(text):
                for sample in family.samples:
                    if sample.name == "requests_total":
                        requests += sample.value
                    elif sample.name == "process_cpu_seconds_total":
                        cpu += sample.value
            return replica.service, requests, cpu

        now = asyncio.get_running_loop().time()
        rows = await asyncio.gather(*(fetch(r) for r in self.all_replicas()))
        requests = dict.fromkeys(SERVICES, 0.0)
        for service, count, _ in rows:
            requests[service] += count
        return Counters(now, requests, sum(cpu for _, _, cpu in rows), _host_cpu())

    async def _post(self, replica: Replica, path: str, body: dict[str, Any]) -> dict[str, Any]:
        async with self._session.post(f"http://{replica.admin}{path}", json=body) as response:
            answer: dict[str, Any] = await response.json()
            if response.status != 200:
                raise RuntimeError(f"{replica}: {answer}")
            return answer


@dataclass(frozen=True, slots=True)
class Counters:
    at: float
    requests: dict[str, float]
    service_cpu_s: float
    host_cpu_s: tuple[float, float] | None
    """Busy and total CPU seconds of the host, where the platform reports them."""


def _host_cpu() -> tuple[float, float] | None:
    try:
        fields = Path("/proc/stat").read_text().splitlines()[0].split()[1:9]
    except FileNotFoundError:
        return None
    ticks = [int(value) for value in fields]
    per_second = os.sysconf("SC_CLK_TCK")
    idle = ticks[3] + ticks[4]
    return (sum(ticks) - idle) / per_second, sum(ticks) / per_second
