"""Where the endpoints of a dependency come from: a file, or Kubernetes EndpointSlices."""

import asyncio
import json
import logging
import ssl
from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from typing import Any

import aiohttp

log = logging.getLogger(__name__)

OnChange = Callable[[str, list[str]], None]
"""Called with a service name and all its ready addresses, as host:port."""

_SERVICE_ACCOUNT = Path("/var/run/secrets/kubernetes.io/serviceaccount")
_SERVICE_LABEL = "kubernetes.io/service-name"
_WATCH_S = 300


def read_endpoint_file(path: Path, port_name: str) -> dict[str, list[str]]:
    """Read the addresses of every service from a file shaped {port name: {service: [...]}}."""
    addresses: dict[str, list[str]] = json.loads(path.read_text())[port_name]
    return addresses


def ready_addresses(slice_: Mapping[str, Any], port_name: str) -> list[str]:
    """Return the ready addresses in one EndpointSlice object."""
    port = next((p["port"] for p in slice_.get("ports") or [] if p.get("name") == port_name), None)
    if port is None:
        return []
    return [
        f"{address}:{port}"
        for endpoint in slice_.get("endpoints") or []
        # The API defines a missing condition as ready.
        if endpoint.get("conditions", {}).get("ready") is not False
        for address in endpoint["addresses"]
    ]


class SliceStore:
    """The current EndpointSlices of a set of services. A service may have several."""

    def __init__(self, port_name: str, on_change: OnChange) -> None:
        self._port_name = port_name
        self._on_change = on_change
        self._slices: dict[str, tuple[str, list[str]]] = {}

    def replace_all(self, slices: Iterable[Mapping[str, Any]]) -> None:
        before = {service for service, _ in self._slices.values()}
        self._slices = {s["metadata"]["name"]: self._parse(s) for s in slices}
        for service in before | {service for service, _ in self._slices.values()}:
            self._publish(service)

    def apply(self, event_type: str, slice_: Mapping[str, Any]) -> None:
        name = slice_["metadata"]["name"]
        service, addresses = self._parse(slice_)
        if event_type == "DELETED":
            self._slices.pop(name, None)
        else:
            self._slices[name] = (service, addresses)
        self._publish(service)

    def _parse(self, slice_: Mapping[str, Any]) -> tuple[str, list[str]]:
        service = slice_["metadata"]["labels"][_SERVICE_LABEL]
        return service, ready_addresses(slice_, self._port_name)

    def _publish(self, service: str) -> None:
        found = {a for owner, ready in self._slices.values() if owner == service for a in ready}
        self._on_change(service, sorted(found))


class SliceWatcher:
    """Keeps a SliceStore current through the Kubernetes API of the cluster it runs in."""

    def __init__(self, services: Iterable[str], store: SliceStore) -> None:
        self._store = store
        self._selector = f"{_SERVICE_LABEL} in ({','.join(sorted(services))})"
        namespace = (_SERVICE_ACCOUNT / "namespace").read_text().strip()
        self._url = (
            "https://kubernetes.default.svc/apis/discovery.k8s.io/v1"
            f"/namespaces/{namespace}/endpointslices"
        )
        self._ssl = ssl.create_default_context(cafile=str(_SERVICE_ACCOUNT / "ca.crt"))
        self.synced = asyncio.Event()
        """Set once the first full list has been read."""

    async def run(self) -> None:
        """List, then watch, for ever. After any problem start over with a fresh list."""
        # A watch line holds a whole slice, which can be larger than the default line limit.
        async with aiohttp.ClientSession(read_bufsize=2**20) as session:
            while True:
                try:
                    version = await self._list(session)
                    await self._watch(session, version)
                except (aiohttp.ClientError, TimeoutError, OSError, ValueError) as error:
                    log.warning("endpoint watch failed, retrying: %r", error)
                    await asyncio.sleep(1)

    def _headers(self) -> dict[str, str]:
        # Read every time: Kubernetes rotates the token.
        return {"Authorization": f"Bearer {(_SERVICE_ACCOUNT / 'token').read_text()}"}

    async def _list(self, session: aiohttp.ClientSession) -> str:
        async with session.get(
            self._url,
            params={"labelSelector": self._selector},
            headers=self._headers(),
            ssl=self._ssl,
            timeout=aiohttp.ClientTimeout(total=10),
            raise_for_status=True,
        ) as response:
            body = await response.json()
        self._store.replace_all(body["items"])
        self.synced.set()
        version: str = body["metadata"]["resourceVersion"]
        return version

    async def _watch(self, session: aiohttp.ClientSession, version: str) -> None:
        params = {
            "labelSelector": self._selector,
            "resourceVersion": version,
            "watch": "true",
            "timeoutSeconds": str(_WATCH_S),
        }
        async with session.get(
            self._url,
            params=params,
            headers=self._headers(),
            ssl=self._ssl,
            timeout=aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=_WATCH_S + 30),
            raise_for_status=True,
        ) as response:
            async for line in response.content:
                event = json.loads(line)
                if event["type"] == "ERROR":
                    log.info("endpoint watch ended: %s", event["object"].get("message"))
                    return
                self._store.apply(event["type"], event["object"])
