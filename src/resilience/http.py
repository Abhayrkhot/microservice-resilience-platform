"""How outcomes travel over HTTP, for both ends of a call."""

import aiohttp

from resilience.client import Outcome, Reply
from resilience.context import DEGRADED_HEADER, OVERLOAD_HEADER

# Marks who refused the request: the service that answered, or one further down.
OVERLOAD_SELF = "self"
OVERLOAD_UPSTREAM = "upstream"


def read_outcome(status: int, overload: str | None) -> Outcome:
    if status == 200:
        return Outcome.OK
    if overload == OVERLOAD_SELF:
        return Outcome.OVERLOAD
    if overload == OVERLOAD_UPSTREAM:
        return Outcome.UPSTREAM_OVERLOAD
    if status in (502, 504):
        return Outcome.UPSTREAM
    return Outcome.ERROR


class HttpTransport:
    """Sends requests over pooled keep-alive connections. The caller sets the timeout."""

    def __init__(self, max_connections_per_endpoint: int = 128) -> None:
        self._session = aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(
                limit=0, limit_per_host=max_connections_per_endpoint, keepalive_timeout=30
            ),
            timeout=aiohttp.ClientTimeout(total=None),
            cookie_jar=aiohttp.DummyCookieJar(),
        )

    async def __call__(self, endpoint: str, path: str, headers: dict[str, str]) -> Reply:
        try:
            async with self._session.get(f"http://{endpoint}{path}", headers=headers) as response:
                await response.read()
                outcome = read_outcome(response.status, response.headers.get(OVERLOAD_HEADER))
                return Reply(outcome, degraded=DEGRADED_HEADER in response.headers)
        except aiohttp.ClientConnectorError:
            return Reply(Outcome.CONNECT)
        except aiohttp.ClientError:
            return Reply(Outcome.DISCONNECT)

    async def close(self) -> None:
        await self._session.close()
