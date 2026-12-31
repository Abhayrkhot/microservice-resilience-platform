"""What a request carries from service to service."""

from collections.abc import Mapping
from dataclasses import dataclass

from opentelemetry.context import Context

from resilience.shedding import Priority

DEADLINE_HEADER = "x-deadline-ms"
PRIORITY_HEADER = "x-priority"
TENANT_HEADER = "x-tenant"
OVERLOAD_HEADER = "x-overload"
DEGRADED_HEADER = "x-degraded"


@dataclass(frozen=True, slots=True)
class RequestContext:
    deadline: float
    """Time by which the caller needs an answer, on this process's own clock."""
    priority: Priority
    trace: Context | None = None
    """Parent span for new spans, or None when the request is not traced."""

    def headers(self, now: float, *, optional: bool) -> dict[str, str]:
        """Headers for a downstream call.

        The deadline travels as time left, so it does not depend on clocks agreeing. Work
        that the page can do without is sheddable, unless it serves a critical request.
        """
        priority = self.priority
        if optional and priority is Priority.NORMAL:
            priority = Priority.SHEDDABLE
        return {
            DEADLINE_HEADER: str(int((self.deadline - now) * 1000)),
            PRIORITY_HEADER: str(int(priority)),
        }


def read_context(
    headers: Mapping[str, str], now: float, default_deadline_s: float, trace: Context | None
) -> RequestContext:
    """Build the context of an incoming request. Raises ValueError on malformed headers."""
    left_ms = headers.get(DEADLINE_HEADER)
    left_s = default_deadline_s if left_ms is None else int(left_ms) / 1000
    priority = Priority(int(headers.get(PRIORITY_HEADER, Priority.NORMAL)))
    return RequestContext(now + left_s, priority, trace)
