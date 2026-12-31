"""The 20 services, what they cost and what they call."""

from dataclasses import dataclass, field

from resilience.shedding import Priority

GATEWAY = "gateway"
DEADLINE_S = 2.0

LEAF_TIMEOUT_S = 0.150


@dataclass(frozen=True, slots=True)
class Call:
    service: str
    optional: bool = False
    idempotent: bool = True


Stage = tuple[Call, ...]
"""Calls made at the same time. Stages run one after another."""


@dataclass(frozen=True, slots=True)
class Service:
    name: str
    work_ms: float
    """Median of the service's own work. Zero means it needs no worker."""
    stages: tuple[Stage, ...] = ()
    replicas: int = 3
    workers: int = 16


@dataclass(frozen=True, slots=True)
class Page:
    """One kind of request at the gateway."""

    name: str
    share: float
    priority: Priority
    stages: tuple[Stage, ...] = field(default=())


def _optional(name: str) -> Call:
    return Call(name, optional=True)


_SERVICES = (
    Service(GATEWAY, 0, replicas=6),
    Service("auth", 2, ((Call("sessions"),),)),
    Service("sessions", 2),
    Service("profiles", 4),
    Service("catalog", 5),
    Service("search", 8, ((Call("ranking"),),)),
    Service("ranking", 6),
    Service("recommendations", 5, ((_optional("profiles"), Call("ranking")),)),
    Service("reviews", 5),
    Service("pricing", 4),
    Service("promotions", 3),
    Service("inventory", 4),
    Service("cart", 4, ((Call("pricing"), Call("inventory")),)),
    Service(
        "checkout",
        5,
        (
            (Call("cart"),),
            (Call("shipping"), Call("tax")),
            (Call("payment", idempotent=False),),
            (Call("orders", idempotent=False),),
        ),
    ),
    Service("payment", 8, ((Call("fraud"),),)),
    Service("fraud", 6),
    Service("shipping", 5),
    Service("tax", 3),
    Service("orders", 6, ((_optional("notifications"),),)),
    Service("notifications", 3),
)

PAGES = {
    page.name: page
    for page in (
        Page(
            "home",
            0.25,
            Priority.SHEDDABLE,
            (
                (Call("auth"),),
                (Call("catalog"), _optional("recommendations"), _optional("promotions")),
            ),
        ),
        Page(
            "product",
            0.40,
            Priority.NORMAL,
            (
                (
                    Call("catalog"),
                    Call("pricing"),
                    Call("inventory"),
                    _optional("reviews"),
                    _optional("recommendations"),
                ),
            ),
        ),
        Page("search", 0.20, Priority.SHEDDABLE, ((Call("search"),), (Call("catalog"),))),
        Page(
            "cart",
            0.10,
            Priority.NORMAL,
            ((Call("auth"),), (Call("cart"), _optional("promotions"))),
        ),
        Page("checkout", 0.05, Priority.CRITICAL, ((Call("auth"),), (Call("checkout"),))),
    )
}

SERVICES = {service.name: service for service in _SERVICES}


def dependencies(name: str) -> set[str]:
    """Services that `name` calls directly."""
    if name == GATEWAY:
        groups = [stage for page in PAGES.values() for stage in page.stages]
    else:
        groups = list(SERVICES[name].stages)
    return {call.service for stage in groups for call in stage}


def callers(name: str) -> set[str]:
    """Services that call `name` directly."""
    return {other for other in SERVICES if name in dependencies(other)}


def timeout_s(name: str) -> float:
    """Per-attempt timeout for calls to `name`.

    One child call may use up its timeout and be retried before the parent times out.
    """
    return LEAF_TIMEOUT_S + max((timeout_s(child) for child in dependencies(name)), default=0.0)


def requests_per_page_view() -> float:
    """Average number of service requests caused by one request at the gateway."""

    def cost(stages: tuple[Stage, ...]) -> int:
        return 1 + sum(cost(SERVICES[call.service].stages) for stage in stages for call in stage)

    return sum(page.share * cost(page.stages) for page in PAGES.values())
