"""The experiments behind the three targets. docs/design.md explains each measurement."""

import asyncio
import logging
import os
import random
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import Any

from bench.load import CLIENT_TIMEOUT_S, OK, PAGE_NAMES, REFUSED, Load, LoadGenerator, Samples
from bench.stats import Histogram
from bench.system import Counters, Replica, System
from resilience.breaker import State
from resilience.shedding import Priority
from shop.topology import PAGES, SERVICES

log = logging.getLogger(__name__)

Result = dict[str, Any]

WARMUP_S = 5.0
FAULT_S = 30.0
FIRST_S = 10.0
"""Start of the fault window that is also reported alone: it is the hardest part."""
SLOW_MS = 150
DETECTION_LIMIT_S = 10.0
MAX_SEND_DELAY_S = 0.010
MAX_OTHER_CORES = 6.0
"""CPU that anything but the services may use. The load generator and the kernel need about 3."""
MAX_ATTEMPTS = 5

Block = tuple[str, int]
"""A scenario and a repeat. Its modes run back to back, and are kept or discarded together."""


RESILIENT = "resilient"
BASELINE = "baseline"
_BASELINE_FEATURES = {"features": "baseline"}
MODES: dict[str, dict[str, Any]] = {
    RESILIENT: {"features": "resilient"},
    BASELINE: _BASELINE_FEATURES,
    "baseline, timeouts halved": _BASELINE_FEATURES | {"timeout_scale": 0.5},
    "baseline, timeouts doubled": _BASELINE_FEATURES | {"timeout_scale": 2.0},
    "baseline, optional calls not retried": _BASELINE_FEATURES | {"retry_optional": False},
    "baseline, short queue": _BASELINE_FEATURES | {"max_queue": 8},
}
FAULT_MODES = tuple(name for name in MODES if name != "baseline, short queue")
OVERLOAD_MODES = (RESILIENT, BASELINE, "baseline, short queue")


@dataclass(frozen=True, slots=True)
class Scenario:
    name: str
    service: str
    fault: dict[str, Any]
    all_replicas: bool = False


FAULT_SCENARIOS = (
    Scenario("slow replica", "inventory", {"kind": "latency", "delay_s": 0.3}),
    Scenario("failing replica", "pricing", {"kind": "error"}),
    Scenario("crashed replica", "catalog", {"kind": "crash"}),
    Scenario("hung replica", "sessions", {"kind": "hang"}),
    Scenario("optional service down", "recommendations", {"kind": "latency", "delay_s": 1.0}, True),
)

OVERLOAD_SCENARIOS = ("capacity loss", "capacity loss and noisy tenant")

CLEAR_FAULTS: dict[str, dict[str, Any]] = {
    "300 ms slower": {"kind": "latency", "delay_s": 0.3},
    "all requests fail": {"kind": "error"},
    "hang": {"kind": "hang"},
    "crash": {"kind": "crash"},
}
# Near or below what the breakers are set to react to. Some of these should be missed.
WEAK_FAULTS: dict[str, dict[str, Any]] = {
    "100 ms slower": {"kind": "latency", "delay_s": 0.1},
    "half of requests fail": {"kind": "error", "rate": 0.5},
    "a fifth of requests fail": {"kind": "error", "rate": 0.2},
}


def charged_latency(samples: Samples, row: int) -> float:
    """Latency of a request, or the client timeout if it did not succeed."""
    latency = samples.latency_s[row]
    return latency if samples.result[row] == OK else max(latency, CLIENT_TIMEOUT_S)


def summarize(samples: Samples, rows: Iterable[int]) -> Result:
    """Counts and latency histograms of some of the requests."""
    rows = list(rows)
    succeeded = [i for i in rows if samples.result[i] == OK]
    all_requests = Histogram.of(charged_latency(samples, i) for i in rows)
    successful = Histogram.of(samples.latency_s[i] for i in succeeded)
    return {
        "requests": len(rows),
        "succeeded": len(succeeded),
        "refused": sum(samples.result[i] == REFUSED for i in rows),
        "degraded": sum(samples.degraded[i] for i in rows),
        "p50_ms": all_requests.percentile(50),
        "p99_ms": all_requests.percentile(99),
        "p999_ms": all_requests.percentile(99.9),
        "p99_ms_successful": successful.percentile(99),
        "histogram": all_requests.to_json(),
    }


def send_delay_p99(samples: Samples) -> float:
    delays = sorted(samples.delay_s)
    return delays[int(len(delays) * 0.99)]


def usage(before: Counters, after: Counters) -> Result:
    """Request rate per service and CPU use between two readings."""
    elapsed = after.at - before.at
    per_service = {
        name: round((after.requests[name] - before.requests[name]) / elapsed, 1)
        for name in SERVICES
    }
    result: Result = {
        "service_requests_per_s": round(sum(per_service.values()), 1),
        "requests_per_s_by_service": per_service,
        "service_cores": round((after.service_cpu_s - before.service_cpu_s) / elapsed, 2),
    }
    if before.host_cpu_s and after.host_cpu_s:
        busy = after.host_cpu_s[0] - before.host_cpu_s[0]
        total = after.host_cpu_s[1] - before.host_cpu_s[1]
        result["host_cpu_busy"] = round(busy / total, 3)
        result["host_cpus"] = os.cpu_count()
    return result


def disturbance(run: Result) -> str | None:
    """Say why a run cannot be trusted, if other work on the machine got in its way."""
    if run["send_delay_p99_ms"] > MAX_SEND_DELAY_S * 1000:
        return f"load generator {run['send_delay_p99_ms']} ms late"
    if "host_cpu_busy" in run:
        other = run["host_cpu_busy"] * run["host_cpus"] - run["service_cores"]
        if other > MAX_OTHER_CORES:
            return f"other work used {other:.1f} cores"
    return None


async def _count_later(system: System, delay_s: float) -> Counters:
    await asyncio.sleep(delay_s)
    return await system.counters()


async def throughput(system: System, load: LoadGenerator, rate: float, duration_s: float) -> Result:
    """Fault-free run at a fixed rate. Breakers that open here are false alarms."""
    await system.set_mode(MODES[RESILIENT])
    started = time.time()
    running = asyncio.create_task(load.run(Load(rate, WARMUP_S + duration_s)))
    # The load starts half a second late, so both readings fall inside it.
    before = await _count_later(system, WARMUP_S)
    after = await _count_later(system, duration_s)
    samples = await running
    events = await system.events(system.all_replicas(), started)
    rows = samples.between(started + WARMUP_S, started + WARMUP_S + duration_s)
    return {
        "offered_per_s": rate,
        "duration_s": duration_s,
        "false_alarms": [e for e in events if e["state"] == State.OPEN.value],
        "send_delay_p99_ms": round(send_delay_p99(samples) * 1000, 1),
        **usage(before, after),
        **summarize(samples, rows),
    }


async def _detect(system: System, target: Replica, name: str, fault: dict[str, Any]) -> Result:
    watchers = system.callers_of(target.service)
    await system.wait_in_use([target])
    started_at = await system.start_fault(target, fault | {"duration_s": 60})
    opened: dict[str, float] = {}
    while len(opened) < len(watchers) and time.time() < started_at + DETECTION_LIMIT_S:
        await asyncio.sleep(0.2)
        for event in await system.events(watchers, started_at):
            if event["endpoint"] == target.address and event["state"] == State.OPEN.value:
                opened.setdefault(event["caller"], event["at"] - started_at)
    await system.stop_fault(target)
    times = sorted(opened.values())
    missed = len(watchers) - len(opened)
    return {
        "service": target.service,
        "fault": name,
        "callers": len(watchers),
        "missed": missed,
        "first_s": round(times[0], 3) if times else None,
        "last_s": round(times[-1], 3) if not missed else None,
    }


async def detection(
    system: System,
    load: LoadGenerator,
    rate: float,
    repeats: int,
    rng: random.Random,
    services: Iterable[str],
    faults: dict[str, dict[str, Any]],
) -> Result:
    """Inject every fault into these services, one replica at a time, under steady load."""
    trials = [(service, name) for service in services for name in faults for _ in range(repeats)]
    rng.shuffle(trials)
    await system.set_mode(MODES[RESILIENT])
    stop = asyncio.Event()
    send_delays: list[float] = []

    async def keep_loaded() -> None:
        while not stop.is_set():
            send_delays.append(send_delay_p99(await load.run(Load(rate, 20))))

    background = asyncio.create_task(keep_loaded())
    results: list[Result] = []
    before = await _count_later(system, WARMUP_S)
    try:
        for number, (service, name) in enumerate(trials, 1):
            target = rng.choice(system.replicas[service])
            result = await _detect(system, target, name, faults[name])
            results.append(result)
            log.info("trial %d of %d: %s", number, len(trials), result)
        after = await system.counters()
    finally:
        stop.set()
        await background
    return {
        "offered_per_s": rate,
        "send_delay_p99_ms": round(max(send_delays) * 1000, 1),
        "trials": results,
        **usage(before, after),
    }


async def _fault_run(
    system: System, load: LoadGenerator, traffic: Load, mode: str, scenario: Scenario, repeat: int
) -> tuple[Samples, float, Result]:
    """Run one scenario in one mode.

    Returns the samples, when the fault took effect, and what is known about the run.
    """
    replicas = system.replicas[scenario.service]
    targets = replicas if scenario.all_replicas else [replicas[repeat % len(replicas)]]
    await system.set_mode(MODES[mode])
    await system.wait_in_use(targets)
    running = asyncio.create_task(load.run(traffic))
    before = await _count_later(system, WARMUP_S)
    fault = scenario.fault | {"duration_s": FAULT_S}
    started = min(await asyncio.gather(*(system.start_fault(t, fault) for t in targets)))
    after = await _count_later(system, FAULT_S)
    samples = await running
    faulty = {target.address for target in targets}
    opened = {
        (e["caller"], e["endpoint"])
        for e in await system.events(system.all_replicas(), started)
        if e["state"] == State.OPEN.value and e["at"] < started + FAULT_S
    }
    run = {
        "scenario": scenario.name,
        "mode": mode,
        "repeat": repeat,
        "send_delay_p99_ms": round(send_delay_p99(samples) * 1000, 1),
        # Breakers opened for replicas that had no fault, for instance for their callers.
        "healthy_ejected": sum(endpoint not in faulty for _, endpoint in opened),
        **usage(before, after),
        **summarize(samples, samples.between(started, started + FAULT_S)),
    }
    return samples, started, run


async def _undisturbed(
    block: Block,
    modes: tuple[str, ...],
    rng: random.Random,
    measure: Callable[[str], Awaitable[Result]],
) -> list[Result]:
    """Run a block in random order, again from the start whenever other work disturbs it."""
    for _ in range(MAX_ATTEMPTS):
        runs: list[Result] = []
        for mode in rng.sample(modes, len(modes)):
            run = await measure(mode)
            shown = ("scenario", "mode", "repeat", "requests", "succeeded", "p99_ms")
            log.info("run: %s", {key: run[key] for key in shown})
            if reason := disturbance(run):
                log.warning("discarding %s: %s", block, reason)
                await asyncio.sleep(60)
                break
            runs.append(run)
        else:
            return runs
    raise RuntimeError(f"{block} was disturbed {MAX_ATTEMPTS} times")


async def faults(
    system: System, load: LoadGenerator, rate: float, blocks: Iterable[Block], rng: random.Random
) -> Result:
    """Compare latency under faults between the resilient mode and the baselines."""
    traffic = Load(rate, WARMUP_S + FAULT_S + 1)
    scenarios = {scenario.name: scenario for scenario in FAULT_SCENARIOS}
    runs: list[Result] = []
    for name, repeat in blocks:

        async def measure(mode: str, name: str = name, repeat: int = repeat) -> Result:
            samples, started, run = await _fault_run(
                system, load, traffic, mode, scenarios[name], repeat
            )
            run["first"] = summarize(samples, samples.between(started, started + FIRST_S))
            return run

        runs += await _undisturbed((name, repeat), FAULT_MODES, rng, measure)
    return {"offered_per_s": rate, "fault_s": FAULT_S, "first_s": FIRST_S, "runs": runs}


async def overload(
    system: System, load: LoadGenerator, rate: float, blocks: Iterable[Block], rng: random.Random
) -> Result:
    """Compare modes when demand is above capacity.

    `rate` is the normal load. The noisy tenant scenario adds to it.
    """
    even = Load(rate, WARMUP_S + FAULT_S + 1)
    # One of ten tenants sends five times its usual share, on top of the rest.
    noisy = Load(
        rate * 1.4,
        even.duration_s,
        tuple((name, 0.5 if i == 0 else 0.1) for i, (name, _) in enumerate(even.tenants)),
    )
    traffic = dict(zip(OVERLOAD_SCENARIOS, (even, noisy), strict=True))
    # Pricing answers product, cart and checkout pages. Leave it half of what they need.
    demand = rate * sum(PAGES[p].share for p in ("product", "cart", "checkout"))
    pricing = SERVICES["pricing"]
    busy_s = pricing.replicas / (demand / 2)  # Time per request with one worker per replica.
    mean_work_s = pricing.work_ms / 1000 * 1.083  # Mean of the lognormal over its median.
    fault = {"kind": "capacity", "workers": 1, "delay_s": busy_s - mean_work_s}
    priority_of = [PAGES[name].priority for name in PAGE_NAMES]

    runs: list[Result] = []
    for name, repeat in blocks:

        async def measure(mode: str, name: str = name, repeat: int = repeat) -> Result:
            scenario = Scenario(name, "pricing", fault, all_replicas=True)
            samples, started, run = await _fault_run(
                system, load, traffic[name], mode, scenario, repeat
            )
            rows = list(samples.between(started, started + FAULT_S))
            run["by_priority"] = {
                priority.name.lower(): summarize(
                    samples, [i for i in rows if priority_of[samples.page[i]] is priority]
                )
                for priority in Priority
            }
            run["noisy_tenant"] = summarize(samples, [i for i in rows if samples.tenant[i] == 0])
            run["other_tenants"] = summarize(samples, [i for i in rows if samples.tenant[i]])
            return run

        runs += await _undisturbed((name, repeat), OVERLOAD_MODES, rng, measure)
    return {
        "offered_per_s": rate,
        "fault_s": FAULT_S,
        "pricing_demand_per_s": round(demand, 1),
        "pricing_capacity_per_s": round(demand / 2, 1),
        "runs": runs,
    }
