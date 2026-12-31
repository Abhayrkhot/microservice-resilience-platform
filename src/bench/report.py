"""Turn result files into the tables of docs/results.md."""

import argparse
import json
import statistics
from collections.abc import Iterable, Sequence
from pathlib import Path
from typing import Any

from bench.experiments import (
    BASELINE,
    FAULT_MODES,
    FAULT_SCENARIOS,
    OVERLOAD_MODES,
    RESILIENT,
    SLOW_MS,
    disturbance,
)
from bench.stats import Histogram, reduction
from resilience.shedding import Priority

Result = dict[str, Any]

TARGET_RATE = 10_000
TARGET_SUCCESS = 0.999
TARGET_DETECTION_S = 5.0
TARGET_REDUCTION = 0.4


def table(header: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return "\n".join(lines)


def percent(share: float, digits: int = 0) -> str:
    return f"{share * 100:.{digits}f}%"


def verdict(claim: str, *, met: bool) -> str:
    return f"**{'Met' if met else 'Not met'}:** {claim}"


def machine(result: Result) -> str:
    info = result["machine"]
    where = "in Kubernetes (kind)" if info["in_kubernetes"] else "as local processes"
    before, after = info["load_average_before"][0], info["load_average_after"][0]
    return (
        f"Finished {info['finished']}, revision {info['revision']}, {where}, {info['cpus']} CPUs, "
        f"load average {before:.1f} before and {after:.1f} after."
    )


def throughput_section(result: Result) -> str:
    rows = [
        ("Service requests per second, 20 services", f"{result['service_requests_per_s']:,.0f}"),
        ("Gateway requests per second", f"{result['requests'] / result['duration_s']:,.0f}"),
        ("Duration", f"{result['duration_s']:.0f} s"),
        ("Gateway requests succeeded", percent(result["succeeded"] / result["requests"], 3)),
        ("p50 / p99 latency", f"{result['p50_ms']} / {result['p99_ms']} ms"),
        ("CPU used by the services", f"{result['service_cores']} cores"),
        ("Breakers opened without a fault", len(result["false_alarms"])),
    ]
    if "host_cpu_busy" in result:
        rows.insert(6, ("Host CPU busy, everything included", percent(result["host_cpu_busy"])))
    met = (
        result["service_requests_per_s"] >= TARGET_RATE
        and result["succeeded"] >= TARGET_SUCCESS * result["requests"]
    )
    claim = f"{TARGET_RATE:,} service requests per second with at least 99.9% success."
    return (
        f"## Throughput\n\n{verdict(claim, met=met)}\n\n{machine(result)}\n\n"
        f"{table(('Measure', 'Value'), rows)}\n"
    )


def _median(values: Iterable[float | None]) -> str:
    known = [value for value in values if value is not None]
    return f"{statistics.median(known):.2f} s" if known else "none"


def _detection_row(name: str, trials: list[Result]) -> tuple[object, ...]:
    last = [t["last_s"] for t in trials]
    return (
        name,
        len(trials),
        sum(value is not None for value in last),
        _median(t["first_s"] for t in trials),
        _median(last),
        "not detected" if None in last else f"{max(last):.2f} s",
    )


def detection_section(title: str, result: Result) -> str:
    trials = result["trials"]
    names = list(dict.fromkeys(trial["fault"] for trial in trials))
    rows = [
        _detection_row(name, [t for t in trials if t["fault"] == name]) for name in sorted(names)
    ]
    rows.append(_detection_row("**all**", trials))
    header = ("Fault", "Trials", "Seen by every caller", "First caller, median",
              "Last caller, median", "Last caller, worst")  # fmt: skip
    met = all(t["last_s"] is not None and t["last_s"] < TARGET_DETECTION_S for t in trials)
    claim = f"every fault seen by every caller in under {TARGET_DETECTION_S:.0f} s."
    return (
        f"## {title}\n\n{verdict(claim, met=met)}\n\n{machine(result)} "
        f"{result['service_requests_per_s']:,.0f} service requests per second during the "
        f"trials.\n\n{table(header, rows)}\n"
    )


class FaultRuns:
    """Pooled latencies of the fault runs, by mode and scenario."""

    def __init__(self, runs: list[Result]) -> None:
        self._runs = runs
        self.scenarios = [scenario.name for scenario in FAULT_SCENARIOS]

    def pooled(self, mode: str, scenarios: Iterable[str], *, first: bool = False) -> Histogram:
        wanted = set(scenarios)
        return Histogram.merged(
            Histogram.from_json((run["first"] if first else run)["histogram"])
            for run in self._runs
            if run["mode"] == mode and run["scenario"] in wanted
        )

    def p99(self, mode: str, scenarios: Iterable[str], *, first: bool = False) -> int:
        value = self.pooled(mode, scenarios, first=first).percentile(99)
        assert value is not None, f"no runs in mode {mode}"
        return value

    def share(self, mode: str, field: str) -> float:
        mine = [run for run in self._runs if run["mode"] == mode]
        return float(sum(run[field] for run in mine) / sum(run["requests"] for run in mine))

    def mean(self, mode: str, field: str) -> float:
        return float(statistics.mean(run[field] for run in self._runs if run["mode"] == mode))


def faults_section(result: Result) -> str:
    runs = FaultRuns(result["runs"])
    baselines = [mode for mode in FAULT_MODES if mode != RESILIENT]
    dominant = "optional service down"
    groups = [(name, [name], False) for name in runs.scenarios]
    groups += [
        ("**all pooled**", runs.scenarios, False),
        (f"pooled without {dominant}", [s for s in runs.scenarios if s != dominant], False),
        (f"pooled, first {result['first_s']:.0f} s only", runs.scenarios, True),
    ]
    rows = []
    for label, scenarios, first in groups:
        ours = runs.p99(RESILIENT, scenarios, first=first)
        theirs = [runs.p99(mode, scenarios, first=first) for mode in baselines]
        gains = (reduction(theirs[0], ours), reduction(min(theirs), ours))
        rows.append((label, ours, *theirs, *(percent(gain) for gain in gains)))
    header = ("p99, ms", *FAULT_MODES, "lower than baseline", "lower than best baseline")

    pooled = {mode: runs.pooled(mode, runs.scenarios) for mode in FAULT_MODES}
    others = [
        (
            mode,
            pooled[mode].percentile(99.9),
            percent(pooled[mode].share_above(SLOW_MS), 2),
            percent(runs.share(mode, "succeeded"), 3),
            percent(runs.share(mode, "degraded"), 2),
            f"{runs.mean(mode, 'healthy_ejected'):.1f}",
        )
        for mode in FAULT_MODES
    ]
    other_header = ("Mode", "p99.9, ms", f"Over {SLOW_MS} ms", "Succeeded",
                    "Served without an optional part", "Healthy replicas ejected")  # fmt: skip

    per_repeat = []
    for repeat in sorted({run["repeat"] for run in result["runs"]}):
        part = FaultRuns([run for run in result["runs"] if run["repeat"] == repeat])
        best = min(part.p99(mode, part.scenarios) for mode in baselines)
        per_repeat.append(percent(reduction(best, part.p99(RESILIENT, part.scenarios))))

    ours = runs.p99(RESILIENT, runs.scenarios)
    best = min(runs.p99(mode, runs.scenarios) for mode in baselines)
    met = reduction(best, ours) >= TARGET_REDUCTION and runs.share(
        RESILIENT, "succeeded"
    ) >= runs.share(BASELINE, "succeeded")
    claim = (
        "pooled p99 at least 40% lower than the best baseline, with a success rate no lower "
        "than the baseline's."
    )
    return (
        "\n\n".join(
            (
                "## Latency under faults",
                verdict(claim, met=met),
                machine(result),
                table(header, rows),
                "Pooled gain over the best baseline in each repeat: " + ", ".join(per_repeat) + ".",
                table(other_header, others),
            )
        )
        + "\n"
    )


def overload_section(result: Result) -> str:
    runs = result["runs"]
    seconds = result["fault_s"]
    rows = []
    for scenario in dict.fromkeys(r["scenario"] for r in runs):
        for mode in OVERLOAD_MODES:
            mine = [r for r in runs if (r["scenario"], r["mode"]) == (scenario, mode)]

            def rate(parts: list[Result]) -> str:
                return percent(
                    sum(p["succeeded"] for p in parts) / sum(p["requests"] for p in parts)
                )

            rows.append(
                (
                    scenario,
                    mode,
                    f"{sum(r['succeeded'] for r in mine) / seconds / len(mine):.0f} per s",
                    *(rate([r["by_priority"][p.name.lower()] for r in mine]) for p in Priority),
                    rate([r["noisy_tenant"] for r in mine]),
                    rate([r["other_tenants"] for r in mine]),
                    f"{statistics.median(r['p99_ms_successful'] for r in mine):.0f} ms",
                )
            )  # fmt: skip
    header = ("Scenario", "Mode", "Pages served", "Critical", "Normal", "Sheddable",
              "Tenant 0", "Other tenants", "p99 of served pages")  # fmt: skip
    return (
        f"## Overload\n\n{machine(result)} `pricing` could serve "
        f"{result['pricing_capacity_per_s']:.0f} of the {result['pricing_demand_per_s']:.0f} "
        f"requests per second that normal traffic needs. Columns with a share show how many "
        f"requests of that kind succeeded.\n\n{table(header, rows)}\n"
    )


def replace_disturbed(result: Result, rerun: Result) -> list[str]:
    """Swap every block that other work disturbed for its rerun. Returns the blocks swapped."""

    def block(run: Result) -> tuple[str, int]:
        return run["scenario"], run["repeat"]

    cpus = result["machine"]["cpus"]
    disturbed = {block(r) for r in result["runs"] if disturbance({"host_cpus": cpus} | r)}
    if missing := disturbed - {block(r) for r in rerun["runs"]}:
        raise SystemExit(f"disturbed and not run again: {sorted(missing)}")
    result["runs"] = [r for r in result["runs"] if block(r) not in disturbed]
    result["runs"] += [r for r in rerun["runs"] if block(r) in disturbed]
    return [f"{name}, repeat {repeat + 1}" for name, repeat in sorted(disturbed)]


def _swapped(blocks: list[str]) -> str:
    if not blocks:
        return ""
    return (
        "\nOther work on the machine disturbed these blocks, so all their modes were discarded "
        "and run again: " + "; ".join(blocks) + ".\n"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path, nargs="?", default=Path("results"))
    folder = parser.parse_args().results

    def load(name: str) -> Result:
        result: Result = json.loads((folder / f"{name}.json").read_text())
        return result

    detection, quiet, weak = (
        load(name) for name in ("detection", "detection-quiet", "detection-weak")
    )
    throughput, faults, overload = load("throughput"), load("faults"), load("overload")
    swapped_faults = replace_disturbed(faults, load("faults-rerun"))
    swapped_overload = replace_disturbed(overload, load("overload-rerun"))
    for result in (throughput, detection, quiet, weak):
        if reason := disturbance({"host_cpus": result["machine"]["cpus"]} | result):
            raise SystemExit(f"{result['experiment']} was disturbed: {reason}")
    sections = (
        "# Results\n\nGenerated from `results/` by `shop-report`. The method is in "
        "[design.md](design.md).\n",
        throughput_section(throughput),
        detection_section("Fault detection at full load", detection),
        detection_section("Fault detection at a tenth of the load", quiet),
        detection_section("Detection of weak faults at full load", weak),
        faults_section(faults) + _swapped(swapped_faults),
        overload_section(overload) + _swapped(swapped_overload),
    )
    print("\n".join(sections), end="")


if __name__ == "__main__":
    main()
