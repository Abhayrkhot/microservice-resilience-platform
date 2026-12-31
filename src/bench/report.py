"""Turn result files into the tables of docs/results.md."""

import argparse
import json
import statistics
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any

from bench.experiments import BASELINE, FAULT_MODES, FAULT_SCENARIOS, MAX_SEND_DELAY_S, RESILIENT
from bench.stats import Histogram, reduction
from resilience.shedding import Priority

Result = dict[str, Any]


def table(header: Sequence[str], rows: Iterable[Sequence[object]]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(cell) for cell in row) + " |" for row in rows]
    return "\n".join(lines)


def percent(share: float, digits: int = 0) -> str:
    return f"{share * 100:.{digits}f}%"


def machine(result: Result) -> str:
    info = result["machine"]
    where = "in Kubernetes (kind)" if info["in_kubernetes"] else "as local processes"
    before, after = info["load_average_before"][0], info["load_average_after"][0]
    return (
        f"{info['started']}, revision {info['revision']}, {where}, {info['cpus']} CPUs, "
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
    return f"## Throughput\n\n{machine(result)}\n\n{table(('Measure', 'Value'), rows)}\n"


def _detection_row(name: str, trials: list[Result]) -> tuple[object, ...]:
    last = sorted(t["last_s"] for t in trials if t["last_s"] is not None)
    first = [t["first_s"] for t in trials if t["first_s"] is not None]
    missed = sum(t["missed"] > 0 for t in trials)
    if not last:
        return name, len(trials), missed, "", "", ""
    return (
        name,
        len(trials),
        missed,
        f"{statistics.median(first):.2f} s",
        f"{statistics.median(last):.2f} s",
        f"{last[-1]:.2f} s",
    )


def detection_section(title: str, result: Result) -> str:
    trials = result["trials"]
    kinds = sorted({trial["fault"] for trial in trials})
    rows = [_detection_row(kind, [t for t in trials if t["fault"] == kind]) for kind in kinds]
    rows.append(_detection_row("**all**", trials))
    header = ("Fault", "Trials", "Missed by a caller", "First caller, median",
              "Last caller, median", "Last caller, maximum")  # fmt: skip
    return (
        f"## {title}\n\n{machine(result)} {result['service_requests_per_s']:,.0f} service "
        f"requests per second during the trials.\n\n{table(header, rows)}\n"
    )


def _pooled(runs: list[Result], keep: Callable[[Result], bool]) -> Histogram:
    return Histogram.merged(Histogram.from_json(r["histogram"]) for r in runs if keep(r))


def _p99(runs: list[Result], mode: str, scenario: str | None = None) -> int:
    histogram = _pooled(runs, lambda r: r["mode"] == mode and scenario in (None, r["scenario"]))
    value = histogram.percentile(99)
    assert value is not None, f"no requests for {mode}, {scenario}"
    return value


def _share(runs: list[Result], mode: str, field: str) -> str:
    mine = [r for r in runs if r["mode"] == mode]
    return percent(sum(r[field] for r in mine) / sum(r["requests"] for r in mine), 3)


def faults_section(result: Result) -> str:
    runs = result["runs"]
    baselines = [mode.name for mode in FAULT_MODES if mode is not RESILIENT]
    scenarios: list[tuple[str, str | None]] = [(s.name, s.name) for s in FAULT_SCENARIOS]
    scenarios.append(("**all pooled**", None))
    rows = []
    for label, scenario in scenarios:
        ours = _p99(runs, RESILIENT.name, scenario)
        theirs = [_p99(runs, name, scenario) for name in baselines]
        rows.append(
            (label, ours, *theirs, percent(reduction(theirs[0], ours)),
             percent(reduction(min(theirs), ours)))
        )  # fmt: skip
    header = ("p99, ms", RESILIENT.name, *baselines, "lower than baseline",
              "lower than best baseline")  # fmt: skip

    repeats = sorted({r["repeat"] for r in runs})
    per_repeat = []
    for repeat in repeats:
        mine = [r for r in runs if r["repeat"] == repeat]
        gain = reduction(_p99(mine, BASELINE.name), _p99(mine, RESILIENT.name))
        per_repeat.append(percent(gain))

    success = [
        (mode.name, _share(runs, mode.name, "succeeded"), _share(runs, mode.name, "degraded"))
        for mode in FAULT_MODES
    ]
    return (
        "\n\n".join(
            (
                "## Latency under faults",
                machine(result),
                table(header, rows),
                f"Pooled gain over the baseline in each repeat: {', '.join(per_repeat)}.",
                table(("Mode", "Requests succeeded", "Served without an optional part"), success),
            )
        )
        + "\n"
    )


def overload_section(result: Result) -> str:
    runs = result["runs"]
    seconds = result["fault_s"]
    rows = []
    for scenario in dict.fromkeys(r["scenario"] for r in runs):
        for mode in (RESILIENT.name, BASELINE.name):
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


def late_runs(results: Iterable[Result]) -> list[str]:
    """Runs that break the design's rule on how late the generator may send."""
    limit = MAX_SEND_DELAY_S * 1000
    late = []
    for result in results:
        for run in result.get("runs", [result]):
            if run.get("send_delay_p99_ms", 0) > limit:
                name = [str(run[k]) for k in ("scenario", "mode", "repeat") if k in run]
                late.append(" / ".join([result["experiment"], *name]))
    return late


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path, nargs="?", default=Path("results"))
    folder = parser.parse_args().results

    def load(name: str) -> Result:
        result: Result = json.loads((folder / f"{name}.json").read_text())
        return result

    detection, quiet = load("detection"), load("detection-quiet")
    throughput, faults, overload = load("throughput"), load("faults"), load("overload")
    if late := late_runs([throughput, faults, overload]):
        raise SystemExit("the load generator fell behind in: " + ", ".join(late))
    sections = (
        "# Results\n\nGenerated from `results/` by `shop-report`. The method is in "
        "[design.md](design.md).\n",
        throughput_section(throughput),
        detection_section("Fault detection at full load", detection),
        detection_section("Fault detection at a tenth of the load", quiet),
        faults_section(faults),
        overload_section(overload),
    )
    print("\n".join(sections), end="")


if __name__ == "__main__":
    main()
