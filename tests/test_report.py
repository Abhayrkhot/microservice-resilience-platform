from typing import Any

import pytest

from bench.experiments import disturbance
from bench.report import replace_disturbed


def run(scenario: str, repeat: int, *, busy: float = 0.4, delay: float = 1.0) -> dict[str, Any]:
    return {
        "scenario": scenario, "repeat": repeat, "host_cpu_busy": busy, "service_cores": 6.0,
        "send_delay_p99_ms": delay,
    }  # fmt: skip


def result(*runs: dict[str, Any]) -> dict[str, Any]:
    return {"machine": {"cpus": 20}, "runs": list(runs)}


def test_disturbance() -> None:
    assert disturbance(run("a", 0) | {"host_cpus": 20}) is None
    assert disturbance(run("a", 0, delay=11) | {"host_cpus": 20}) is not None
    assert disturbance(run("a", 0, busy=0.9) | {"host_cpus": 20}) is not None
    assert disturbance({"send_delay_p99_ms": 1.0}) is None


def test_whole_blocks_are_replaced() -> None:
    first = result(run("a", 0), run("a", 0, busy=0.9), run("a", 1), run("b", 0))
    again = [run("a", 0, busy=0.41), run("a", 0, busy=0.42)]
    unneeded = run("a", 1, busy=0.43)
    assert replace_disturbed(first, result(*again, unneeded)) == ["a, repeat 1"]
    assert first["runs"] == [run("a", 1), run("b", 0), *again]


def test_a_missing_rerun_is_an_error() -> None:
    with pytest.raises(SystemExit, match="not run again"):
        replace_disturbed(result(run("a", 0, delay=50)), result())
