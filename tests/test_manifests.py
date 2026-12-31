import json
from pathlib import Path
from typing import Any

import pytest
import yaml

from shop.main import Settings
from shop.manifests import build
from shop.topology import SERVICES

ROOT = Path(__file__).parent.parent


def items(kind: str, *, fault_injection: bool = False) -> list[dict[str, Any]]:
    built = build("image:tag", features="resilient", fault_injection=fault_injection)
    return [item for item in built["items"] if item["kind"] == kind]


def test_every_service_is_deployed() -> None:
    for kind in ("Deployment", "Service", "PodDisruptionBudget"):
        assert {item["metadata"]["name"] for item in items(kind)} == set(SERVICES)


def test_containers_get_settings_the_service_accepts() -> None:
    for item in items("Deployment"):
        (container,) = item["spec"]["template"]["spec"]["containers"]
        settings = Settings.from_env({e["name"]: e["value"] for e in container["env"]})
        assert settings.service == item["metadata"]["name"]
        assert not settings.fault_injection
        ports = {port["name"]: port["containerPort"] for port in container["ports"]}
        assert ports == {"http": settings.data_port, "admin": settings.admin_port}


def test_fault_injection_and_bench_pod_are_opt_in() -> None:
    assert items("Pod") == []
    assert len(items("Pod", fault_injection=True)) == 1
    env = items("Deployment", fault_injection=True)[0]["spec"]["template"]["spec"]["containers"][0]
    assert {"name": "FAULT_INJECTION", "value": "on"} in env["env"]


@pytest.mark.parametrize(
    ("change", "message"),
    [({"SERVICE": "bank"}, "bank"), ({"FEATURES": "magic"}, "magic"), ({"DATA_PORT": "x"}, "x")],
)
def test_bad_settings_are_rejected(change: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        Settings.from_env({"SERVICE": "tax"} | change)


def test_dashboard_and_alerts_use_metrics_that_exist() -> None:
    from prometheus_client import CollectorRegistry

    from resilience.telemetry import Metrics

    registry = CollectorRegistry()
    Metrics(registry)
    known = {sample.removesuffix("_total") for sample in registry._names_to_collectors}
    dashboard = json.loads((ROOT / "deploy/grafana/resilience.json").read_text())
    expressions = [t["expr"] for panel in dashboard["panels"] for t in panel["targets"]]
    alerts = yaml.safe_load((ROOT / "deploy/alerts.yaml").read_text())
    expressions += [rule["expr"] for group in alerts["groups"] for rule in group["rules"]]
    for expression in expressions:
        assert any(name in expression for name in known | {"up{"}), expression
