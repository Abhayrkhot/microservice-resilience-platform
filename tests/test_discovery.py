import json
from pathlib import Path
from typing import Any

from resilience.discovery import SliceStore, read_endpoint_file


def endpoint_slice(
    name: str, service: str, endpoints: list[tuple[str, bool | None]]
) -> dict[str, Any]:
    return {
        "metadata": {"name": name, "labels": {"kubernetes.io/service-name": service}},
        "ports": [{"name": "admin", "port": 9090}, {"name": "http", "port": 8080}],
        "endpoints": [
            {"addresses": [ip], "conditions": {} if ready is None else {"ready": ready}}
            for ip, ready in endpoints
        ],
    }


def test_store_follows_changes() -> None:
    seen: dict[str, list[str]] = {}
    store = SliceStore("http", seen.__setitem__)
    store.replace_all(
        [
            endpoint_slice("tax-1", "tax", [("10.0.0.2", True), ("10.0.0.1", None)]),
            endpoint_slice("tax-2", "tax", [("10.0.0.3", True)]),
            endpoint_slice("cart-1", "cart", [("10.0.1.1", False)]),
        ]
    )
    assert seen == {"tax": ["10.0.0.1:8080", "10.0.0.2:8080", "10.0.0.3:8080"], "cart": []}

    store.apply("MODIFIED", endpoint_slice("tax-1", "tax", [("10.0.0.2", False)]))
    assert seen["tax"] == ["10.0.0.3:8080"]
    store.apply("ADDED", endpoint_slice("cart-2", "cart", [("10.0.1.2", True)]))
    assert seen["cart"] == ["10.0.1.2:8080"]
    store.apply("DELETED", endpoint_slice("tax-2", "tax", []))
    assert seen["tax"] == []


def test_relisting_notices_services_that_vanished() -> None:
    seen: dict[str, list[str]] = {}
    store = SliceStore("http", seen.__setitem__)
    store.replace_all([endpoint_slice("tax-1", "tax", [("10.0.0.1", True)])])
    store.replace_all([])
    assert seen == {"tax": []}


def test_slices_without_the_port_or_endpoints() -> None:
    seen: dict[str, list[str]] = {}
    store = SliceStore("other", seen.__setitem__)
    empty = endpoint_slice("cart-1", "cart", []) | {"endpoints": None}
    store.replace_all([endpoint_slice("tax-1", "tax", [("10.0.0.1", True)]), empty])
    assert seen == {"tax": [], "cart": []}


def test_endpoint_file(tmp_path: Path) -> None:
    path = tmp_path / "endpoints.json"
    path.write_text(json.dumps({"http": {"tax": ["a:1"]}, "admin": {"tax": ["a:2"]}}))
    assert read_endpoint_file(path, "admin") == {"tax": ["a:2"]}
