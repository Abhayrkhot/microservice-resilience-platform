"""Run all services as processes on this machine, without Kubernetes.

There is no kubelet here, so nothing takes a dead replica out of the endpoint list. Use it for
development, and Kubernetes for comparisons with the baseline. All processes also share one
address, so long runs with many timeouts can use up the local ports: every timed-out HTTP/1.1
request costs a connection.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

from shop.main import ADMIN_PORT_NAME, DATA_PORT_NAME
from shop.topology import SERVICES

_HOST = "127.0.0.1"
_START_TIMEOUT_S = 60


def plan_ports(base_port: int) -> dict[str, dict[str, list[str]]]:
    """Give every replica one data port and one admin port, counting up from the base."""
    data: dict[str, list[str]] = {}
    admin: dict[str, list[str]] = {}
    offset = sum(service.replicas for service in SERVICES.values())
    port = base_port
    for service in SERVICES.values():
        ports = range(port, port + service.replicas)
        data[service.name] = [f"{_HOST}:{p}" for p in ports]
        admin[service.name] = [f"{_HOST}:{p + offset}" for p in ports]
        port += service.replicas
    return {DATA_PORT_NAME: data, ADMIN_PORT_NAME: admin}


def _is_ready(address: str) -> bool:
    try:
        with urllib.request.urlopen(f"http://{address}/healthz", timeout=1) as response:
            return bool(response.status == 200)
    except (urllib.error.URLError, OSError):
        return False


def _wait_ready(addresses: list[str], processes: list[subprocess.Popen[bytes]]) -> None:
    give_up = time.monotonic() + _START_TIMEOUT_S
    waiting = set(addresses)
    while waiting:
        if any(p.poll() is not None for p in processes):
            raise RuntimeError("a service exited during start")
        if time.monotonic() > give_up:
            raise RuntimeError(f"not ready after {_START_TIMEOUT_S} s: {sorted(waiting)}")
        waiting = {a for a in waiting if not _is_ready(a)}
        time.sleep(0.2)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-port", type=int, default=21000)
    parser.add_argument("--endpoints", type=Path, default=Path("tmp/endpoints.json"))
    parser.add_argument("--features", default="resilient")
    args = parser.parse_args()

    ports = plan_ports(args.base_port)
    args.endpoints.parent.mkdir(parents=True, exist_ok=True)
    args.endpoints.write_text(json.dumps(ports, indent=2))

    # Both ways to stop go through the cleanup below.
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    processes: list[subprocess.Popen[bytes]] = []
    try:
        for name, addresses in ports[DATA_PORT_NAME].items():
            for data, admin in zip(addresses, ports[ADMIN_PORT_NAME][name], strict=True):
                env = os.environ | {
                    "SERVICE": name,
                    "HOST": _HOST,
                    "DATA_PORT": data.rpartition(":")[2],
                    "ADMIN_PORT": admin.rpartition(":")[2],
                    "ENDPOINTS_FILE": str(args.endpoints),
                    "FEATURES": args.features,
                    "FAULT_INJECTION": "on",
                    "DRAIN_S": "0",
                }
                # A session of its own keeps Ctrl-C from reaching the children directly.
                processes.append(
                    subprocess.Popen(
                        [sys.executable, "-m", "shop.main"], env=env, start_new_session=True
                    )
                )
        _wait_ready([a for group in ports[DATA_PORT_NAME].values() for a in group], processes)
        print(f"{len(processes)} processes ready, endpoints in {args.endpoints}", flush=True)
        signal.pause()
    except KeyboardInterrupt:
        pass
    finally:
        for process in processes:
            process.terminate()
        for process in processes:
            process.wait(timeout=15)


if __name__ == "__main__":
    main()
