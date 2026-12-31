"""Command line for the experiments. Writes one JSON file per experiment."""

import argparse
import datetime
import json
import logging
import os
import platform
import random
from pathlib import Path

import aiohttp
import uvloop

from bench import experiments
from bench.load import LoadGenerator
from bench.system import System
from shop.topology import GATEWAY, SERVICES


def _blocks(args: argparse.Namespace) -> list[experiments.Block]:
    """The blocks named on the command line, or every scenario in every repeat."""
    if args.blocks:
        return [(name, int(repeat)) for name, repeat in (b.rsplit("/", 1) for b in args.blocks)]
    if args.experiment == "faults":
        names = tuple(scenario.name for scenario in experiments.FAULT_SCENARIOS)
    else:
        names = experiments.OVERLOAD_SCENARIOS
    return [(name, repeat) for repeat in range(args.repeats) for name in names]


async def _run(args: argparse.Namespace) -> None:
    load_before = os.getloadavg()
    rng = random.Random(args.seed)
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        system = await System.find(args.endpoints, session)
        load = LoadGenerator(system.gateways, args.load_processes, args.seed)
        try:
            match args.experiment:
                case "throughput":
                    result = await experiments.throughput(system, load, args.rate, args.duration)
                case "detection":
                    faults = experiments.WEAK_FAULTS if args.weak else experiments.CLEAR_FAULTS
                    result = await experiments.detection(
                        system, load, args.rate, args.repeats, rng, args.services, faults
                    )
                case "faults":
                    result = await experiments.faults(system, load, args.rate, _blocks(args), rng)
                case "overload":
                    result = await experiments.overload(system, load, args.rate, _blocks(args), rng)
        finally:
            load.close()
    result["experiment"] = args.experiment
    result["seed"] = args.seed
    result["machine"] = {
        "finished": datetime.datetime.now(datetime.UTC).isoformat(timespec="seconds"),
        "platform": platform.platform(),
        "cpus": os.cpu_count(),
        "load_average_before": load_before,
        "load_average_after": os.getloadavg(),
        "in_kubernetes": args.endpoints is None,
        "revision": os.environ.get("REVISION", "unknown"),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=1) + "\n")
    logging.info("wrote %s", args.output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("experiment", choices=["throughput", "detection", "faults", "overload"])
    parser.add_argument("--rate", type=float, required=True, help="gateway requests per second")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--duration", type=float, default=60.0, help="seconds, for throughput")
    parser.add_argument("--repeats", type=int, default=5)
    targets = [name for name in SERVICES if name != GATEWAY]
    parser.add_argument(
        "--services", nargs="+", choices=targets, default=targets, help="for detection"
    )
    parser.add_argument("--weak", action="store_true", help="for detection: faults hard to see")
    parser.add_argument(
        "--blocks", nargs="+", metavar="SCENARIO/REPEAT", help="for faults and overload: only these"
    )
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--load-processes", type=int, default=3)
    parser.add_argument(
        "--endpoints", type=Path, help="file written by shop-local; default is Kubernetes"
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    uvloop.run(_run(args))


if __name__ == "__main__":
    main()
