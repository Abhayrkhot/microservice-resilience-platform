# Microservice resilience platform

A Python library that keeps a call graph responsive when parts of it fail, and a 20-service
system on Kubernetes to measure how well it does that under injected faults.

- **Failure detection and circuit breaking** per replica, from failures, slow calls and streaks.
- **Load shedding** with priorities, using a concurrency limit that follows queueing delay.
- **Adaptive rate limiting** at the gateway, shared fairly between tenants.
- **Retry budgets, deadlines and cancellation** across the whole call graph.
- **Fault injection**: latency, errors, hangs, refused connections, lost capacity.
- **OpenTelemetry traces, Prometheus metrics and alerts, a Grafana dashboard.**

RESULTS_HERE

## Run it

Needs [uv](https://docs.astral.sh/uv/). This starts all 63 processes on one machine:

```bash
uv sync
uv run shop-local
```

Then, in a second terminal:

```bash
uv run shop-bench throughput --rate 300 --duration 20 \
  --endpoints tmp/endpoints.json --output results/local.json
```

On Kubernetes, with Docker, kind and kubectl installed:

```bash
scripts/cluster.sh up
scripts/smoke.sh
scripts/experiment.sh throughput --rate 1400
```

The cluster keeps its credentials in `tmp/kubeconfig`. To see the dashboard, forward its port and
open http://localhost:3000/d/resilience. Traces are in Jaeger, service `jaeger`, port 16686.

```bash
KUBECONFIG=tmp/kubeconfig kubectl -n observability port-forward service/grafana 3000
```

To break something by hand, post a fault to the admin port of any replica. It ends by itself:

```bash
KUBECONFIG=tmp/kubeconfig kubectl -n shop port-forward deployment/pricing 9090
curl -X POST localhost:9090/fault -d '{"kind": "latency", "delay_s": 0.3, "duration_s": 30}'
```

## Layout

| Path | Contents |
|---|---|
| `src/resilience` | The library. Knows nothing about the shop. |
| `src/shop` | The 20 services: one program, configured by `topology.py`. |
| `src/bench` | Load generator, experiments, report. |
| `deploy`, `scripts` | kind cluster, monitoring, experiment runner. |
| `docs/design.md` | How it works, what is simulated, how each number is measured. |
| `docs/results.md` | All results, generated from `results/`. |

Checks: `uv run pytest`, `uv run mypy`, `uv run ruff check`.
