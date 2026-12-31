# Microservice resilience platform

A Python library that keeps a call graph responsive when parts of it fail, and a 20-service
system on Kubernetes to measure how well it does that under injected faults.

- **Failure detection and circuit breaking** per replica, from failures, slow calls and streaks.
- **Load shedding** with priorities, using a concurrency limit that follows queueing delay.
- **Adaptive rate limiting** at the gateway, shared fairly between tenants.
- **Retry budgets, deadlines and cancellation** across the whole call graph.
- **Fault injection**: latency, errors, hangs, refused connections, lost capacity.
- **OpenTelemetry traces, Prometheus metrics and alerts, a Grafana dashboard.**

## Results

Measured in a kind cluster on one 20-thread laptop (Core i7-12700H), with 63 pods and the load
generator sharing the machine. Full tables are in [docs/results.md](docs/results.md).

| Target | Measured | |
|---|---|---|
| 10,000 requests/s across 20 services | 10,275 service requests/s for 60 s, from 1,397 page requests/s at the gateway, all successful | met |
| Faults detected in under 5 s | 228 of 228 injected faults seen by every caller, median 0.7 s, worst 4.9 s | met at full load |
| 40% lower p99 under faults | 69 ms, against 310 ms for the best of four baselines (78% lower) and 623 ms for the standard one (89% lower) | met |

What these numbers do not say:

- The services are synthetic. Their work is a timed wait. Everything around it is real: network
  calls, queues, timeouts, probes and failures.
- The baseline is not naive. It has timeouts, retries on another replica, deadlines, bounded
  queues, fallbacks and readiness probes.
- The gain depends on the fault. It is 76% when an optional service is down, 53% for a slow
  replica and 43% for a hung one, but only 12% for a failing replica and nothing for a crashed
  one, because one immediate retry already hides those. Without the optional service scenario the
  pooled gain is 41%.
- Detection needs traffic. At a tenth of the load, callers missed 2 of 76 faults within 10 s and
  4 more took over 5 s. Weak faults, such as a fifth of requests failing, are often not detected
  at all.
- Under overload, a baseline with a short queue serves slightly more pages in total. Load
  shedding decides which ones: with half the capacity gone, 98% of checkouts succeed instead of
  47%.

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
