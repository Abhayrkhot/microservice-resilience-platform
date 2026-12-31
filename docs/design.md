# Design

A small Python library that keeps a call graph responsive when parts of it fail, a
20-service synthetic shop that uses it, and a harness that injects faults and measures
the effect. This file was written before anything was measured. Changes made after the
first measurement are listed at the end, with the reason.

## What is real and what is simulated

Real: the processes, sockets, HTTP calls, timeouts, retries, queues, breakers, limiters,
kubelet probes, tracing and metrics. Simulated: the work inside each service, which is an
`asyncio.sleep` drawn from a lognormal distribution while holding one of a fixed number of
worker slots. All 20 services run the same program and differ only in their entry in
`src/shop/topology.py`.

A slot is held for a service's own work, not while it waits for other services. Services
that hold a worker during downstream calls (threaded servers) cascade more easily than this,
so the baseline here is better off than it would be in that style.

## Components

| Part | Where it runs | What it does |
|---|---|---|
| Failure detector and circuit breaker | caller, one per endpoint | Opens on failure rate, slow-call rate, or a streak of bad calls. Calls go to the other endpoints. When every endpoint is open the call fails at once. |
| Retry budget | caller, one per dependency | Caps retries at a share of first attempts, so retries cannot multiply an overload. |
| Load shedding | every service | Adaptive concurrency limit driven by time spent waiting for a worker slot. Low priority work is refused first. |
| Adaptive rate limiting | gateway, per route | When a route's dependencies report overload, its admitted rate is cut and shared max-min fairly between tenants. |
| Fault injection | every service | Latency, errors, hang, refused connections, reduced capacity. Every fault expires by itself. |

One breaker per endpoint covers both ejecting a bad replica and failing fast on a dead
dependency, so there is no second dependency-level breaker to disagree with it.

A refusal because of overload, or a failure further downstream, says nothing about the health
of the endpoint that returned it, so neither counts against its breaker. A service that is
itself full may be tried again on another replica. A failure passed up from further down is not
retried, because the service that returned it already did.

## Baseline

The baseline is the same system with the same binaries, replicas and topology, with these
four features off: breakers, retry budget, load shedding, adaptive rate limiting. It keeps
everything a sensible operator would already have:

- Per-attempt timeouts. A leaf service gets 150 ms, about 20 times its median work. A
  service with dependencies gets 150 ms plus the longest timeout below it, so one child call
  can time out and be retried without the parent timing out.
- One retry, on a different replica, after a jittered 5 to 25 ms pause, for idempotent calls.
- A 2 s deadline set at the gateway and passed downstream. Expired work is dropped and
  abandoned work is cancelled.
- Bounded worker queues that answer 503 when full.
- Optional dependencies: when one fails the page is served without it.
- Kubernetes readiness probes (every 5 s, 2 failures), so a crashed or hung pod leaves the
  endpoint list. Both modes watch EndpointSlices.
- Round robin between endpoints.

Both modes use the same values. As a check that the timeout choice does not decide the
result, the baseline is also run with all timeouts halved and doubled, and the comparison is
reported against the best of the three.

## How each target is measured

**10,000 requests per second across 20 services.** The sum over the 20 services of requests
handled per second, from their own Prometheus counters over at least 60 s. Health checks,
scrapes and control calls are not counted. The rate of requests entering at the gateway is
reported next to it, because one of those becomes about seven service requests. It counts as
reached only with all resilience features, metrics and trace sampling on, and with at least
99.9% of gateway requests succeeding. The load is open loop: arrivals follow a Poisson
process and do not slow down when the system does.

**Fault detection under 5 seconds.** From the moment the fault takes effect in the target
process to the moment a breaker opens for it, on one host clock. Two times are reported:
the first caller to open, and the last of all calling processes to open. The target is judged
on the last one, at the maximum over all trials. Trials cover every service except the
gateway, with four faults each: latency, errors, hang, crash. Undetected faults count as
misses, not as missing data. Breakers that open without a fault are counted in fault-free
runs.

**40% lower p99 under faults.** Five scenarios, chosen before any run:

| Scenario | Fault |
|---|---|
| slow replica | one of three `inventory` replicas takes 300 ms longer |
| failing replica | one of three `pricing` replicas answers 500 |
| crashed replica | one of three `catalog` replicas refuses connections |
| hung replica | one of three `sessions` replicas accepts requests and never answers |
| optional service down | all three `recommendations` replicas take 1 s longer |

Each fault lasts 30 s. Each scenario runs five times in each mode, alternating which mode
goes first, on the same running processes, so drift on the machine affects both. The window
starts when the fault does, so the time before detection is included.

- Latency is measured from when a request was due to be sent, not from when it was sent.
- A request that fails for any reason is charged the 2 s client timeout. Failing fast
  therefore cannot improve p99.
- The headline is the p99 of all requests from the five scenarios pooled. Every scenario is
  also reported alone, including those where the gain is under 40%.
- The success rate must not be lower than the baseline's. Responses served without an optional
  part are counted and reported.

**Overload** is reported separately, since shedding means refusing work on purpose and the
charge above would hide everything else. Two scenarios: `pricing` loses capacity until it can
serve about half its demand, and one tenant raises its traffic fivefold. Reported: goodput,
success rate by priority and by tenant, and p99 of accepted requests, in both modes.

A run is thrown away, and said to be, if the load generator itself fell behind (p99 send
delay above 10 ms). Machine load from other work is recorded with every run.
