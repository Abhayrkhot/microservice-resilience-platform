# Results

Generated from `results/` by `shop-report`. The method is in [design.md](design.md).

## Throughput

**Met:** 10,000 service requests per second with at least 99.9% success.

Finished 2026-12-31T02:17:46+00:00, revision 239ee7a, in Kubernetes (kind), 20 CPUs, load average 3.6 before and 7.3 after.

| Measure | Value |
|---|---|
| Service requests per second, 20 services | 10,275 |
| Gateway requests per second | 1,397 |
| Duration | 60 s |
| Gateway requests succeeded | 100.000% |
| p50 / p99 latency | 19 / 65 ms |
| CPU used by the services | 6.31 cores |
| Host CPU busy, everything included | 43% |
| Breakers opened without a fault | 0 |

## Fault detection at full load

**Met:** every fault seen by every caller in under 5 s.

Finished 2026-12-31T03:50:07+00:00, revision 239ee7a, in Kubernetes (kind), 20 CPUs, load average 35.4 before and 25.2 after. 10,058 service requests per second during the trials.

| Fault | Trials | Seen by every caller | First caller, median | Last caller, median | Last caller, worst |
|---|---|---|---|---|---|
| 300 ms slower | 57 | 57 | 0.65 s | 0.83 s | 2.28 s |
| all requests fail | 57 | 57 | 0.37 s | 0.52 s | 1.72 s |
| crash | 57 | 57 | 0.36 s | 0.51 s | 2.16 s |
| hang | 57 | 57 | 0.66 s | 0.82 s | 4.85 s |
| **all** | 228 | 228 | 0.48 s | 0.69 s | 4.85 s |

## Fault detection at a tenth of the load

**Not met:** every fault seen by every caller in under 5 s.

Finished 2026-12-31T03:58:23+00:00, revision 239ee7a, in Kubernetes (kind), 20 CPUs, load average 15.7 before and 3.3 after. 1,009 service requests per second during the trials.

| Fault | Trials | Seen by every caller | First caller, median | Last caller, median | Last caller, worst |
|---|---|---|---|---|---|
| 300 ms slower | 19 | 18 | 1.11 s | 2.02 s | not detected |
| all requests fail | 19 | 19 | 0.70 s | 1.42 s | 6.04 s |
| crash | 19 | 19 | 0.68 s | 1.80 s | 8.48 s |
| hang | 19 | 18 | 1.01 s | 2.06 s | not detected |
| **all** | 76 | 74 | 0.90 s | 1.82 s | not detected |

## Detection of weak faults at full load

**Not met:** every fault seen by every caller in under 5 s.

Finished 2026-12-31T04:20:23+00:00, revision daa4610, in Kubernetes (kind), 20 CPUs, load average 10.2 before and 12.9 after. 10,041 service requests per second during the trials.

| Fault | Trials | Seen by every caller | First caller, median | Last caller, median | Last caller, worst |
|---|---|---|---|---|---|
| 100 ms slower | 19 | 12 | 0.62 s | 0.72 s | not detected |
| a fifth of requests fail | 19 | 11 | 1.79 s | 6.36 s | not detected |
| half of requests fail | 19 | 19 | 0.72 s | 1.16 s | 8.63 s |
| **all** | 57 | 42 | 0.79 s | 1.19 s | not detected |

## Latency under faults

**Met:** pooled p99 at least 40% lower than the best baseline, with a success rate no lower than the baseline's.

Finished 2026-12-31T03:35:14+00:00, revision 239ee7a, in Kubernetes (kind), 20 CPUs, load average 7.3 before and 10.7 after.

| p99, ms | resilient | baseline | baseline, timeouts halved | baseline, timeouts doubled | baseline, optional calls not retried | lower than baseline | lower than best baseline |
|---|---|---|---|---|---|---|---|
| slow replica | 69 | 224 | 148 | 373 | 223 | 69% | 53% |
| failing replica | 67 | 76 | 77 | 76 | 77 | 12% | 12% |
| crashed replica | 68 | 67 | 67 | 67 | 67 | -1% | -1% |
| hung replica | 69 | 195 | 121 | 347 | 195 | 65% | 43% |
| optional service down | 74 | 632 | 339 | 1228 | 314 | 88% | 76% |
| **all pooled** | 69 | 623 | 331 | 1216 | 310 | 89% | 78% |
| pooled without optional service down | 68 | 191 | 116 | 341 | 191 | 64% | 41% |
| pooled, first 10 s only | 74 | 624 | 330 | 1218 | 310 | 88% | 76% |

Pooled gain over the best baseline in each repeat: 78%, 78%, 77%, 77%, 78%.

| Mode | p99.9, ms | Over 150 ms | Succeeded | Served without an optional part | Healthy replicas ejected |
|---|---|---|---|---|---|
| resilient | 318 | 0.27% | 100.000% | 12.98% | 0.0 |
| baseline | 635 | 13.20% | 100.000% | 12.92% | 0.0 |
| baseline, timeouts halved | 344 | 12.80% | 100.000% | 12.90% | 0.0 |
| baseline, timeouts doubled | 1232 | 8.76% | 100.000% | 12.89% | 0.0 |
| baseline, optional calls not retried | 316 | 15.57% | 100.000% | 12.91% | 0.0 |

Other work on the machine disturbed these blocks, so all their modes were discarded and run again: crashed replica, repeat 4; failing replica, repeat 4; hung replica, repeat 2; slow replica, repeat 4.

## Overload

Finished 2026-12-31T03:46:18+00:00, revision 239ee7a, in Kubernetes (kind), 20 CPUs, load average 9.9 before and 35.4 after. `pricing` could serve 192 of the 385 requests per second that normal traffic needs. Columns with a share show how many requests of that kind succeeded.

| Scenario | Mode | Pages served | Critical | Normal | Sheddable | Tenant 0 | Other tenants | p99 of served pages |
|---|---|---|---|---|---|---|---|---|
| capacity loss | resilient | 483 per s | 98% | 38% | 100% | 71% | 69% | 124 ms |
| capacity loss | baseline | 330 per s | 5% | 4% | 100% | 47% | 47% | 320 ms |
| capacity loss | baseline, short queue | 499 per s | 47% | 47% | 100% | 72% | 71% | 207 ms |
| capacity loss and noisy tenant | resilient | 614 per s | 94% | 25% | 100% | 57% | 66% | 126 ms |
| capacity loss and noisy tenant | baseline | 454 per s | 3% | 2% | 100% | 46% | 46% | 230 ms |
| capacity loss and noisy tenant | baseline, short queue | 627 per s | 33% | 34% | 100% | 64% | 64% | 205 ms |

Other work on the machine disturbed these blocks, so all their modes were discarded and run again: capacity loss and noisy tenant, repeat 3.
