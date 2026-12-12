# Local Order Orchestrator Benchmark Report

**Run date (UTC):** 2026-12-12T04:04:08.402516+00:00

## Test environment
- OS: Windows-10-10.0.26300-SP0
- CPU: AMD Ryzen 7 7435HS
- Cores / logical processors: 8 / 16
- RAM: 15.82 GB
- GPU: NVIDIA GeForce RTX 4050 Laptop GPU
- Python: 3.11.9
- Database: 13 MB

## Automated tests
- Pytest exit code: 0
- Result: `..............                                                           [100%]
14 passed in 0.61s`

## Baseline sustained-arrival tests

The load generator schedules order-creation requests at a fixed target arrival rate. It does not wait for one order to finish before submitting the next. Completion is checked directly in PostgreSQL; latency is calculated from the database `created_at` and terminal `updated_at` timestamps.

| Run | Target arrival | Submitted | Fulfilled | Success | Full batch duration | Fulfilled/min incl. drain | Mean DB latency | P95 DB latency | P99 DB latency |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| sustained_5_rps | 5.0/s | 300 | 300 | 100.0% | 61.9s | 290.9 | 2.055s | 2.553s | 2.74s |
| sustained_8_rps_trial_1 | 8.0/s | 480 | 480 | 100.0% | 62.0s | 464.7 | 2.354s | 2.888s | 3.048s |
| sustained_8_rps_trial_2 | 8.0/s | 480 | 480 | 100.0% | 62.5s | 460.9 | 2.408s | 2.918s | 3.224s |

## Controlled failure-injection test

- Orders submitted: 100
- Terminal status counts: `{"fulfilled": 100}`
- Orders with at least one retry scheduled: 44
- Fulfilled after retry was scheduled: 44
- Retry recovery rate among retry-affected orders: 100.0%
- DLQ orders: 0
- Carrier allocation states: `[{"count": 100, "status": "fulfilled"}]`
- Shipment states: `[{"count": 100, "status": "fulfilled"}]`
- Reserved inventory after drain: 0
- Injected failure rates: 20% independently configured for inventory reservation, carrier allocation and shipping, with the configured retry limit and backoff from `.env`.

## Measurement notes and limitations

- These are local prototype measurements on the machine described above, not production capacity claims.
- Baseline runs use zero configured failure-injection rates. The failure campaign is reported separately and must not be mixed with baseline throughput.
- Throughput is calculated as fulfilled orders divided by full elapsed time from the first scheduled request until the batch drains, including the drain period.
- Latency uses PostgreSQL order creation and final state-transition timestamps, not client polling detection time.
- A short local benchmark is not a substitute for multi-hour soak tests, multi-node deployment tests, or independently repeated runs on production-like infrastructure.
- Docker resource snapshots are included in the JSON artifact.

**Artifacts:** `benchmark-results/final_benchmark_20261212T040408Z.json` and `benchmark-results/final_benchmark_20261212T040408Z.md`
