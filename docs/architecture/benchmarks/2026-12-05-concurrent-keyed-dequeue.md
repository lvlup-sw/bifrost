# Concurrent keyed dequeue prototype

The opt-in in-memory path reserves the tenant and key turn, execution slot and dependency permit together. A worker then calls Bifrost’s concurrent priority queue (CPQ) outside the pool lock. It briefly reacquires the lock to claim the live ticket before invoking the handler. Cancellation can win until that claim. Jobs sharing a fairness key and dependency share a CPQ. For mixed dependencies, the key chooses an available lane by its best live rank before reserving its permit. With several workers, the order in which handlers enter can differ from the order of their reservations.

## Throughput and dispatch latency

Rates are dispatches/s. Latency runs from release of the preloaded burst to handler entry. The p95 column gives exact then prototype latency in microseconds. The percentage is the median within-process throughput change against exact. The final column counts processes where the prototype delivered higher median throughput than exact.

| Burst size | Workers | Keys | Exact | Existing relaxed | CPQ prototype | Paired change vs exact | p95 µs, exact / prototype | Faster processes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 64 | 4 | 1 | 559,475 | 576,242 | 534,263 | -12.0% | 97 / 105 | 2/5 |
| 64 | 4 | 8 | 616,607 | 482,756 | 492,545 | -23.0% | 95 / 124 | 1/5 |
| 64 | 16 | 1 | 519,281 | 428,290 | 309,537 | -35.4% | 122 / 182 | 0/5 |
| 64 | 16 | 8 | 612,669 | 372,985 | 303,370 | -38.9% | 103 / 180 | 0/5 |
| 1,024 | 4 | 1 | 514,076 | 467,705 | 563,079 | -3.6% | 2,012 / 1,928 | 2/5 |
| 1,024 | 4 | 8 | 615,932 | 462,416 | 501,595 | -7.7% | 1,678 / 1,937 | 1/5 |
| 1,024 | 16 | 1 | 428,274 | 370,524 | 419,917 | +5.9% | 2,403 / 2,318 | 4/5 |
| 1,024 | 16 | 8 | 504,133 | 397,394 | 403,567 | -11.0% | 1,956 / 2,552 | 2/5 |

Only the 1,024-job, 16-worker, one-key case showed a positive median paired change against exact. It won in four of five processes. The shallow eight-key case with 16 workers lost in all five. The prototype still serializes turn reservation, ticket claim, and slot release. These end-to-end timings do not isolate how much time each costs.

## Workload and reproduction

Five fresh .NET 10.0.15 processes ran sequentially on a local i9-13900K with `DOTNET_PROCESSOR_COUNT=16`. Each process discarded one warm-up round and measured 12 rounds, rotating policy order and varying worker and key order. Each condition contributed 2,048 jobs per round. Each burst used one tenant, either one hot key or eight equally busy keys, and the same 25% interactive mix. Relaxed policies used 16 stripes. Pool, tenant and key concurrency limits matched the worker count. The handler returned immediately. Setup and enqueue were outside the timer. Throughput divides the job count by the sum of burst times through their last handler entry. The summary takes the median of round measurements per process, then the median across the five processes. This measures draining a ready backlog on one host.

```sh
export DOTNET_PROCESSOR_COUNT=16
dotnet build -c Release tests/Bifrost.Durable.Tests
for process in 1 2 3 4 5; do
  BIFROST_KEYED_BENCHMARK_CSV="keyed-dequeue-$process.csv" \
    dotnet tests/Bifrost.Durable.Tests/bin/Release/net10.0/Strategos.Durable.Tests.dll \
    --treenode-filter '/*/*/KeyedDispatchBenchmark/MeasureConcurrentKeyedDispatch'
done
```

[Per-round data with p50 and p95](2026-12-05-concurrent-keyed-dequeue.csv) · [Queue-only contention control](2026-12-05-keyed-dispatch-investigation.md)
