# Keyed dispatch under a 64-job burst

Exact ranking had higher median throughput and lower p95 dispatch latency in all four cases. In memory, the largest relative cost of sampling appeared with eight keys sharing the backlog. On PostgreSQL, both policies needed multiple admission attempts per grant. Relaxed ranking needed more attempts in both key distributions.

| Backend | Keys | Ranking | Dispatches/s | p50 | p95 | Attempts/dispatch |
| --- | ---: | --- | ---: | ---: | ---: | ---: |
| In memory | 1 | Exact | 788,624 | 44.5 µs | 81.1 µs | 1.00 |
| In memory | 1 | Relaxed | 685,386 | 49.5 µs | 97.4 µs | 1.00 |
| In memory | 8 | Exact | 857,421 | 40.8 µs | 73.1 µs | 1.00 |
| In memory | 8 | Relaxed | 573,765 | 50.7 µs | 103.7 µs | 1.00 |
| PostgreSQL | 1 | Exact | 11.71 | 3.42 s | 5.42 s | 11.59 |
| PostgreSQL | 1 | Relaxed | 8.61 | 5.45 s | 7.38 s | 17.34 |
| PostgreSQL | 8 | Exact | 10.82 | 4.59 s | 5.87 s | 12.70 |
| PostgreSQL | 8 | Relaxed | 9.40 | 5.01 s | 6.77 s | 16.02 |

| Backend | Keys | Throughput change with relaxed | p95 change with relaxed | Rounds with higher exact throughput |
| --- | ---: | ---: | ---: | ---: |
| In memory | 1 | -13.1% | +20.2% | 6/8 |
| In memory | 8 | -33.1% | +41.8% | 8/8 |
| PostgreSQL | 1 | -26.5% | +36.1% | 8/8 |
| PostgreSQL | 8 | -13.2% | +15.4% | 6/8 |

Exact ranking in memory reads the minimum of an ordered queue. Relaxed ranking probes stripe heads under the same pool lock. With eight keys, each key starts with eight jobs spread over 16 possible stripes. On PostgreSQL, exact selection asks for one candidate, while relaxed selection reads candidates to assemble stripe heads. Both hold the pool lock during selection. The attempt counts include failed admission polls. The benchmark measures their combined effect on dispatch and does not attribute time to individual operations.

[Per-round measurements](2026-12-05-keyed-dispatch.csv) · [Benchmark harness](../../../tests/Bifrost.Durable.Tests/KeyedDispatchBenchmark.cs)

The follow-up compares the underlying queue implementations directly and reruns dispatch after selector changes. [Contention control and dispatcher rerun](2026-12-05-keyed-dispatch-investigation.md)

## Method

The opt-in benchmark drains a preloaded burst of 64 jobs from one tenant. Each burst uses either one hot key or eight keys with eight jobs each. One in four jobs is interactive, with a one-minute priority credit. The pool, tenant, and per-key concurrency limits are all four. Both policies see the same input order. Relaxed ranking uses 16 stripes. Handlers do no business work.

The clock starts when all reservations are ready. In memory it stops for each job at handler entry. In PostgreSQL it stops when the client observes the committed allocation receipt. Throughput divides dispatches by time through the last dispatch. Setup, enqueue, and final teardown are outside the timer. Earlier workers’ scheduling, polling, and completion costs are inside it.

Four PostgreSQL clients each cycle through their assigned reservations, immediately requeuing a candidate when it returns `Full`. A successful client claims and completes its job before polling again. This exercises the workflow allocator under contention. Poll order, network distance, and retry delays affect absolute rates. An in-memory dispatch and a committed database grant have different costs.

The first round warms all four cases on each backend. Eight measured rounds alternate which policy runs first and counterbalance key-count order. Each case in each round drains 32 bursts in memory or one burst in PostgreSQL. The table uses the median of eight round values, including the median of each round’s job-level p95. Percent changes compare those medians. Each backend ran on the same local Intel Core i9-13900K with .NET 10.0.15 and `DOTNET_PROCESSOR_COUNT=4`. PostgreSQL 16.16 ran in Podman with fsync and synchronous commit enabled. Trials shared one database and used distinct physical pools.

## Reproduce

Use an empty disposable PostgreSQL database with permission to initialize the allocator schema. Run the benchmark on its own. The CSV contains one row per measured condition and round.

```sh
export STRATEGOS_ALLOCATION_TEST_CONN='Host=localhost;Database=keybench;Username=postgres;Password=...'
export BIFROST_KEYED_BENCHMARK_CSV="$PWD/keyed-dispatch.csv"
export DOTNET_PROCESSOR_COUNT=4
dotnet run -c Release --project tests/Bifrost.Durable.Tests -- \
  --treenode-filter '/*/*/KeyedDispatchBenchmark/MeasureKeyedDispatch'
```

The measured runtime revision was `26df4f41180d84bc795dc642a8ab0a019f0c8ad6`. The submitted harness is at `8b4c8128ff0fde53309e010d6d49408f0636ceb8`. The concurrent merge from main changed CI and other tests. A Git comparison confirmed identical runtime, benchmark, and build inputs for these measurements.
