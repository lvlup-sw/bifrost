# Persistent workers and atomic ticket claims

The hot-key prototype passes the pool-lock exclusion test. It falls short of the CPQ scaling target on the i9. In the 65,536-job hot-key case, four workers dispatched 1.07 million jobs/s, about twice the previous implementation’s rate. Sixteen workers dispatched 0.51 million jobs/s. Bare CPQ gained 2.02× over the same worker increase, while the dispatcher ran at 0.48× its four-worker rate. That retains about 24% of the bare scaling factor. At sixteen workers the dispatcher delivered about 1.1% of the absolute bare dequeue rate. The option remains experimental and defaults to false.

## Lock and behavior checks

The exclusion test pauses the first wave of handlers, acquires the exact lock supplied to the pool on another thread, and resumes the workers. All 512 handlers must finish their handler bodies before the test releases the lock. This directly verifies zero pool-lock acquisitions between successive hot-key jobs. Initial reservations and final slot returns use the gate. The test passed at 1, 4 and 16 workers, including ten repeat runs. The parent dispatcher failed the same exclusion assertion at all three worker counts.

A single atomic removal from the live-ticket table owns the claim. While the pool gate is closed to new claims, the control path waits for in-progress claims to finish, reconciles pending counts, and changes eligibility or grants. Handler code executes outside that interval. The fast path still pays for atomic grant accounting, the live-ticket table, CPQ synchronization, telemetry and handler setup. These measurements do not apportion the remaining time among them.

Tests cover a cold key joining a running hot stream, reducing the concurrency target to zero, waiting for pending capacity, cancellation racing shutdown, and handoff of a shared dependency permit. Pools with history, observation or dependencies keep their original per-job arbitration. Competing keys and tenants retain strict turn selection.

## Dispatch measurements

Entries show four → sixteen workers in millions of jobs or successful queue removals per second. Each rate is the median of three process medians, each based on five scored rounds after warmup. The scaling columns take the within-process ratio before aggregating, so dividing the two displayed rates can differ. Latency is p95 from burst release to handler entry in milliseconds. The parent is the uninstrumented 27fb3737 dispatcher using the same workload driver. Its experimental API required an explicit fairness key.

| Burst | Route | Parent relaxed | Exact | Persistent relaxed | Relaxed scaling | Bare CPQ | Bare scaling | Relaxed p95 ms |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 64 | Unkeyed | — | 0.93 → 1.10 | 0.92 → 0.46 | 0.50× | 9.88 → 7.43 | 0.75× | 0.069 → 0.096 |
| 64 | One key | 0.90 → 0.67 | 1.08 → 1.07 | 0.98 → 0.49 | 0.51× | 10.33 → 8.29 | 0.80× | 0.067 → 0.100 |
| 64 | Eight keys | 0.89 → 0.63 | 0.99 → 0.84 | 0.75 → 0.51 | 0.68× | 12.50 → 8.79 | 0.67× | 0.082 → 0.105 |
| 1024 | Unkeyed | — | 0.95 → 0.82 | 1.29 → 0.59 | 0.44× | 16.09 → 18.17 | 1.11× | 0.805 → 2.020 |
| 1024 | One key | 0.90 → 0.92 | 0.92 → 0.76 | 1.42 → 0.70 | 0.43× | 16.65 → 18.47 | 1.21× | 0.759 → 1.367 |
| 1024 | Eight keys | 0.90 → 0.73 | 0.87 → 0.79 | 0.73 → 0.65 | 0.86× | 39.16 → 36.44 | 0.96× | 1.326 → 1.449 |
| 65536 | Unkeyed | — | 0.53 → 0.48 | 1.13 → 0.49 | 0.43× | 21.91 → 44.11 | 1.97× | 55.596 → 129.851 |
| 65536 | One key | 0.51 → 0.46 | 0.52 → 0.50 | 1.07 → 0.51 | 0.48× | 23.86 → 47.78 | 2.02× | 59.805 → 121.981 |
| 65536 | Eight keys | 0.46 → 0.44 | 0.51 → 0.44 | 0.46 → 0.40 | 0.93× | 56.76 → 79.07 | 1.37× | 136.685 → 159.733 |

The i9-13900K ran Fedora 45, SDK 10.0.404, runtime 10.0.15, with CPU affinity 0–31 and `DOTNET_PROCESSOR_COUNT=16`. Each burst preloaded one tenant with an immediate handler and released a paused pool. Depths 64 and 1,024 used 16 stripes per key. Depth 65,536 used 256. The bare control used the same rank type and key/stripe counts with static per-worker removals. Admission was outside each timer. No spill to a database, dependency contention, or concurrent producers were included. Each process rotated policy order and alternated worker and key order. Parent and final candidate samples came from separate processes. The parent also ran interleaved with an earlier build of the prototype during development. [All measured rounds](persistent-workers-dispatch.csv)

To repeat the dispatch comparison, build in Release and run each filter in three fresh processes with a different CSV file for each invocation. A key count of zero in the CSV denotes the unkeyed route.

```bash
dotnet build tests/Bifrost.Durable.Tests -c Release
for run in 1 2 3; do
  for test in MeasureWorkerReuseScaling MeasureUnkeyedWorkerReuseScaling; do
    DOTNET_PROCESSOR_COUNT=16 BIFROST_KEYED_BENCHMARK_CSV="/tmp/$test-$run.csv" \
      dotnet tests/Bifrost.Durable.Tests/bin/Release/net10.0/Strategos.Durable.Tests.dll \
      --treenode-filter "/*/*/KeyedDispatchBenchmark/$test"
  done
done
```

## June queue qualification

The archived 64-thread Xeon gained 2.91× at 4→16 threads in uniform mixed operations and 2.94× on million-item drains. The local pass compares June commit `d34535187b6724e851e5e4fee8bf48305b989f5f` and the unified CPQ on the **same i9**. It compiles the June relaxed adapter and harness against each queue, uses 256 stripes, stickiness one, no buffering, and uses dedicated worker threads. The three-second mixed windows start with 100,000 items. Drain counts one million successful pops. This comparison holds the primitive workload fixed. It is independent of the dispatcher measurements. [June Xeon data](https://github.com/lvlup-sw/bifrost-legacy/blob/d34535187b6724e851e5e4fee8bf48305b989f5f/docs/benchmarks/data/azure-d64sv6-2026-06-13/throughput.csv)

The strict qualification compares the median of three paired current/June rate ratios with 1.0 in each workload and worker count. A single below-target cell keeps the overall check open. A small miss can be measurement noise. The raw paired runs show the direction and variation.

| Workload | 4 threads | 16 threads | 32 threads |
|---|---:|---:|---:|
| Uniform mixed | 1.024× | 0.984× | 1.043× |
| Million-item drain | 0.938× | 1.024× | 1.078× |
| Narrow priority range | 0.953× | 0.982× | 1.002× |
| Split producers/consumers | 0.966× | 0.999× | 1.0001× |

Six of twelve cells met June in this sweep. Four-thread narrow-range throughput was below June in each pair. The sixteen-thread drain spanned 0.75×–2.26× across pairs. A second three-pair sweep through the checked-in script also missed six of twelve cells. Three medians fell below June in both sweeps: narrow priorities at 4 threads (0.953×, 0.998×) and 16 threads (0.982×, 0.967×), and split producers/consumers at 16 threads (0.999×, 0.989×). All three drain medians exceeded June in the second sweep. Neither sweep qualifies the queue across all measured cells. [Confirmation rounds](persistent-workers-june-repeat.csv)

The checked-in program reports failure when any paired median misses June. Run it against a legacy checkout with the June commit to repeat the measurements, or use `--check` to evaluate an existing file. This evidence covers local throughput at 4/16/32 threads. Hardware-specific 64-thread Xeon behavior and the historical allocation, latency and stickiness sweeps remain separate. [Local queue rounds](persistent-workers-june-control.csv)

```bash
python3 scripts/benchmarks/compare-june-cpq.py /tmp/june-comparison.csv --legacy /path/to/bifrost-legacy
python3 scripts/benchmarks/compare-june-cpq.py docs/architecture/benchmarks/persistent-workers-june-control.csv --check
```
