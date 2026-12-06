# Cancellation and fair-turn handoff at 4 and 16 workers

The combined prototype completed the shared-token, non-keyed drain in 45.0 ms with four workers and 38.6 ms with sixteen. With eight competing keys, relaxed ranking drained the backlog faster than exact in all five processes at both worker counts. The opt-in switch remains `LocalPoolLimits.UseConcurrentKeyedDequeue`. The public options, handler signature and individual ticket result types retain their existing contracts.

Follow-up runs isolated the cost of the shared-caller drain and measured submission separately from handler execution. [16-worker drain profile](2026-12-05-cancellation-drain-profile.md) · [Eight-key admission results](2026-12-05-eight-key-admission.md)

## Non-keyed relaxed priority

Each trial started with 65,536 immediate jobs and one caller waiting on all the individual tickets. The throughput columns report millions of jobs or bare queue removals per second. The relative column gives the median of the five ratios calculated inside each benchmark process. Dividing the separately aggregated throughput columns can give a different percentage.

| Workers | Before sharding, shared caller M/s | Combined, shared caller M/s | Combined bare CPQ M/s | Paired share of bare | Shared caller drain | First admission through receipt |
|---|---:|---:|---:|---:|---:|---:|
| 4 | 1.228 | 1.455 | 21.794 | 7.25% | 45.05 ms | 122.78 ms |
| 16 | 1.000 | 1.696 | 47.746 | 3.73% | 38.65 ms | 115.17 ms |

The isolated cancellation change improved shared-token drain throughput by 1.18× at four workers and 1.79× at sixteen, in five alternating baseline/candidate process pairs. The combined build also ran with separate caller tokens and with only pool shutdown. Those two controls reached 1.56M and 2.46M tickets/s at four workers, then 1.87M and 2.57M at sixteen. Bare CPQ still scales faster. The 70% objective remains open at both worker counts. [All cancellation and bare queue trials](allocator-handoff-cancellation.csv)

The pool spreads repeated caller registrations across 16 internal slots. Unique caller tokens can register directly. A persistent worker registers for pool shutdown once and passes it to each attempt’s linked cancellation source. The original caller and shutdown tokens still decide terminal cancellation. Each cancelable handler owns its own linked signal. Eviction and idle cleanup release the registrations without waiting under the pool gate.

## Eight competing keys

| Workers | Earlier relaxed M/s | Combined exact M/s | Combined relaxed M/s | Paired relaxed/exact | p95 handler entry, exact / relaxed | Admission through receipt, exact / relaxed |
|---|---:|---:|---:|---:|---:|---:|
| 4 | 0.492 | 0.565 | 0.634 | 1.10× | 112 / 100 ms | 193 / 208 ms |
| 16 | 0.464 | 0.495 | 0.566 | 1.14× | 125 / 107 ms | 211 / 218 ms |

The combined candidate improved release-to-receipt throughput and backlog latency. The cost of admitting the whole burst still gave exact priority a shorter admission-through-receipt time at both worker counts. The 16-worker backlog drain was also slower than the 4-worker drain for both keyed policies. [All keyed trials](allocator-handoff-eight-key.csv)

Previously, each ticket required the scheduler to reserve its fair turn, post a new ThreadPool work item, then reacquire the pool gate to claim the ticket. The handoff gives the already-selected next reservation to the worker finishing its current turn. Each competing turn still uses the ordinary rotation, reserves capacity, and pops the CPQ outside the gate. Observation, history and shared dependency permits keep their existing path.

In the diagnostic 16-worker drain, the original relaxed path spent 1,155 aggregate worker-ms waiting to claim, 1,155 waiting to release and rotate, and 22 inside CPQ dequeue. With the direct handoff, those medians fell to 909, 843 and 20 worker-ms. The number of ThreadPool posts dropped from 65,536 to 16, with about 131,074 pool gate entries in both cases. At four workers, posts fell to four. These probe timings cover simultaneous workers and cannot be added to obtain the caller’s elapsed time. [Gate census](allocator-handoff-gate-census.csv)

## Verification and reproduction

All 936 core tests and 134 service tests passed in Release. Tests cover cancellation racing claim and shutdown, original cancellation-token identity, mixed callers, key and tenant caps, ordered rotation across two tenants and eight keys, cap reduction with a cold tenant, and sharing a cap-one dependency across pools. A separate diagnostic build counted attempted terminal publications on each ticket. Across 122 test executions and 29,580 accepted tickets, it recorded 4,888 successes, 24,692 cancellations and zero duplicate terminal publications. All 1,391 shared caller relays retired. The timed executables omit that probe. [Race census by run](allocator-handoff-races.csv)

The i9-13900K used SDK 10.0.404, runtime 10.0.15, OS-managed CPU placement, workstation GC and 16 reported runtime processors. Each process ran two warmup rounds followed by five scored rounds, in randomized case order. All five combined process blocks used a depth of 65,536, 256 CPQ stripes, one tenant and immediate typed handlers. Public timers end when the caller receives all results. Bare CPQ starts prepared dequeue threads together and ends at their last pop. Each public trial checks the result of every ticket. The keyed latency clock samples one admission group in 64 from pool release to handler entry. All variants use normal GC.

From the repository root, build the two drivers once and run each block in a fresh process. Each cancellation driver invocation prints CSV to standard output. The eight-key driver writes to the supplied file.

```bash
export DOTNET_PROCESSOR_COUNT=16
dotnet build scripts/benchmarks/CancellationDrain -c Release
dotnet build scripts/benchmarks/EightKeyDrain -c Release
for block in 1 2 3 4 5; do
  dotnet scripts/benchmarks/CancellationDrain/bin/Release/net10.0/CancellationDrain.dll "$block" 7 combined > "cancel-$block.csv"
  dotnet scripts/benchmarks/EightKeyDrain/bin/Release/net10.0/EightKeyDrain.dll "$block" "eight-$block.csv"
done
```

PostgreSQL uses a transaction and a fenced lease to own each dispatch. The separate assessment identifies one durable turn marker per key and a direct wakeup for the winning reservation as the next two experiments. [PostgreSQL allocator assessment](2026-12-05-postgresql-allocator-turns.md)
