# What remains in the 16-worker relaxed-priority drain

At #351 revision `545e24ff`, one repeat of the published shared-caller test took **38.646 ms** from pool release until the caller received all 65,536 integer results. The runtime reported **26.443 ms of GC pause** and **21,254,152 bytes of allocation** during that interval. This was block 4, round 5, the closest scored repeat to the earlier 38.645 ms result. The original trial did not record pause duration. All times here describe one hot in-memory lane, immediate handlers and normal workstation GC unless an experiment explicitly moved collection outside the drain. [Public benchmark trials](cancellation-drain-profile/public-baseline.csv)

A follow-up measured the handler context and cancellation costs after the dispatcher began skipping unobserved histogram tags. [Dispatch allocation measurements](2026-12-06-dispatch-allocations.md)

## Worker time

A separate accounting build used per-thread Linux CPU clocks and scheduler counters at every persistent worker's entry and exit. Across five processes, workers spent **33.8% of their lifetimes on CPU**, **0.3% ready and waiting for a CPU**, and **65.8% off CPU for other reasons**. The last category includes runtime pauses and contention. In the accounting trial nearest 38.645 ms, all 16 workers finished by caller receipt at 40.364 ms. Of the 645.82 available worker-ms, 143.76 ran on CPU, 0.09 waited runnable, 409.62 were otherwise off CPU and 92.35 elapsed before worker entry or after return. These sixteen timelines overlap. The 26.443 ms above comes from a different run. [Worker windows summarized by trial](cancellation-drain-profile/profile-worker-time.csv)

In a separate EventPipe run we matched stack samples to native thread IDs and worker lifetimes in the five scored shared-token drains. Of 778 matched samples, 248 (31.9%) showed the monitor in the live-ticket dictionary's `TryRemoveInternal`, and 29 (3.7%) showed contention on a .NET cancellation callback list. Safepoint sampling favors threads in certain methods. A sample fraction identifies a site to investigate and cannot be multiplied by caller elapsed time to calculate savings. In a different phase build, workers acquired the pool gate a median of 195 times across the entire backlog, spending 6.03 aggregate worker-ms entering it. [Stack counts](cancellation-drain-profile/profile-stack-census.csv) · [Process measurements](cancellation-drain-profile/profile-processes.csv)

## Where the bytes and time go

We measured one ticket in 64, rotating the admission-sequence residue. One build timed each phase. A separate build read the owning OS thread's managed allocation counter around the same phase. Each column summarizes three fresh processes, 15,360 sampled tickets per shared-caller cell. The worker loop asserted every handler completed synchronously on its original OS thread. The timings include probe overhead, with a 17 ns median empty clock pair.

| Phase | Median allocated on worker | Median elapsed | p95 elapsed |
|---|---:|---:|---:|
| Construct handler context, including a new attempt GUID | 160 B | 604 ns | 940 ns |
| Create per-attempt linked cancellation source | 80 B | 133 ns | 343 ns |
| Record queue wait and handler completion telemetry | 24 B + 24 B | — | — |
| Publish result with `Task.WhenAll` already attached | 32 B | 154 ns | 428 ns |
| Remove queued cancellation callback | 0 B | 84 ns | 234 ns |
| Dispose attempt cancellation source | 0 B | 70 ns | 289 ns |
| Execute the immediate typed handler | 0 B | 32 ns | 77 ns |
| Release the ticket's reference to its caller relay | 0 B | 35 ns | 74 ns |

These worker-side medians account for **320 B** against **325 B per ticket** measured across the process during the detailed timing harness's drain. With a late reader, publication typically allocated 0 B on the worker. Attaching the aggregate also lets continuations run on other threads and creates the final result array. Allocations that built requests, tasks, registrations and queues during admission were outside the measured window, though those objects could still influence GC during the drain. A second EventPipe trace identified handler contexts and linked cancellation sources when the runtime's allocation ticks fired. Bytes between ticks span multiple objects, so the phase counter is the basis for the size estimates. [Phase allocations](cancellation-drain-profile/profile-phase-allocation.csv) · [Phase timings](cancellation-drain-profile/profile-phases.csv) · [Allocation ticks](cancellation-drain-profile/profile-allocation-census.csv)

## Controlled comparisons

The detailed harness attached a separate idle observer so both immediate and late readers had the same finish line. With a shared caller and attached aggregate, its normal-GC medians were **33.68 ms to the caller**, **31.33 ms to pool idle** and **20.99 ms GC pause**. Caller receipt ranged from 23.76 to 38.81 ms across five process medians. Measurements are independent medians.

| Control | Time to pool idle with normal GC | Time to pool idle with collection deferred |
|---|---:|---:|
| Shared caller, aggregate attached | 31.33 ms | 10.26 ms |
| Shared caller, tickets read after idle | 28.48 ms | 9.17 ms |
| No caller token, aggregate attached | 20.52 ms | 9.16 ms |

The deferred-collection control reserved a no-GC region **after admission**. Every scored drain verified zero collections and zero reported pause. The shared-token aggregate still received and checked all tickets. It took **11.77 ms to reach the caller** with the same operations and 324.6 B allocated per job. Its preparation changes heap state and moves GC work outside the window, so this establishes the size of the opportunity on this burst. The matched normal-GC shared-to-no-caller difference to idle was 8.01 ms and improved in five of five blocks. Detaching the aggregate saved 2.85 ms to idle with normal GC, improving in three of five blocks. [Per-process controls](cancellation-drain-profile/profile-processes.csv)

One candidate to test with real consumers is building histogram tags only when a histogram has listeners. The existing path increments counters and formats two enum tags on every successful ticket. In a paired, diagnostic-only build, guarding histogram recording preserved both counter increments. With no listeners, allocation fell from 325 to 277 B/job and all five paired blocks saved 46.5–51.1 B. The paired median improvement to caller receipt was 3.80 ms, spanning a 3.87 ms slowdown to a 16.02 ms improvement. Four of five pairs improved. Before shipping, verify tag values with an active listener and measure the steady-state path as well as this burst. Recheck the live-ticket claim on the actual admission candidate because it changes the measured dictionary path. The per-ticket context carries the attempt identity into user handlers, which can retain that object. Any allocation reduction there must preserve independent immutable identities across jobs and retries.

## After the eight-key admission change

The change at `513b11ab` also replaced the live-ticket dictionary on the non-keyed dispatch path. We built the same public harness against both unchanged product revisions and alternated their execution order across five fresh process pairs. Each process ran the original shuffled 4- and 16-worker mix, two warmups and five scored rounds. Each row reports the median of the process medians for the shared-token workload. The percentage and speedup columns take ratios within each block before computing the median.

| Workers | Drain before / after | First admission through receipt before / after | GC pause before / after | Bytes per drained job before / after | Paired drain speedup | New share of bare CPQ |
|---|---:|---:|---:|---:|---:|---:|
| 4 | 46.15 / 40.38 ms | 124.46 / 92.10 ms | 22.66 / 16.32 ms | 324.13 / 324.37 | 1.143× | 8.20% |
| 16 | 33.25 / 29.15 ms | 111.88 / 81.15 ms | 21.54 / 16.57 ms | 324.62 / 325.25 | 1.212× | 5.21% |

The integrated 16-worker drain improved in all five pairs. The paired median time saved was 6.10 ms, ranging from 1.85 to 10.49 ms. At four workers, four of five pairs improved, with differences from a 1.13 ms slowdown to an 18.69 ms improvement. At both worker counts, every pair reached the caller sooner when measured from first admission. Allocation *during the drain* held near 325 B per shared ticket. The admission changes affect the object graph the collector sees at release. These measurements cannot assign the reduction in GC pause to an individual admission change. [All matched public trials](cancellation-drain-profile/public-integrated-comparison.csv)

A second diagnostic build sampled the same original worker windows, seed and workload on the integrated product. The dictionary-removal monitor appeared in **0 of 697** scoped worker samples, compared with **248 of 778** at the earlier revision. Cancellation registration contention appeared in 22 of 697 after the change and 29 of 778 before. Three integrated samples included the new sharded lock used to unlink a pending caller ticket. Each census covers five traced shared-token drains. The normal-GC table above uses independent processes without the tracing hooks. [Matched stack census](cancellation-drain-profile/integrated-stack-census.csv) · [Recheck script](../../../scripts/benchmarks/profile-cancellation-drain/recheck.sh)

## Reproduction

The i9-13900K ran Linux, SDK 10.0.404 and runtime 10.0.15 with OS-managed placement and 16 reported processors. Each fresh process randomized cases, ran two warmups and scored five rounds. The benchmark preload, ranks, synchronous handler, 256 CPQ stripes and consumer task are the same as in the original publication. The public harness records GC measurements with the optional `--profile-gc` argument. The separate Linux profiling script builds the probes in a disposable checkout of the pinned revision. The per-phase clocks, worker accounting, allocation probes, EventPipe samples and original public timer run in separate builds or processes. [Profiling script](../../../scripts/benchmarks/profile-cancellation-drain/run.sh) · [Public benchmark](../../../scripts/benchmarks/CancellationDrain/Program.cs)

```sh
export DOTNET_PROCESSOR_COUNT=16
dotnet build -c Release scripts/benchmarks/CancellationDrain
dotnet scripts/benchmarks/CancellationDrain/bin/Release/net10.0/CancellationDrain.dll 4 7 repeat --profile-gc
bash scripts/benchmarks/profile-cancellation-drain/run.sh "$(command -v dotnet)" /tmp/bifrost-profile-results
bash scripts/benchmarks/profile-cancellation-drain/recheck.sh "$(command -v dotnet)" /tmp/bifrost-profile-results
```
