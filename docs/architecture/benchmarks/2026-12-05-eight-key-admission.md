# Eight-key admission and drain

The i9-13900K ran the public dispatcher with 65,536 immediate integer results, eight equally busy keys, a shared cancellable caller, a 256-stripe relaxed queue per key and normal workstation GC. The dispatcher paused while one thread submitted the requests, then released four or sixteen workers. The driver checked every individual result.

A follow-up measured the short-lived keys after the dispatcher began allocating physical stripes on first use. [Dispatch allocation measurements](2026-12-06-dispatch-allocations.md)

| Build | Workers | Policy | Submit | Join setup | Drain | First submission to all results | Handler entry p95 | Submit allocation |
|---|---:|---|---:|---:|---:|---:|---:|---:|
| Previous | 4 | Exact | 80.9 ms | 0.9 ms | 125.6 ms | 206.9 ms | 121.1 ms | 41.4 MB |
| Previous | 4 | Relaxed | 102.7 ms | 1.0 ms | 113.6 ms | 212.5 ms | 108.8 ms | 58.6 MB |
| Candidate | 4 | Exact | 70.3 ms | 1.0 ms | 119.2 ms | 187.1 ms | 114.5 ms | 37.2 MB |
| Candidate | 4 | Relaxed | 70.1 ms | 1.0 ms | 88.5 ms | 150.2 ms | 85.2 ms | 38.5 MB |
| Previous | 16 | Exact | 76.3 ms | 0.9 ms | 138.0 ms | 207.0 ms | 131.7 ms | 41.4 MB |
| Previous | 16 | Relaxed | 111.3 ms | 1.0 ms | 126.1 ms | 232.7 ms | 120.2 ms | 58.6 MB |
| Candidate | 16 | Exact | 68.5 ms | 0.9 ms | 140.4 ms | 200.3 ms | 135.5 ms | 37.2 MB |
| Candidate | 16 | Relaxed | 73.9 ms | 1.0 ms | 97.9 ms | 169.0 ms | 93.4 ms | 38.5 MB |

Candidate relaxed versus candidate exact in paired process blocks. A ratio below 1 means relaxed took less time.

| Workers | Submit ratio (range) | Total ratio (range) |
|---:|---:|---:|
| 4 | 0.921 (0.828–1.100) | 0.806 (0.772–0.840) |
| 16 | 1.079 (0.669–1.295) | 0.851 (0.764–0.985) |

The submit interval ends with the last accepted ticket. Attaching `Task.WhenAll` to the tickets has a separate interval. Drain begins when the pool target changes and ends when all individual results arrive. Total extends from first submission to receipt. Allocation numbers cover the submitting thread. Workers start after submission, so differences between the four- and sixteen-worker submit samples include run order and GC timing. Each cell is a median of five process medians. Every process discarded two warmup rounds, measured five rounds and varied the cell order. Processes ran serially, alternating the baseline and candidate within blocks. [Raw rounds, including warmups](eight-key-admission.csv)

## What changed

The previous relaxed queue placed every ticket in a concurrent dictionary and in the striped heap. The candidate keeps a compact array of live tickets per dependency lane. Each heap entry has a slot and the original rank. The worker checks its unique admission sequence before clearing the slot, so a cancelled heap entry cannot claim the next occupant. Pool admission still serializes slot assignment. The existing worker grant protocol closes concurrent claims before resizing the array. Each queue retains the same configured stripe count and ranking.

Repeated caller tokens already shared up to sixteen cancellation relays. Each relay now tracks its queued attempts on a list protected by that relay’s lock. A claim detaches its ticket. Cancellation detaches each pending ticket before entering the pool gate, then forwards the signal to running handlers. A private token registers directly with the ticket as callback state. This preserves independent results and the original caller token on cancellation. In an allocation ablation, replacing the concurrent dictionary alone took relaxed submission from 58.6 MB to 48.4 MB. The candidate also changed queued-caller registration and took it to 38.5 MB.

## Shallow keys

The shallow control distributed 512 tickets across 128 short-lived keys. Each relaxed key constructed a full 256-stripe CPQ, including its padded stripe headers and inline buffers. The candidate still allocated roughly 58.5 MB for this burst. Exact allocated about 0.33 MB. Lowering the total number of live tickets leaves the configured number of stripes per key unchanged.

| Workers | Previous relaxed submit | Candidate relaxed submit | Candidate exact submit | Previous relaxed total | Candidate relaxed total | Candidate exact total |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 25.24 ms | 26.45 ms | 2.18 ms | 27.03 ms | 27.98 ms | 3.28 ms |
| 16 | 31.36 ms | 21.42 ms | 0.60 ms | 35.41 ms | 23.58 ms | 2.65 ms |

## Verification

The complete service suite passed all 135 tests. One test keeps an old interactive-priority heap entry after cancellation, fills its slot with a later ticket and checks exact order with one stripe. Removing only the sequence check failed that test. A separate instrumented build failed on any second terminal publication or a relay disposed with pending tickets. In ten fresh processes it ran 90 race and slot-reuse cases, recorded 3,190 successes and 20,580 cancellations for all 23,770 admissions, and retired all 1,150 relays.

Reproduce from the repository root using SDK 10.0.404 and runtime 10.0.15. Use the same driver on baseline `545e24ff` and integrated candidate `513b11ab03edbafbdba2f928454252a7d9579b9f`. Run blocks 1 through 5 separately. The shallow case takes the optional final argument `shallow`.

```sh
dotnet build scripts/benchmarks/EightKeyDrain -c Release
DOTNET_PROCESSOR_COUNT=16 dotnet scripts/benchmarks/EightKeyDrain/bin/Release/net10.0/EightKeyDrain.dll 1 /tmp/eight-key-block-1.csv
```

## Producer-only controls

Submission used a single thread and a paused pool in each condition. A fresh process measured one policy and worker count. Before each timed submission, the driver compacted the managed heap, waited for finalizers and collected again. Workstation GC then ran normally during submission. The benchmark checked every receipt after releasing the target. GC pause and allocation samples cover submission. On Linux, the driver sampled the submitting thread’s scheduled CPU time using `/proc/thread-self/schedstat`. The fixed-core controls pinned each process to logical CPU 8 on the i9. Their drain timings include that affinity and serve only to validate results. [All producer rounds](eight-key-producer-controls.csv)

| Runtime and warmup | Workers | Exact wall ms | Relaxed wall ms | Paired relaxed/exact wall ratio (range) | Paired producer CPU ratio (range) |
|---|---:|---:|---:|---:|---:|
| OS placement, two warmups | 4 | 69.9 | 87.6 | 1.271 (0.719–2.322) | — |
| OS placement, two warmups | 16 | 80.3 | 42.9 | 0.962 (0.392–1.008) | — |
| One P-core, two warmups | 4 | 115.2 | 105.8 | 0.966 (0.724–1.182) | 0.991 (0.666–1.244) |
| One P-core, two warmups | 16 | 121.9 | 114.1 | 0.822 (0.627–1.080) | 0.868 (0.709–0.966) |
| One P-core, twelve warmups | 4 | 37.3 | 37.3 | 1.000 (0.933–1.026) | 0.981 (0.951–1.027) |
| One P-core, twelve warmups | 16 | 39.7 | 37.0 | 0.912 (0.749–1.012) | 0.960 (0.920–0.994) |
| One P-core, fully optimized JIT | 4 | 47.9 | 44.3 | 0.927 (0.909–1.001) | 0.934 (0.909–0.994) |
| One P-core, fully optimized JIT | 16 | 48.8 | 44.6 | 0.923 (0.895–0.978) | 0.939 (0.892–0.977) |

The short mixed run’s sixteen-worker submission penalty did not repeat across the controlled measurements. With the pool paused, configured workers have no work during submission. The short tiered-JIT samples were sensitive to process warmup and scheduling. The fully optimized JIT control used `DOTNET_TieredCompilation=0` and two warmups, with GC enabled. The twelve-warmup control used the default tiered JIT.

- At 4 workers, previous relaxed had 12.9 ms of median GC pauses during submission, candidate relaxed 3.3 ms, and candidate exact 4.1 ms.
- At 16 workers, previous relaxed had 12.7 ms of median GC pauses during submission, candidate relaxed 3.3 ms, and candidate exact 4.2 ms.

Across both fixed-core worker settings the previous relaxed build typically collected generation 0 twice and generation 1 once during submission. Candidate relaxed and candidate exact typically collected generation 0 once. The samples recorded no generation 2 collections in those median cells.

We also tested two additional changes. Waiting for a slot collision before growing the live array saved roughly another 1 MB per burst. Packing the rank into a signed 128-bit integer preserved its lexicographic order and used the queue’s single-pass numeric heap operations. We measured the packed-rank experiment in three fixed-core, fully optimized JIT process pairs at sixteen workers.

| Experiment | Workers | Submit wall ratio vs qualified relaxed (range) | Producer CPU ratio vs qualified relaxed (range) |
|---|---:|---:|---:|
| Later slot-array growth | 4 | 1.003 (0.974–1.014) | 1.003 (0.967–1.012) |
| Later slot-array growth | 16 | 1.001 (0.987–1.018) | 1.001 (0.982–1.014) |
| Packed rank | 16 | 1.153 (1.150–1.160) | 1.154 (1.134–1.161) |

We retained the qualified array and rank representation. Later growth saved allocation while its paired submission times varied around parity. Packed rank cost extra producer CPU in all three pairs.

Use the normal end-to-end test for consumer throughput. To reproduce a producer control, run one fresh process per policy and block. Add `DOTNET_TieredCompilation=0` only for the optimized JIT control. Use `producer` in place of `warm-producer` for the shorter warmup.

```sh
DOTNET_PROCESSOR_COUNT=16 taskset -c 8 dotnet scripts/benchmarks/EightKeyDrain/bin/Release/net10.0/EightKeyDrain.dll 1 /tmp/eight-key-producer.csv warm-producer 16 RelaxedConcurrent
```
