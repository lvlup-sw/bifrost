# Eight-key admission and drain

The i9-13900K ran the public dispatcher with 65,536 immediate integer results, eight equally busy keys, a shared cancellable caller, a 256-stripe relaxed queue per key and normal workstation GC. The dispatcher paused while one thread submitted the requests, then released four or sixteen workers. The driver checked every individual result.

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
