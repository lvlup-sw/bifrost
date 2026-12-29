# BoundedCache measurements for #734

Measured [#733 at f71a9740](https://github.com/lvlup-sw/bifrost/pull/733/commits/f71a97402af5977df7b9d778d26f68168862ec95) with BitFaster.Caching 2.6.1. The [probe](../../../../benchmarks/probes/CachePolicy/Program.cs) links the shared constructor and models all 12 call sites. The dictionary and embedding controls reproduce the settings from 848ef6ac. A separate follow-up run measured the new scheduler option below.

**Scope.** These are cache operations with synthetic access patterns. Keys are prebuilt and reused, payloads are shared, and misses exclude I/O, workflow evaluation, serialization and vector computation. The numbers isolate cache overhead. The traces are stress tests, including artificial zone IDs and artifact refills. They do not estimate the production mix. In particular, an evicted in-memory artifact may be gone for good.

## Decisions

- **Server.** Keep a bound on both tables. Together the empty LRUs retained about 196 KiB versus 289 KiB for the prior dictionaries. The scope cache grew from 3,056 to about 100,292 bytes, while started runs fell from 293,309 to about 100,292 bytes. Median construction times were 0.7 to 6.3 µs for scopes and 32.7 to 6.0 µs for runs. The dictionary won on hits. Under a moving set of 131,072 run keys, LRU hit 25.47% versus 16.7% for the old table, which stopped admitting keys after 65,536. The scope dictionary kept growing. Include the cost of the work a miss repeats before trading capacity for faster lookups.
- **Embedding.** Keep LFU and restore thread-pool maintenance. At four workers the old scheduler delivered 16.8 wall ns per hit versus 27.6 foreground. Four-worker fill throughput was close at 293.4 versus 291.4 wall ns/op. Measure queue pressure and tail latency in the host before further changes. The existing in-flight map already coordinates asynchronous misses.
- **Step ledger.** LRU roughly halved hit time. After expiry, reads took 296 versus 480 ns at one worker and 581 versus 1,113 ns at four, LRU versus LFU. LFU avoided more recomputations on repeated scans. Retain the current default until real step reuse and recomputation costs are available. The separate ledger serialization cases in #710 are outside this probe.
- **Belief store.** Keep LRU. It gave cheaper hits and better retention on the moving trace. Its removal events maintain a secondary index. The probe subscribes a no-op handler and excludes index work. The LFU arm only compares the cache itself.
- **Atomic loading.** For 128 simultaneous cold-key bursts with four workers, ordinary LFU invoked the JSON loader a median 376 times versus 128 with atomic loading. Cold allocations fell from 247 to 167 B/request, but elapsed time per request rose from 9.3 to 12.0 µs including synchronization. Avoid a blanket change. Consider atomic loading for duplicate expensive manifest parses if concurrent cold misses are common. The experiment parses a synthetic 64-job document and counts jobs. It omits the thread-local fast path and frozen-set construction.

## Embedding scheduler check

The initial test compared the old direct constructor with the foreground builder. BitFaster returns different concrete types from these constructors. A second run compared both options on the same builder and repeated the old constructor as a control. The new thread-pool setting still reduced time on the caller. Compare arms within a run because VM scheduling varied between runs.

| Construction | Hit, 1 worker | Hit, 4 workers | Fill, 1 worker | Fill, 4 workers |
| --- | ---: | ---: | ---: | ---: |
| Builder, foreground | 86.4 ns | 101.2 ns | 367.4 ns | 1,227.2 ns |
| Builder, thread pool (selected) | 61.8 ns | 56.4 ns | 248.2 ns | 854.5 ns |
| Old constructor, thread pool | 64.1 ns | 46.6 ns | 306.5 ns | 1,071.8 ns |

[Raw scheduler trials](scheduler.csv) and [medians and ranges](scheduler-summary.csv) use worker time per operation. Background maintenance consumes CPU outside the worker interval. The original and follow-up runs used four available CPU equivalents. The second run also drains pending buffer work between samples for the builder variants that expose that operation.

## Measured costs

Each timing cell gives **hit / absent lookup / absent lookup plus attempted insert** in worker ns/op. A full prior runs dictionary declines inserts, so its last number only pays for a lookup and the cutoff check. The original two LFU arms use foreground (`lfu`) or thread-pool (`pool`) maintenance. Raw [timings](timing.csv) and [medians and ranges](timing-summary.csv) cover every site and include lookup allocations. See also the [raw expiry, memory and factory trials](extras.csv) and [summaries](extras-summary.csv).

| Site | Policy | 1 worker, ns | 4 workers, ns | Fill B/op, 1 / 4 |
| --- | --- | --- | --- | --- |
| scopes | dict | 43.9 / 30.6 / 410.7 | 69.9 / 34.8 / 2587.3 | 171.0 / 170.9 |
| scopes | lru | 59.8 / 38.0 / 493.6 | 94.6 / 44.4 / 1968.0 | 98.0 / 98.0 |
| scopes | lfu | 184.9 / 38.3 / 787.4 | 155.7 / 60.9 / 1816.3 | 128.0 / 128.0 |
| runs | dict | 64.8 / 40.9 / 128.8 | 87.3 / 65.4 / 129.7 | 0.0 / 0.0 |
| runs | lru | 78.7 / 47.8 / 564.5 | 101.5 / 80.0 / 1658.1 | 130.0 / 130.0 |
| runs | lfu | 175.3 / 49.5 / 1196.2 | 211.5 / 88.9 / 3572.0 | 160.0 / 160.1 |
| embedding | lru | 21.2 / 13.4 / 238.4 | 29.3 / 14.5 / 906.0 | 104.0 / 104.5 |
| embedding | lfu | 72.7 / 15.6 / 406.9 | 75.2 / 26.3 / 931.4 | 128.0 / 128.0 |
| embedding | pool | 37.0 / 15.8 / 298.5 | 48.2 / 27.5 / 811.9 | 128.5 / 129.9 |
| ledger | lru | 109.8 / 90.8 / 487.0 | 123.0 / 101.9 / 1299.2 | 123.1 / 123.1 |
| ledger | lfu | 239.1 / 95.6 / 918.6 | 257.5 / 119.4 / 2086.5 | 163.1 / 163.1 |
| belief | lru | 56.6 / 45.3 / 891.2 | 81.1 / 64.9 / 3325.2 | 156.0 / 156.0 |
| belief | lfu | 120.4 / 42.6 / 667.0 | 119.5 / 62.4 / 3293.9 | 128.0 / 128.0 |

## Hit rates under capacity pressure

Each cell gives **LRU / LFU** hit percentages with twice as many active keys as slots. [All hit rates](traces-summary.csv) and [raw counts](traces.csv) include half-size and equal-size sets and both dictionary controls. BitFaster LRU retained about 40% of this repeated scan. Assuming a theoretical LRU miss on every lookup would overstate the difference.

| Site | Slots | Skew % | Scan % | Moving % |
| --- | --- | --- | --- | --- |
| scopes | 65536 | 93.78 / 93.83 | 40.00 / 49.20 | 25.47 / 18.04 |
| runs | 65536 | 93.78 / 93.83 | 40.00 / 49.02 | 25.47 / 18.78 |
| embedding | 10000 | 93.72 / 93.76 | 40.00 / 49.52 | 25.60 / 18.91 |
| ledger | 10000 | 93.72 / 93.76 | 40.00 / 48.41 | 25.60 / 18.74 |
| belief | 100000 | 93.76 / 93.81 | 40.00 / 49.32 | 25.52 / 17.84 |
| artifact | 10000 | 93.72 / 93.76 | 40.00 / 49.10 | 25.60 / 19.13 |
| deployment | 4096 | 93.73 / 93.73 | 39.99 / 49.08 | 25.55 / 18.80 |
| manifest | 256 | 94.45 / 94.41 | 39.84 / 49.48 | 28.13 / 29.52 |
| activation | 256 | 94.45 / 94.41 | 39.84 / 49.80 | 28.13 / 27.85 |
| wake | 16384 | 93.73 / 93.77 | 40.00 / 49.27 | 25.44 / 18.27 |
| cron | 4096 | 93.73 / 93.72 | 39.99 / 49.13 | 25.55 / 18.67 |
| zone | 4096 | 93.73 / 93.73 | 39.99 / 49.41 | 25.55 / 18.73 |

## Reproduce

Linux x64 KVM, AMD EPYC 9V74, five visible virtual CPUs, four-CPU cgroup quota, 16 GiB limit, SDK 10.0.405, runtime 10.0.16, Release, tiered compilation disabled. **The 16-thread series is outstanding.** Run on a machine with at least 16 cores and a matching CPU quota. The probe adds a 16-worker case when .NET reports at least 16 processors.

From the repository root run the following with an idle machine. Each mode writes to a separate file.

```bash
probe=benchmarks/probes/CachePolicy
out=$(mktemp -d)
dotnet build "$probe" -c Release -f net10.0
for mode in timing extras traces scheduler; do
  DOTNET_TieredCompilation=0 dotnet "$probe/bin/Release/net10.0/CachePolicyBenchmarks.dll" "$mode" > "$out/$mode.csv"
done
python3 "$probe/summarize.py" "$out"
```

- The trace replays identical inputs for each policy. Three trials use seeds 735–737. Skew sends 90% of reads to 10% of keys. A scan cycles in order. Moving switches between two disjoint uniform sets every two set lengths. Each trial takes at least eight passes or about 32,768 accesses and discards the first quarter for warm-up. Rates are median hits divided by measured requests.
- Timings use seven trials after a warm-up with rotating policy order for lookups and fills. Each trial starts fresh. Dedicated workers share a cache and a start gate. Hit and absent batches each do 262,144 lookups over separate sets of up to 4,096 keys. A fill batch starts at capacity and attempts 65,536 distinct insertions after misses. The ledger uses one-hour write expiry for both policies. The expiry test verifies 4,096 live entries, waits 80 ms for a 50 ms TTL and requires zero hits.
- Worker time sums elapsed worker intervals and divides by total operations. Wall time runs from gate release to last completion divided by total operations, so it measures inverse throughput. The rates are medians of batch averages. The range columns show the smallest and largest trial averages. VM scheduling and collection cause visible spread, especially on fills.
- Process-wide allocation deltas include synchronization noise and background work during the batch. Explicit maintenance drains run outside the timer. Startup uses current-thread allocation. Retained memory divides the change in the managed heap after full collections by 16 live empty instances, including the common probe wrapper. CSV fields for inapplicable measurements are empty. In the retained rows the allocated-bytes column holds that heap delta.
