# Performance Targets and Baselines

This document defines performance targets for Bifrost subsystems, documents current baseline measurements, and specifies optimization trigger conditions.

## Performance Targets

| Benchmark | Baseline Target | Optimized Target | Measurement | Actual | Status |
|-----------|-----------------|------------------|-------------|--------|--------|
| Agent selection (25 candidates) | < 5ms p95 | < 2ms p95 | Latency | 3.2 μs | ✓ |
| Agent selection (100 candidates) | < 5ms p95 | < 2ms p95 | Latency | 12.1 μs | ✓ |
| Loop detection (window=20) | < 1ms p95 | < 0.5ms p95 | Latency | 3.8 μs | ✓ |
| Ledger append (1000 entries) | < 100μs | < 50μs | Latency | 328 ns | ✓ |
| Cache hit | < 1μs | < 0.5μs | Latency | 17 ns | ✓ |
| Vector search (1000 docs, k=5) | < 10ms | < 5ms | Latency | 191 μs | ✓ |
| Concurrent workflows (100) | > 500/sec | > 1000/sec | Throughput | 17.4K/sec | ✓ |
| PostgreSQL `Relaxed` dispatch (20,000 jobs, 2-vCPU PG 16) | > 4,200/sec | > 11,500/sec | Throughput | 14.1K/sec | ✓ |
| PostgreSQL `KeyedRelaxed` dispatch (20,000 jobs, 8 keys) | > 4,200/sec | > 9,000/sec | Throughput | 13.0K/sec | ✓ |
| PostgreSQL `Exact` dispatch (20,000 jobs, 2-vCPU PG 16) | > 2,500/sec | > 6,000/sec | Throughput | 9.1K/sec | ✓ |
| PostgreSQL `Relaxed` WAL footprint (20,000 jobs, `full_page_writes=on`) | < 10 KB/job | < 6.5 KB/job | WAL / Job | 5.68 KB | ✓ |
| Cache hit allocation | 0 B | 0 B | Memory | 0 B | ✓ |
| Ledger append allocation | < 1KB | < 200B | Memory | 168 B | ✓ |

**Legend:** ✓ = Meets target | ⚠ = Needs optimization | ✗ = Below target

## PostgreSQL dispatch and completed workflows

The [December local results](2026-12-17-p1-dispatch/README.md) cover five rounds including paced load. The [full source qualification](../../../benchmarks/engines/postgres-dispatch/README.md#full-seven-engine-qualification) includes Inngest alongside Bifrost, Restate, DBOS, Warp, TickerQ and Hangfire. Compare live submissions, parked backlogs and three-step workflows separately. Report saturated arrival rates and keep historical measurements tied to their original hardware and engine versions.

The [optimization plan](../../plans/2026-12-11-postgres-dispatch-optimization.md) tracks two independent throughput targets on two PostgreSQL cores and two worker cores. Report five-round medians and ranges for each row. Keep these results separate from the concurrent-workflows microbenchmark and earlier dispatch baselines above.

| Workload | Acceptance | Stretch target | Reference measurement |
|---|---|---|---|
| Hosted FIFO, 20,000 jobs | ≥23,500 jobs/s | ≥30,000 jobs/s | [25,608.2 jobs/s at 128 leases](2026-12-11-dispatch-bounds.md) |
| Hosted Relaxed, 20,000 jobs | ≥20,000 jobs/s | ≥28,000 jobs/s | [22,021.6 jobs/s at 128 leases](2026-12-11-dispatch-bounds.md) |
| Embedded three-step workflow | >2,500 completed workflows/s and faster than matched HTTP/2 | ≥4,000 completed workflows/s | [1,004.0 runs/s by step count](postgres-dispatch-2026-12-10-phase1-summary.csv), terminal success unverified |
| HTTP/2 three-step workflow | >2,500 completed workflows/s, max/min ≤1.6× | ≥3,333 completed workflows/s | [1,590.2 completed workflows/s](postgres-dispatch-2026-12-10-g3-summary.csv), max/min 2.97× |

**Completed workflows/s** equals the number of distinct measured runs with durable terminal success divided by elapsed seconds from the first submission through confirmation of the last success. Exclude warm-up runs, retries and intermediate steps from the numerator. Require every submitted run to succeed. Report both transports separately at 2,048 and 20,000 runs with 128 slots. The historical workflow references cover 2,048 runs only. Neither transport has qualified at both depths.

For this three-step graph, multiply completed workflows/s by three to report logical steps/s. Use store CPU, statements and WAL per completed workflow to explain throughput. Require <7,500 WAL bytes/workflow and aim for ≤5,000. See the [benchmark protocol](../../../benchmarks/engines/postgres-dispatch/README.md#workloads) for timing and CSV fields.

### Interleaved A/B screening cells and CI SQL/WAL regression guards

`benchmarks/engines/postgres-dispatch/ab.py` runs interleaved A/B screening and certification across low-depth (`64`), medium-depth (`2,048`), and full-backlog (`20,000`) selectors without changing existing `2,048` and `20,000` cell definitions:

| Selector | Driver invocation | Purpose |
|---|---|---|
| `emb:64` | `BifrostWorkflowBench <conn> 64` | Low-depth embedded three-step workflow responsiveness |
| `srv:64` | `BifrostServerBench <conn> workflow 64` | Low-depth HTTP/2 server three-step workflow responsiveness |
| `srvdrain:64` | `BifrostServerBench <conn> drain 64` | Low-depth HTTP/2 standalone job drain responsiveness |
| `drain:hosted:KeyedRelaxed:64` | `BifrostBench <conn> hosted KeyedRelaxed 64` | Collapsed single-shard `KeyedRelaxed` responsiveness (`Pool = 128`, `Concurrency = 32`, 8 keys) |
| `drain:hosted:KeyedRelaxed:20000` | `BifrostBench <conn> hosted KeyedRelaxed 20000` | Multi-shard `KeyedRelaxed` throughput and WAL guard at `20,000` jobs |

Preset names expand to ordered selector lists in `--cells`: `low-depth` (`emb:64,srv:64,srvdrain:64,drain:hosted:KeyedRelaxed:64`), `keyed-guard` (`drain:hosted:KeyedRelaxed:64,drain:hosted:KeyedRelaxed:20000`), `gate` (the `2,048` and `20,000` gate and guard cells), and `post-t2` (all twelve low-depth, gate, and guard cells).

Deterministic integration tests enforce the underlying PostgreSQL invariants on isolated databases in CI before cloud VM runs:

- `PostgresAllocatorOptimizationTests` verifies zero `bifrost_allocation.open_work` and `bifrost_allocation.work_history` tuple writes across sharded `KeyedRelaxed` fast grants, handoffs, completions, and collapsed-to-expanded `PostgresWorkDispatcher` bursts, with `shard_held_work`, `pool_shard`, and `pool_shard_key` active counts returning to zero.
- `BifrostServerTests` verifies batched standalone external-effect permit fencing (`ReviewRequired` with `UnconfirmedExternalEffectPermit` on unconfirmed permits, zero per-job `bifrost_effects.review_case` `SELECT` probes on clean batches, and `< 900 B/job` steady-state drain WAL) alongside zero `bifrost_server.workflow_run` sequential scans, `>= 0.99` HOT update ratio, and `<= 5%` clean-tenant deployment fingerprint queries during fused workflow runs with periodic recovery sweeps.

### Azure controls after the kernel rebase

The [workflow recovery comparison](2026-12-12-workflow-recovery.md) passed the relative recovery gate only for embedded at 2,048 runs. At 20,000 runs the temporary combined build reached 1,825 embedded and 2,438 HTTP/2 completed workflows/s. It predates the renewal fix. Both transports remain below target.

A [renewal deadlock](2026-12-12-renewal-contention.md) invalidated one SQL screen. The renewal fix requires separate verification on the combined stack.

The [mixed-handler trace](2026-12-12-hosted-windows.md) showed that shrinking the window after a slowdown still left earlier leases waiting longer. Keep the fixed default. In [alternating rounds](2026-12-12-hosted-windows.md#alternating-order), two workers with 63 prefetched jobs each reached 26,380 FIFO and 21,080 Relaxed jobs/s for short handlers. Neither throughput objective was met.

The [storage comparison](2026-12-12-wal-recycling.md) covered 2.8 million paced jobs. At 4,000 jobs/s fresh 16 MiB WAL missed the 25 ms p99 gate. Recycled 16 MiB met the 12 ms median objective, with two of ten rounds over 12 ms.

[Migration 0039](2026-12-12-shard-recovery.md) brought Relaxed WAL below 1,250 bytes/job in all ten Azure samples. With 128 leases, FIFO reached 29,268 jobs/s and Relaxed reached 24,304 jobs/s. At 20,000 completed workflows, embedded reached 1,346 workflows/s and HTTP/2 reached 1,909. Neither transport meets its recovery gate.

After migration 0038, [five matched rounds](2026-12-11-post-sync-controls.md) confirmed the workflow regressions at both depths. At 20,000 runs, embedded completed 1,344 workflows/s and HTTP/2 completed 1,950. The unconfigured hosted dispatcher reached 20,630 FIFO and 19,154 Relaxed jobs/s. Neither workflow transport recovered within 3% of the pre-sync control. Keep the phase 7 comparison open.

### Azure controls before the kernel rebase

The [fixed-window comparison](2026-12-11-fixed-windows.md) separates hosted defaults from short-handler tuning. The [workflow diagnostics](2026-12-11-workflow-screen.md) include a missing terminal event. Keep the public defaults unchanged until both measures qualify in phase 7 on the combined stack.

For the v4.2.0 control at `e9d5dd90f9150188a48677b206b167391c530c72`, five rounds covered 156 [drain and workflow cells](2026-12-11-reference-summary.csv) and 24 [paced cells](2026-12-11-reference-latency-summary.csv). The [raw throughput](2026-12-11-reference-unified.csv) and [paced rounds](2026-12-11-reference-latency.csv) exclude HTTP/2 keyed dispatch, which this version cannot select. See the [driver instructions](../../../benchmarks/engines/postgres-dispatch/README.md) for that version.

The Lane A Standard_D8ads_v6 in West US 2 ran from 2026-12-11 22:04:38 UTC to the deletion request at 05:44:10 UTC the next day. It was gone by 05:45:10 UTC, at most 7.68 VM hours. At the shared planning rate of $0.452/hour this is about $3.47 for compute, excluding ancillary charges. Reserve the tagged $10 limit in the shared budget until reconciled. The verified pre-sync archive SHA-256 is `09c23b2cc4bc13775e1073779c1630a25cdb6aed75723c8de70f420e6d572b49`. The experimental build used `f38aacb8` plus patch SHA-256 `132851adced534741be2cfc1fac58307e900b796852055046b0c9811b72477a2`.

The sustained 4,000/s trial stopped during setup. PostgreSQL retained 235 of the required 256 WAL segments. No 90-minute latency result is available. Recheck the reserve and checkpoint settings on a disposable cluster before repeating phase 2.

### Portable workflow arms

`BifrostServerBench` has six arms for portable workflows (task 5.14). Each one publishes one format 4 program, serves its jobs from a worker, and times the runs from the first start to the last durable success. The warm-up is the first 32 runs of the cell.

| Arm | What it measures |
|---|---|
| `portable` | Three dispatches in one pool. |
| `approval` | A dispatch, an approval that the harness decides, a dispatch. |
| `signal` | A dispatch, a signal wait that a signal ends, a dispatch. |
| `crosspool` | A dispatch in the default pool, then one in a second served pool. |
| `tsworker` | The program of `portable`, with its jobs on a worker of the TypeScript SDK. |
| `mtls` | The program of `portable`, with mutual TLS between the server and the worker. |

Select them with `--bifrost-server-modes portable,approval,signal,crosspool,tsworker,mtls` or `portable-all`. The depths come from `--bifrost-server-workflow-depths`. Each arm writes the same columns as the other server arms.

On 2026-12-19 each arm was built and run once at depth 64 on a development host, with PostgreSQL 17 and no CPU pinning, to show that it works: every run succeeded and no run was left in another state. No number from that host is a baseline. The timed gates run on the T2 VM before the v4.2.0 tag, with the arms of v4.1.0, of `main` before this stack, and of v4.2.0 legacy and portable. A claim about speed needs those paired rounds.

## Current Baselines

> **Measured:** 2026-01-17 on Intel i9-13900K, .NET 10.0.1

### Agent Selection (ThompsonSampling)

| Candidates | P95 | Status | Date |
|------------|-----|--------|------|
| 5 | 819 ns | ✓ | 2026-01-17 |
| 25 | 3.2 μs | ✓ | 2026-01-17 |
| 100 | 12.1 μs | ✓ | 2026-01-17 |

### Loop Detection

| Window Size | Scenario | P95 | Status | Date |
|-------------|----------|-----|--------|------|
| 5 | No loop | 416 ns | ✓ | 2026-01-17 |
| 10 | No loop | 607 ns | ✓ | 2026-01-17 |
| 20 | No loop | 1.2 μs | ✓ | 2026-01-17 |
| 5 | Oscillation | 824 ns | ✓ | 2026-01-17 |
| 10 | Oscillation | 1.4 μs | ✓ | 2026-01-17 |
| 20 | Oscillation | 3.8 μs | ✓ | 2026-01-17 |

### Ledger Operations

A separate [five-round Azure check](2026-12-11-ledger.csv) timed 20,000 calls to `TaskLedger.WithTask` per round on the same starting ledger after 2,048 warm-ups. At 1,000 entries, median append time was 45.7769 µs on the original PR and 45.8352 µs with the integrity fix. Both allocated 168 bytes/append at all three depths. The 328 ns historical figure above uses a different measurement and should not be used to estimate this workload.

| Operation | Entries | P95 | Status | Date |
|-----------|---------|-----|--------|------|
| Append | 10 | 32 ns | ✓ | 2026-01-17 |
| Append | 100 | 60 ns | ✓ | 2026-01-17 |
| Append | 1000 | 328 ns | ✓ | 2026-01-17 |
| GetRecent | 10 | 1.2 μs | - | 2026-01-17 |
| GetRecent | 100 | 5.5 μs | - | 2026-01-17 |
| GetRecent | 1000 | 65.5 μs | - | 2026-01-17 |

Append allocation per operation (`LedgerAllocationBenchmarks`, BenchmarkDotNet `MemoryDiagnoser`, .NET 10, measured 2026-12-11). Allocated bytes do not depend on the host. The figure is the same at 10, 100 and 1,000 existing entries.

| Operation | Allocated | Status | Date |
|-----------|-----------|--------|------|
| `ProgressLedger.WithEntry` | 120 B | ✓ | 2026-12-11 |
| `TaskLedger.WithTask` | 168 B (was 288 B) | ✓ | 2026-12-11 |

`TaskLedger` keeps the 32-byte SHA-256 content digest inline and makes the 64-character `ContentHash` text only on its first read, so an append does not allocate the 152-byte hash string.

### Cache Operations

| Operation | P95 | Allocated | Status | Date |
|-----------|-----|-----------|--------|------|
| Cache hit | 17 ns | 0 B | ✓ | 2026-01-17 |
| Cache miss | 123 ns | - | ✓ | 2026-01-17 |

### Vector Search

| Corpus Size | k | P95 | Status | Date |
|-------------|---|-----|--------|------|
| 100 | 5 | 15 μs | ✓ | 2026-01-17 |
| 100 | 20 | 15 μs | ✓ | 2026-01-17 |
| 1000 | 5 | 191 μs | ✓ | 2026-01-17 |
| 1000 | 20 | 202 μs | ✓ | 2026-01-17 |
| 10000 | 5 | 2.3 ms | ✓ | 2026-01-17 |
| 10000 | 20 | 2.8 ms | ✓ | 2026-01-17 |

### Integration Benchmarks

| Scenario | Concurrency | P95 Latency | Throughput | Date |
|----------|-------------|-------------|------------|------|
| Simple 3-step | 1 | 547 ns | - | 2026-01-17 |
| Complex 10-step | 1 | 690 ns | - | 2026-01-17 |
| With budget | 1 | 582 ns | - | 2026-01-17 |
| Concurrent | 10 | 6.3 μs | 1.6M/sec | 2026-01-17 |
| Concurrent | 100 | 57.6 μs | 17.4K/sec | 2026-01-17 |

### Comparative Benchmarks

**Serialization (1000 entries):**

| Serializer | Serialize P95 | Deserialize P95 | Speedup |
|------------|---------------|-----------------|---------|
| System.Text.Json | 284 μs | 397 μs | baseline |
| MemoryPack | 87 μs | 98 μs | 3.3-4.1x |

**Caching (historical, January 2026):**

| Implementation | GetOrAdd P95 |
|----------------|--------------|
| ConcurrentDictionary | 19 ns |
| ConcurrentLru | 90 ns |
| ConcurrentLfu | 124 ns |

The fixed scan has twice as many keys as cache slots. After warm-up the dictionary can hold every key. See the [paired cache measurements](cache-policy/README.md) for hit rates, lookup costs and contention with BitFaster 2.6.1.

**Memory Pooling:**

| Operation | P95 |
|-----------|-----|
| new Array | 99 ns |
| ArrayPool Rent/Return | 7 ns |
| SpanOwner | 6 ns |

**Durable Dispatch vs. External Engines (20,000 Jobs, 2-vCPU / 4 GiB Server Container, `fsync=on`):**

| Engine / Policy | Mode | Drain (/sec) | Commits (Syncs) / Job | Stmts (Log Ops) / Job | WAL KB / Job | Server ms / Job |
|-----------------|------|-------------:|----------------------:|----------------------:|-------------:|----------------:|
| **Bifrost `Relaxed`** | `default` (`options: null`, 2 shards) | **14,086.5** | 0.0168 | 4.24 | 5.68 | 0.259 |
| **Bifrost `KeyedRelaxed`** | `default` (8 keys + cap, 2 shards) | **13,038.2** | 0.0167 | 4.21 | 5.95 | 0.292 |
| **Bifrost `Exact`** | `default` (`options: null`) | **9,113.2** | 0.0082 | 4.15 | 7.93 | 0.293 |
| **Bifrost `KeyedExact`** | `default` (8 keys + cap) | **8,839.6** | 0.0082 | 5.17 | 8.22 | 0.306 |
| **Bifrost `Fifo`** | `default` (`options: null`) | **7,736.9** | 0.0083 | 4.15 | 8.37 | 0.337 |
| **Restate 1.8.1** | `default` (preloaded service drain) | 6,693.4 | 0.0641 | 3.12 | 0.79 | 0.129 |
| **Warp `prefetch`** | 4 workers (`PrefetchCount = 4`) | 5,060.3 | 0.2009 | 0.56 | 1.95 | 0.058 |
| **TickerQ 10.3.0** | `unpaced64` (live in-process `AddBatchAsync`) | 4,973.1 | 2.1665 | 3.16 | 1.41 | 0.341 |
| **Restate 1.8.1** | `live-send` (HTTP/2 `/restate/send` + drain) | 3,358.9 | 0.0673 | 4.97 | 1.84 | 0.545 |
| **Restate 1.8.1** | `keyed-rules` (8 keys, `128` scope / `32` per-key) | 2,452.7 | 0.1524 | 3.25 | 0.81 | 0.237 |
| **Warp `default`** | 4 workers (0 prefetch) | 687.0 | 0.4155 | 1.18 | 1.95 | 0.143 |
| **Restate 1.8.1** | `virtual-object` (8 actor keys) | 668.0 | 1.1260 | 4.00 | 0.88 | 0.940 |
| **TickerQ 10.3.0** | `strict4` (preloaded DB drain, 4w) | 591.9 | 6.2799 | 6.00 | 1.40 | 2.937 |
| **Restate 1.8.1** | `strict4` (scoped concurrency = 4) | 528.9 | 0.6609 | 3.75 | 0.85 | 0.880 |
| **Hangfire 1.8.25** | `w32` (preloaded DB drain, 32w) | 423.6 | 21.0988 | 42.02 | 4.57 | 3.069 |
| **TickerQ 10.3.0** | `default` (out-of-the-box 32w) | 312.9 | 6.5321 | 6.00 | 1.41 | 3.110 |
| **Hangfire 1.8.25** | `strict4` (preloaded DB drain, 4w) | 68.0 | 23.2617 | 42.03 | 4.57 | 2.166 |

See [Durable Dispatch Comparison](./postgres-dispatch-comparison.md) for `64` / `2,048` / `20,000` depth curves, Migration 22 WAL reductions (`-40%` to `-42%`), Restate 1.8.1 analysis, and the reproducible harness under `benchmarks/engines/postgres-dispatch/`.

## Optimization Triggers

An optimization is warranted when:

### Latency Triggers

| Condition | Action |
|-----------|--------|
| p95 > 2x baseline target | Investigate hot path |
| Mean > 5ms for cache operations | Add caching layer |
| Mean increases > 20% after change | Regression - revert or fix |

### Memory Triggers

| Condition | Action |
|-----------|--------|
| Gen0 > 0 in hot path | Investigate allocation source |
| Allocated > 1KB per operation | Pool or reuse objects |
| Gen1/Gen2 > 0 | Critical - investigate lifetime |

### Throughput Triggers

| Condition | Action |
|-----------|--------|
| < 500 workflows/sec at 100 concurrency | Profile contention |
| ≤2,500 completed three-step workflows/s or embedded fails to exceed matched HTTP/2 | Profile continuation CPU, polling and WAL per completed workflow |
| Linear scaling fails before 50 workers | Identify bottleneck |

## Package Integration Decision Criteria

High-performance packages should be adopted when measurements justify:

### BitFaster.Caching

Use the [cache probe results](cache-policy/README.md) to judge lookup costs together with the cost of losing an entry. The following settings are from #733.

| Site | Policy | Guidance |
|---|---|---|
| Server scopes and started runs | LRU, 65,536 each | Keep a bound. LRU adapts better to a moving working set. Include repeated database and workflow work when costing misses. |
| Embedding L1 | W-TinyLFU, thread pool | Thread-pool maintenance reduced caller time in the probe. Keep async coalescing and measure queue pressure and request latency under load. |
| Step ledger | W-TinyLFU, one-hour default write expiry | LRU reduced hit and expiry costs. LFU retained more entries on scans. Use measured step recomputation costs and real access traces to decide. |
| Belief store | LRU with removal events | Retain LRU for moving keys and removal notifications. A change must preserve index cleanup. |

The earlier VectorSearch proposal (consider LRU above 30% repeated queries) remains untested by this probe.

### MemoryPack

| Integration Point | Trigger Condition | Current | Replace With |
|-------------------|-------------------|---------|--------------|
| Cache entries | Serialization > 5% of op time | JsonSerializer | MemoryPackSerializer |
| Artifact store | Artifact size > 10KB avg | JsonSerializer | MemoryPackSerializer |
| Ledger hashing | Hash > 1% of append time | SHA256 of JSON | MemoryPack bytes |

**Baseline finding:** MemoryPack is 3-6x faster than System.Text.Json. Recommend adoption for serialization hot paths.

### CommunityToolkit.HighPerformance

Superseded on 2026-12-29: product code rents through `PooledArrayLease<T>` and `PooledByteBufferWriter` of `src/Shared/Buffers/` (U-21), and no product project references the toolkit. The table records the plan of the first baseline. The toolkit stays in the comparative benchmark only.

| Integration Point | Trigger Condition | Current | Replace With |
|-------------------|-------------------|---------|--------------|
| LoopDetector arrays | Allocation > 1KB per detection | `new string[n]` | `SpanOwner<string>` |
| Key creation | > 100 key creations/sec | String concat | StringPool |
| Parallel loops | > 10 independent items | Manual loops | ParallelHelper |

**Baseline finding:** SpanOwner and ArrayPool show 14-16x improvement over allocation. Recommend adoption for temporary arrays.

## Measurement Methodology

### Environment

- **Primary:** Intel i9-13900K, 24 cores, 32 threads
- **OS:** Linux Pop!_OS 24.04 LTS
- **Runtime:** .NET 10.0.1

### BenchmarkDotNet Configuration

```csharp
AddJob(Job.Default.WithRuntime(CoreRuntime.Core10_0));
AddDiagnoser(MemoryDiagnoser.Default);
AddColumn(StatisticColumn.P95);
AddExporter(MarkdownExporter.GitHub);
AddExporter(JsonExporter.Full);
```

### Stability Criteria

- Run each benchmark 3 times minimum
- Verify < 5% variance between runs
- Warmup until steady-state detected
- Results should scale predictably with parameters

## Historical Measurements

| Date | Commit | Summary |
|------|--------|---------|
| 2026-01-17 | 5d7139c | Initial baseline - all targets met |
| 2026-12-06 | 286be5bf | PostgreSQL set-based & stripe-sharded dispatch defaults (`14.1K/s` `Relaxed`, `11.4K/s` `KeyedRelaxed`, `7.7K/s` `Exact` vs Warp, TickerQ, and Hangfire) |
| 2026-12-06 | Migration 22 | `UUIDv7` `work_id`, lazy `work_history`, and partial `outcome` indexes (`-40%` to `-42%` WAL/job -> `5.68 KB/job` `Relaxed`, `13.0K/s` `KeyedRelaxed`, `9.1K/s` `Exact`, plus Restate 1.8.1 benchmark suite) |
| 2026-12-07 | Migration 24 | `enable_seqscan = off` on the relaxed shard functions removes the `~3.5K/s` slow mode of `Relaxed` / `KeyedRelaxed` at 20,000 jobs (a cached sequential-scan plan for the `attempt_event_outcome` check); 0 slow drains in 52, `Relaxed` fast mode `-3%` |
| 2026-12-08 | Migration 25 | Key-turn locks taken in one global order make the handoff and grant turn-lock deadlock impossible; interleaved medians unchanged (`14.4K/s` `KeyedRelaxed`, `19.7K/s` `Relaxed`) |
| 2026-12-08 | Migration 26 | Durable host `BatchDispatch`: hosted two-step drain `71 -> 507–587` steps/s at 2,048 runs and `30.5 -> 375–427` at 20,000 (two sessions), `83 -> 7` commits per step ([durable-batch-dispatch.md](durable-batch-dispatch.md)) |

## References

- [Baseline Details](./BASELINE.md)
- [PostgreSQL Dispatch Comparison (Warp, TickerQ, Hangfire)](./postgres-dispatch-comparison.md)
- [Dispatch Policy Benchmarks](./dispatch-policies.md)
- [Benchmark README](../../../benchmarks/micro/README.md)
- [Performance optimization design](../../designs/2026-01-07-performance-optimizations.md)
- [BenchmarkDotNet Documentation](https://benchmarkdotnet.org/)
