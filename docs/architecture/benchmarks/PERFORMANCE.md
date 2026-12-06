# Performance Targets and Baselines

This document defines performance targets for Strategos subsystems, documents current baseline measurements, and specifies optimization trigger conditions.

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
| PostgreSQL `KeyedRelaxed` dispatch (20,000 jobs, 8 keys) | > 4,200/sec | > 9,000/sec | Throughput | 11.4K/sec | ✓ |
| PostgreSQL `Exact` dispatch (20,000 jobs, 2-vCPU PG 16) | > 2,500/sec | > 6,000/sec | Throughput | 7.7K/sec | ✓ |
| Cache hit allocation | 0 B | 0 B | Memory | 0 B | ✓ |
| Ledger append allocation | < 1KB | < 200B | Memory | 443 B | ⚠ |

**Legend:** ✓ = Meets target | ⚠ = Needs optimization | ✗ = Below target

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

| Operation | Entries | P95 | Status | Date |
|-----------|---------|-----|--------|------|
| Append | 10 | 32 ns | ✓ | 2026-01-17 |
| Append | 100 | 60 ns | ✓ | 2026-01-17 |
| Append | 1000 | 328 ns | ✓ | 2026-01-17 |
| GetRecent | 10 | 1.2 μs | - | 2026-01-17 |
| GetRecent | 100 | 5.5 μs | - | 2026-01-17 |
| GetRecent | 1000 | 65.5 μs | - | 2026-01-17 |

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

**Caching:**

| Implementation | GetOrAdd P95 |
|----------------|--------------|
| ConcurrentDictionary | 19 ns |
| ConcurrentLru | 90 ns |
| ConcurrentLfu | 124 ns |

**Memory Pooling:**

| Operation | P95 |
|-----------|-----|
| new Array | 99 ns |
| ArrayPool Rent/Return | 7 ns |
| SpanOwner | 6 ns |

**PostgreSQL Durable Dispatch vs. External Schedulers (20,000 Jobs, 2-vCPU PG 16, `fsync=on`):**

| Engine / Policy | Mode | Drain (/sec) | Commits / Job | SQL Stmts / Job | WAL KB / Job | DB ms / Job |
|-----------------|------|-------------:|--------------:|----------------:|-------------:|------------:|
| **Strategos `Relaxed`** | `default` (`options: null`, 2 shards) | **14,057.1** | 0.0117 | 7.23 | 9.65 | 0.288 |
| **Strategos `KeyedRelaxed`** | `default` (8 keys + cap, 2 shards) | **11,398.5** | 0.0092 | 7.22 | 9.88 | 0.345 |
| **Strategos `Fifo`** | `default` (`options: null`) | **7,780.2** | 0.0074 | 7.15 | 14.16 | 0.369 |
| **Strategos `Exact`** | `default` (`options: null`) | **7,678.3** | 0.0065 | 7.15 | 13.69 | 0.381 |
| **Strategos `KeyedExact`** | `default` (8 keys + cap) | **6,167.8** | 0.0076 | 8.17 | 13.94 | 0.467 |
| **Warp `prefetch`** | 4 workers (`PrefetchCount = 4`) | 5,060.3 | 0.2009 | 0.56 | 1.95 | 0.058 |
| **TickerQ 10.3.0** | `unpaced64` (live in-process `AddBatchAsync`) | 4,973.1 | 2.1665 | 3.16 | 1.41 | 0.341 |
| **Warp `default`** | 4 workers (0 prefetch) | 687.0 | 0.4155 | 1.18 | 1.95 | 0.143 |
| **TickerQ 10.3.0** | `strict4` (preloaded DB drain, 4w) | 591.9 | 6.2799 | 6.00 | 1.40 | 2.937 |
| **Hangfire 1.8.25** | `w32` (preloaded DB drain, 32w) | 423.6 | 21.0988 | 42.02 | 4.57 | 3.069 |
| **TickerQ 10.3.0** | `default` (out-of-the-box 32w) | 312.9 | 6.5321 | 6.00 | 1.41 | 3.110 |
| **Hangfire 1.8.25** | `strict4` (preloaded DB drain, 4w) | 68.0 | 23.2617 | 42.03 | 4.57 | 2.166 |

See [PostgreSQL Dispatch Comparison](./postgres-dispatch-comparison.md) for `64` / `2,048` / `20,000` depth curves, WAL amplification breakdown, and the reproducible harness under `verification/benchmarks/postgres-dispatch/`.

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
| Linear scaling fails before 50 workers | Identify bottleneck |

## Package Integration Decision Criteria

High-performance packages should be adopted when measurements justify:

### BitFaster.Caching

| Integration Point | Trigger Condition | Current | Replace With |
|-------------------|-------------------|---------|--------------|
| StepExecutionLedger | Cache miss > 10% AND memory pressure | ConcurrentDictionary | ConcurrentLru |
| BeliefStore | Belief count > 1000 | ConcurrentDictionary | ConcurrentLfu |
| VectorSearch | Repeated query rate > 30% | None | ConcurrentLru |

**Baseline finding:** ConcurrentDictionary is 5-7x faster for simple operations, but BitFaster provides necessary eviction policies for bounded caches.

### MemoryPack

| Integration Point | Trigger Condition | Current | Replace With |
|-------------------|-------------------|---------|--------------|
| Cache entries | Serialization > 5% of op time | JsonSerializer | MemoryPackSerializer |
| Artifact store | Artifact size > 10KB avg | JsonSerializer | MemoryPackSerializer |
| Ledger hashing | Hash > 1% of append time | SHA256 of JSON | MemoryPack bytes |

**Baseline finding:** MemoryPack is 3-6x faster than System.Text.Json. Recommend adoption for serialization hot paths.

### CommunityToolkit.HighPerformance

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

## References

- [Baseline Details](./BASELINE.md)
- [PostgreSQL Dispatch Comparison (Warp, TickerQ, Hangfire)](./postgres-dispatch-comparison.md)
- [Dispatch Policy Benchmarks](./dispatch-policies.md)
- [Benchmark README](../../src/Bifrost.Benchmarks/README.md)
- [Design Document](../designs/2026-01-17-performance-benchmarks-and-optimizations.md)
- [BenchmarkDotNet Documentation](https://benchmarkdotnet.org/)
