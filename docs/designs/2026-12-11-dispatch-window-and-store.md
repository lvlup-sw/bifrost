# Bound hosted leases and PostgreSQL dispatch costs

Draft for review. The source baseline is PR #541 at `f38aacb811b25575276444a849bf800acf891775`. The [execution plan](../plans/2026-12-11-postgres-dispatch-optimization.md) defines the workloads, promotion gates and rollback. This proposal leaves public API and database durability settings unchanged.

## Design & Rationale

### Problem Statement

Phases 1–5 address separate bottlenecks. Two workers currently hold 64 leases. A deeper queue can improve batching while consuming lease lifetime and delaying competing work. The revised SQL still has to prove its cost under sustained handoffs and long histories.

### Chosen Approach

Use matched controls on an isolated Azure Visual Studio Enterprise VM. Separate diagnostics from timed results. Preserve the existing path when an experiment fails its correctness or performance tests.

### DR-1: Calibrate bounded prefetch independently of workers

Keep explicit options fixed, including zero and values equal to defaults. Compare direct and DI construction with 2×31, 4×15, 2×63 and 4×31. Restrict the adaptive experiment to an internal opt-in. Start at the fixed target, require repeated full grants plus short service and a backlog before growing, and cap growth at 128 and the pool limit. Compare estimated queue delay with remaining lease time. Withhold grants under pressure, shrink faster than growth and reset after idle. Keep the 2 ms flush bound and test earlier flushing separately.

**Acceptance criteria**

- At both depths report target and peak occupancy, service and lease ages and worker concurrency. Keep the 256-slot sweep separate.
- Exercise cancellation, a small pool, bursts, slow and mixed handlers, hot keys and competing tenants. No lost or expired lease, starvation, overshoot or sustained oscillation is acceptable.

### DR-2: Separate WAL allocation stalls from sync and checkpoints

Cross 16 MiB cold, recycled and diagnostic 256 MiB clusters with both arrival orders. Calibrate a reserve from WAL rate and checkpoint distance. Record its preparation time and disk use. On a disposable cluster observe three checkpoints and reuse over at least 90 minutes, then burst and return to idle. Publish sizing, monitoring and rollback.

**Acceptance criteria**

- Retain per-job timestamps, segment and checkpoint timing, WAL volume and sync counters. Report the worst interval and recovery after the burst.
- Score cold and recycled p50 ≤12 ms, p99 ≤25 ms and zero saturation in five rounds at 1,000 and 4,000/s independently.

### DR-3: Keep Relaxed work proportional to the selected batch

Attribute plain grants and handoffs with nested statistics, auto_explain and buffer and WAL plans. Use indexed point lookups and row locations only in the locking statement. Keep independent random lease tokens, conditional updates, receipts, shard counters and recovery rows. Park idle pumps only after draining their leases. Add later SQL changes as new migrations.

**Acceptance criteria**

- Test custom and generic plans with fresh and warmed backends, growing history, stale generations and mixed tenants. Verify fresh installation, upgrades from 34 through 36, mixed workers and crash recovery.
- Recheck the combined revision at both depths, including workflow regression gates. Relaxed must reach 20,000 jobs/s with spread ≤1.45 at 20,000 jobs.

### DR-4: Evaluate synchronous Relaxed success under the existing fences

Only prototype an unkeyed path when measured handoff cost warrants it. Share worker permits. Never await arbitrary work inside a claim. Transfer a pending operation exactly once after committing the lease. Reject the path if a blocking synchronous handler can hold the transaction indefinitely or if transfer and uncertain commits cannot preserve at-least-once recovery.

**Acceptance criteria**

- Compare enabled and disabled fast, mixed and asynchronous handlers. Inject crashes before and after commit, during transfer and before acknowledgement, or document the specific safety condition that prevents the prototype.
- Reconcile receipts, history, generations, stale outcomes, key and shard accounting and final drain.

### DR-5: Preserve one FIFO owner and reduce repeated work

Keep the pool lock and ordered owner. Bound the scan by accepted rows plus skipped prefix. Measure duplicate lookups and allocations before introducing bounded buffers. Overlap client preparation only when a trace shows idle time and no claim can overtake a rollback.

**Acceptance criteria**

- Exercise delayed, locked and cancelled heads, ties, blocked prefixes, rollback, expiry, concurrent owners and restart.
- Compare cold, strict4 and hosted at both depths. Require strict4 ≥3,400 jobs/s and ≤180 µs CPU/job. Require hosted median ≥23,500, minimum ≥16,000, spread ≤1.55 and no split at 20,000 jobs.

### DR-6: Qualify the ledger alongside the combined revision

Retain canonical hash inputs and null semantics while reducing allocation. Measure append allocation and latency separately on Azure. Publish the combined decision table for all default and tuned cells.

**Acceptance criteria**

- Allocate under 200 bytes per append with latency under 50 µs. Preserve hash and replay tests.
- Repeat paced and strict controls on the exact combined binaries and retain failure logs.

### Integration Points

U-1 keeps durable coordination in PostgreSQL, Marten and Wolverine. U-7 protects immutable workflow state. U-9 requires separate API review before exposing a new switch. No change may acknowledge uncommitted work, change an existing migration or require the library to set cluster parameters.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4",
    "DR-5",
    "DR-6"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Calibrate bounded prefetch independently of workers",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcherRegistration.cs",
        "verification/benchmarks/postgres-dispatch/BifrostBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/BifrostBench/Latency.cs",
        "verification/benchmarks/postgres-dispatch/compare.py"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.BatchDispatch.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.LowDepthCollapse.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.KeyedPriority.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "At both depths report target and peak occupancy, service and lease ages and worker concurrency. Keep the 256-slot sweep separate.",
        "Exercise cancellation, a small pool, bursts, slow and mixed handlers, hot keys and competing tenants. No lost or expired lease, starvation, overshoot or sustained oscillation is acceptable."
      ],
      "instructions": "Keep explicit options fixed, including zero and values equal to defaults. Compare direct and DI construction with 2\u00d731, 4\u00d715, 2\u00d763 and 4\u00d731. Restrict the adaptive experiment to an internal opt-in. Start at the fixed target, require repeated full grants plus short service and a backlog before growing, and cap growth at 128 and the pool limit. Compare estimated queue delay with remaining lease time. Withhold grants under pressure, shrink faster than growth and reset after idle. Keep the 2 ms flush bound and test earlier flushing separately.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Separate WAL allocation stalls from sync and checkpoints",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "verification/benchmarks/postgres-dispatch/compare.py",
        "verification/benchmarks/postgres-dispatch/Shared/BenchLatency.cs",
        "verification/benchmarks/postgres-dispatch/BifrostBench/Latency.cs",
        "docs/architecture/benchmarks/2026-12-11-dispatch-bounds.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "Retain per-job timestamps, segment and checkpoint timing, WAL volume and sync counters. Report the worst interval and recovery after the burst.",
        "Score cold and recycled p50 \u226412 ms, p99 \u226425 ms and zero saturation in five rounds at 1,000 and 4,000/s independently."
      ],
      "instructions": "Cross 16 MiB cold, recycled and diagnostic 256 MiB clusters with both arrival orders. Calibrate a reserve from WAL rate and checkpoint distance. Record its preparation time and disk use. On a disposable cluster observe three checkpoints and reuse over at least 90 minutes, then burst and return to idle. Publish sizing, monitoring and rollback.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Keep Relaxed work proportional to the selected batch",
      "implements": [
        "DR-3"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000036_FastDispatchTransitions.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.GenericPlans.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.PlanStability.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.LowDepthCollapse.cs",
        "tests/Bifrost.Durable.Tests/StoreMigrationModelTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Test custom and generic plans with fresh and warmed backends, growing history, stale generations and mixed tenants. Verify fresh installation, upgrades from 34 through 36, mixed workers and crash recovery.",
        "Recheck the combined revision at both depths, including workflow regression gates. Relaxed must reach 20,000 jobs/s with spread \u22641.45 at 20,000 jobs."
      ],
      "instructions": "Attribute plain grants and handoffs with nested statistics, auto_explain and buffer and WAL plans. Use indexed point lookups and row locations only in the locking statement. Keep independent random lease tokens, conditional updates, receipts, shard counters and recovery rows. Park idle pumps only after draining their leases. Add later SQL changes as new migrations.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Evaluate synchronous Relaxed success under the existing fences",
      "implements": [
        "DR-4"
      ],
      "blockedBy": [
        "T-03"
      ],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.CrashRecovery.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.BatchDispatch.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Compare enabled and disabled fast, mixed and asynchronous handlers. Inject crashes before and after commit, during transfer and before acknowledgement, or document the specific safety condition that prevents the prototype.",
        "Reconcile receipts, history, generations, stale outcomes, key and shard accounting and final drain."
      ],
      "instructions": "Only prototype an unkeyed path when measured handoff cost warrants it. Share worker permits. Never await arbitrary work inside a claim. Transfer a pending operation exactly once after committing the lease. Reject the path if a blocking synchronous handler can hold the transaction indefinitely or if transfer and uncertain commits cannot preserve at-least-once recovery.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Preserve one FIFO owner and reduce repeated work",
      "implements": [
        "DR-5"
      ],
      "blockedBy": [
        "T-01",
        "T-03"
      ],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000036_FastDispatchTransitions.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.FifoOrderedClaim.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.PoolOrdering.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.CrashRecovery.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Exercise delayed, locked and cancelled heads, ties, blocked prefixes, rollback, expiry, concurrent owners and restart.",
        "Compare cold, strict4 and hosted at both depths. Require strict4 \u22653,400 jobs/s and \u2264180 \u00b5s CPU/job. Require hosted median \u226523,500, minimum \u226516,000, spread \u22641.55 and no split at 20,000 jobs."
      ],
      "instructions": "Keep the pool lock and ordered owner. Bound the scan by accepted rows plus skipped prefix. Measure duplicate lookups and allocations before introducing bounded buffers. Overlap client preparation only when a trace shows idle time and no claim can overtake a rollback.",
      "parallelizable": false
    },
    {
      "id": "T-06",
      "title": "Qualify the ledger alongside the combined revision",
      "implements": [
        "DR-6"
      ],
      "blockedBy": [
        "T-02",
        "T-03",
        "T-04",
        "T-05"
      ],
      "files": [
        "src/Bifrost.Infrastructure/Ledgers/TaskLedger.cs",
        "docs/architecture/benchmarks/2026-12-11-dispatch-bounds.md",
        "CHANGELOG.md"
      ],
      "testFiles": [
        "tests/Bifrost.Infrastructure.Tests/Ledgers/TaskLedgerAllocationTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Allocate under 200 bytes per append with latency under 50 \u00b5s. Preserve hash and replay tests.",
        "Repeat paced and strict controls on the exact combined binaries and retain failure logs."
      ],
      "instructions": "Retain canonical hash inputs and null semantics while reducing allocation. Measure append allocation and latency separately on Azure. Publish the combined decision table for all default and tuned cells.",
      "parallelizable": false
    }
  ],
  "decisions": []
}
```
