# Reduce work per successful three-step workflow

Draft for review. The source baseline is PR #541 at `f38aacb811b25575276444a849bf800acf891775`. The [execution plan](../plans/2026-12-11-postgres-dispatch-optimization.md) defines the workloads, promotion gates and rollback. This proposal leaves public API and database durability settings unchanged.

## Design & Rationale

### Problem Statement

Phase 6 requires faster durable completion in both transports. The Azure diagnostics found 6,144 effect reads and 2,048 deployment reads for 2,048 HTTP/2 runs. Run documents and allocator intent writes dominate WAL. The workflow graph remains portable and each step retains its own recovery point.

### Chosen Approach

Use matched controls on an isolated Azure Visual Studio Enterprise VM. Separate diagnostics from timed results. Preserve the existing path when an experiment fails its correctness or performance tests.

### DR-1: Verify the durable stop condition and attribute WAL

Time 16 producers from first submission through durable terminal success in a fresh database. Exclude 64 warm-up runs. Count step outcomes and verify successful terminal run records independently. Capture LSNs only for diagnostics, attribute each record once, separate unknown bytes and reconcile with top-level counters.

**Acceptance criteria**

- Reject partial, failed or excess terminal counts. Historical step-only rows remain explicitly unverified.
- Report five individual rates, median, range, spread, CPU, WAL, statements and steps per second for each transport at 2,048 and 20,000 runs.

### DR-2: Group concurrent server reads without caching a safety decision

Close each bounded group before opening its database snapshot. Query unconfirmed permits by tenant, invocation and work ID with an ordinal per waiter. Coalesce deployment refresh only for concurrent callers of the same tenant before the query starts. Preserve transaction-local checks, cancellation isolation, drain visibility and fail-closed behavior. Evaluate each change independently.

**Acceptance criteria**

- Cover duplicate keys, unrelated tenants, cancelled waiters, database faults and a newly recorded permit or draining deployment between two reads.
- Compare unchanged dwell at 100, 1,000 and 4,000/s. At 1,000/s require p50 ≤8 ms and p99 ≤22 ms with zero saturated rounds.

### DR-3: Share durable transition operations and reduce redundant writes

Map equivalent generation, lease, outcome and next-step operations to set-based batches. Share only transitions with matching fences. Keep transport-specific document and outbox writes inside their existing transactions. Measure lossless intermediate deltas separately from removal of redundant empty memo or open-work writes. Use the prior representation when replay or recovery cannot reconstruct the same history.

**Acceptance criteria**

- Compare retry, cancellation, stale lease, process death after each step, outbox redelivery, mixed-version replay, terminal state and emitted effects.
- At each depth require both medians above 2,500 completed workflows/s, embedded above HTTP/2, HTTP/2 spread ≤1.6 and both below 7,500 WAL bytes per success. Aim for 4,000 embedded, 3,333 HTTP/2 and at most one statement per run.

### Integration Points

U-1 keeps durable coordination in PostgreSQL, Marten and Wolverine. U-7 protects immutable workflow state. U-9 requires separate API review before exposing a new switch. No change may acknowledge uncommitted work, change an existing migration or require the library to set cluster parameters.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Verify the durable stop condition and attribute WAL",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "verification/benchmarks/postgres-dispatch/Shared/BenchWal.cs",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/BenchFlow.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/BifrostServerBench.csproj",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/BifrostWorkflowBench.csproj",
        "verification/benchmarks/postgres-dispatch/BifrostBench/BifrostBench.csproj",
        "verification/benchmarks/postgres-dispatch/compare.py",
        "verification/benchmarks/postgres-dispatch/README.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "Reject partial, failed or excess terminal counts. Historical step-only rows remain explicitly unverified.",
        "Report five individual rates, median, range, spread, CPU, WAL, statements and steps per second for each transport at 2,048 and 20,000 runs."
      ],
      "instructions": "Time 16 producers from first submission through durable terminal success in a fresh database. Exclude 64 warm-up runs. Count step outcomes and verify successful terminal run records independently. Capture LSNs only for diagnostics, attribute each record once, separate unknown bytes and reconcile with top-level counters.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Group concurrent server reads without caching a safety decision",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "src/Bifrost.Server/ServerStepStore.cs",
        "src/Bifrost.Server/ServerDeploymentRegistry.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/ServerRemediationClustersTests.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.cs",
        "tests/Bifrost.Server.Tests/ServerTransportAuthAndFencingTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Cover duplicate keys, unrelated tenants, cancelled waiters, database faults and a newly recorded permit or draining deployment between two reads.",
        "Compare unchanged dwell at 100, 1,000 and 4,000/s. At 1,000/s require p50 \u22648 ms and p99 \u226422 ms with zero saturated rounds."
      ],
      "instructions": "Close each bounded group before opening its database snapshot. Query unconfirmed permits by tenant, invocation and work ID with an ordinal per waiter. Coalesce deployment refresh only for concurrent callers of the same tenant before the query starts. Preserve transaction-local checks, cancellation isolation, drain visibility and fail-closed behavior. Evaluate each change independently.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Share durable transition operations and reduce redundant writes",
      "implements": [
        "DR-3"
      ],
      "blockedBy": [
        "T-01",
        "T-02"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableStartBatch.cs",
        "src/Bifrost.Durable/Workflow/DurableCompletionBatch.cs",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "src/Bifrost.Durable/Workflow/MartenBatchDocumentWriter.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/DurableFusionOptimizationTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.ContinuationFusion.cs",
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.RecoveryEffects.cs",
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Compare retry, cancellation, stale lease, process death after each step, outbox redelivery, mixed-version replay, terminal state and emitted effects.",
        "At each depth require both medians above 2,500 completed workflows/s, embedded above HTTP/2, HTTP/2 spread \u22641.6 and both below 7,500 WAL bytes per success. Aim for 4,000 embedded, 3,333 HTTP/2 and at most one statement per run."
      ],
      "instructions": "Map equivalent generation, lease, outcome and next-step operations to set-based batches. Share only transitions with matching fences. Keep transport-specific document and outbox writes inside their existing transactions. Measure lossless intermediate deltas separately from removal of redundant empty memo or open-work writes. Use the prior representation when replay or recovery cannot reconstruct the same history.",
      "parallelizable": false
    }
  ],
  "decisions": []
}
```
