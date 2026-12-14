# Compare dispatch and workflow completion across six engines

Draft for review. The source baseline is PR #541 at `f38aacb811b25575276444a849bf800acf891775`. The [execution plan](../plans/2026-12-11-postgres-dispatch-optimization.md) defines the workloads, promotion gates and rollback. This proposal leaves public API and database durability settings unchanged.

## Design & Rationale

### Problem Statement

Phase 7 requires symmetric policy and depth controls. Both the issue reference and PR use a FIFO-only default server registration. Sending a fairness key alone cannot establish a capped fairness comparison. The existing site discards workflow cells.

### Chosen Approach

Use matched controls on an isolated Azure Visual Studio Enterprise VM. Separate diagnostics from timed results. Preserve the existing path when an experiment fails its correctness or performance tests.

### DR-1: Verify actual concurrency caps before comparing keyed HTTP/2

Use an isolated benchmark configuration for the server dispatcher, admission and recovery paths. Require eight keys in round-robin order, a pool of 128 and at most 32 active leases per key. Preserve the normal FIFO default. Validate occupancy and terminal success from the store. Mark a reference without configurable policy as unsupported. Never label FIFO as keyed.

**Acceptance criteria**

- Test idle and competing keys, key saturation, retries and mixed tenants. Reconcile the full durable outcome census.
- Match the Restate keyed rules and retain the same HTTP/2 worker, CPU pinning and storage policy.

### DR-2: Publish separate dispatch and completed workflow results

Use five interleaved rounds for the reference e9d5dd90f9150188a48677b206b167391c530c72 and again for the stabilized candidate. Retain per-round counters, host details, overrides, versions and failures. Rebuild site data from the verified session. Preserve prior datasets and label live submissions separately from parked workloads.

**Acceptance criteria**

- Cover embedded and HTTP/2 Bifrost, Restate, DBOS, Warp, TickerQ and Hangfire. Verify the workflow depths, keyed latency, units and medians. Exclude saturated or unsupported cells from rankings.
- Run the site build, fast gates, affected suites and crash driver. Verify exported checksums and removal of the dedicated resource group, disks and addresses.

### Integration Points

U-1 keeps durable coordination in PostgreSQL, Marten and Wolverine. U-7 protects immutable workflow state. U-9 requires separate API review before exposing a new switch. No change may acknowledge uncommitted work, change an existing migration or require the library to set cluster parameters.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Verify actual concurrency caps before comparing keyed HTTP/2",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Server/BifrostServerOptions.cs",
        "src/Bifrost.Server/BifrostServerRegistration.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/ExternalSchedulersBench/RestateBenchRunner.cs",
        "verification/benchmarks/postgres-dispatch/compare.py"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/BifrostServerTests.cs",
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Test idle and competing keys, key saturation, retries and mixed tenants. Reconcile the full durable outcome census.",
        "Match the Restate keyed rules and retain the same HTTP/2 worker, CPU pinning and storage policy."
      ],
      "instructions": "Use an isolated benchmark configuration for the server dispatcher, admission and recovery paths. Require eight keys in round-robin order, a pool of 128 and at most 32 active leases per key. Preserve the normal FIFO default. Validate occupancy and terminal success from the store. Mark a reference without configurable policy as unsupported. Never label FIFO as keyed.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Publish separate dispatch and completed workflow results",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "verification/benchmarks/postgres-dispatch/compare.py",
        "verification/benchmarks/postgres-dispatch/README.md",
        "scripts/benchmarks/postgres-dispatch-site-data.py",
        "benchmarks/src/data/migration-replay.json",
        "benchmarks/src/lib/types.ts",
        "benchmarks/src/components/AllResultsTable.astro",
        "benchmarks/src/pages/index.astro",
        "docs/architecture/benchmarks/PERFORMANCE.md",
        "docs/architecture/benchmarks/theoretical-performance-bounds.md",
        "docs/architecture/benchmarks/postgres-dispatch-comparison.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": [
        "Cover embedded and HTTP/2 Bifrost, Restate, DBOS, Warp, TickerQ and Hangfire. Verify the workflow depths, keyed latency, units and medians. Exclude saturated or unsupported cells from rankings.",
        "Run the site build, fast gates, affected suites and crash driver. Verify exported checksums and removal of the dedicated resource group, disks and addresses."
      ],
      "instructions": "Use five interleaved rounds for the reference e9d5dd90f9150188a48677b206b167391c530c72 and again for the stabilized candidate. Retain per-round counters, host details, overrides, versions and failures. Rebuild site data from the verified session. Preserve prior datasets and label live submissions separately from parked workloads.",
      "parallelizable": false
    }
  ],
  "decisions": []
}
```
