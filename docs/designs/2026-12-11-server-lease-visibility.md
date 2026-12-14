# Commit the server lease before starting an HTTP/2 handler

Draft for review. The source baseline is PR #541 at `f38aacb811b25575276444a849bf800acf891775`. The [execution plan](../plans/2026-12-11-postgres-dispatch-optimization.md) defines the workloads, promotion gates and rollback. This proposal leaves public API and database durability settings unchanged.

## Design & Rationale

### Problem Statement

The first revised 20,000-run HTTP/2 measurement left run-19503 at step 1. Its intent was successful while its run and checkpoint were still at revision 1. No open or pending work remained. The FIFO wake path can invoke a handler before its claim commits. A continuation that reads from another session can then miss the lease. Recovery sees an existing operation and skips admission. This is a causal hypothesis to reproduce independently of the throughput measurement.

### Chosen Approach

Use matched controls on an isolated Azure Visual Studio Enterprise VM. Separate diagnostics from timed results. Preserve the existing path when an experiment fails its correctness or performance tests.

### DR-1: Require a visible committed lease for server execution

Set an internal requirement on the server dispatcher. Route its empty-window wakes through the ordinary synchronous-commit grant before calling the handler. Preserve inline execution on eligible embedded workloads. Prove visibility on a second connection at handler entry. Preserve generation, work ID, expiry and lease checks for all continuations.

**Acceptance criteria**

- The existing path must reproduce an invisible lease in a deterministic control. The server path must observe its own lease before any remote effect or continuation.
- Exercise idle wakes, continuous traffic, startup and restart. Reconcile all three step outcomes and terminal run counts at both depths.

### DR-2: Handle a previously stranded success without executing the handler twice

Identify an unchanged running revision whose matching intent has already succeeded. Cross-check operation key, scope, identity, expected revision, generation and effect provenance. Recover only from authenticated durable information sufficient to reconstruct the continuation. If that information is missing or an effect is uncertain, quarantine with operator evidence. Do not infer success for the remaining steps. Recheck the revision under lock so competing sweepers cannot both advance it.

**Acceptance criteria**

- Restore a copy of the observed state. Verify exactly one recovery decision and no duplicate handler, effect or reservation after restart.
- Leave superseded generations and already advanced runs untouched. Exercise unknown results, stale leases, competing sweepers and cancellation.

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
      "title": "Require a visible committed lease for server execution",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Server/BifrostServerRegistration.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.WarmDispatch.cs",
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The existing path must reproduce an invisible lease in a deterministic control. The server path must observe its own lease before any remote effect or continuation.",
        "Exercise idle wakes, continuous traffic, startup and restart. Reconcile all three step outcomes and terminal run counts at both depths."
      ],
      "instructions": "Set an internal requirement on the server dispatcher. Route its empty-window wakes through the ordinary synchronous-commit grant before calling the handler. Preserve inline execution on eligible embedded workloads. Prove visibility on a second connection at handler entry. Preserve generation, work ID, expiry and lease checks for all continuations.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Handle a previously stranded success without executing the handler twice",
      "implements": [
        "DR-2"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs",
        "tests/Bifrost.Server.Tests/ServerTransportAuthAndFencingTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Restore a copy of the observed state. Verify exactly one recovery decision and no duplicate handler, effect or reservation after restart.",
        "Leave superseded generations and already advanced runs untouched. Exercise unknown results, stale leases, competing sweepers and cancellation."
      ],
      "instructions": "Identify an unchanged running revision whose matching intent has already succeeded. Cross-check operation key, scope, identity, expected revision, generation and effect provenance. Recover only from authenticated durable information sufficient to reconstruct the continuation. If that information is missing or an effect is uncertain, quarantine with operator evidence. Do not infer success for the remaining steps. Recheck the revision under lock so competing sweepers cannot both advance it.",
      "parallelizable": false
    }
  ],
  "decisions": []
}
```
