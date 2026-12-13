# Caller-owned attempt completion

Issue: [lvlup-sw/bifrost#337](https://github.com/lvlup-sw/bifrost/issues/337), "Support caller-owned PostgreSQL
transactions for attempt completion". Target: 4.1.0 (GA).

## Design & Rationale

### Problem Statement

A trusted host that shares the durable database, such as the PR delivery steward, completes an attempt with
`DurableOutcomeWriter.CompleteAsync` and then writes its own follow-up record or message. These are two
transactions. A crash between them leaves a terminal outcome with no follow-up, or a follow-up for an outcome that
rolled back. The host also cannot tell, inside its own transaction, whether the worker lease was still valid.

Admission (#382, `IPostgresRemoteJobAdmission.SubmitAsync(transaction, ...)`) and workflow start (#386,
`DurableWorkflowClient.StartWorkflowAsync(..., transaction)`) already run inside a caller-owned transaction through
`WorkflowTransactions.ExecuteInCallerTransactionAsync`. Completion is the remaining half.

### Chosen Approach

Add one public overload to `DurableOutcomeWriter`:

```csharp
public Task<PostgresOutcomeCompletion> CompleteAsync(
    NpgsqlTransaction transaction, DispatchAddress address, Guid workId, Guid leaseId, AllocationOutcome outcome,
    DurableTypedResult? result = null, CancellationToken cancellationToken = default);

public sealed record PostgresOutcomeCompletion(OutcomeResult Outcome, CallerTransactionCommit Commit)
{
    public bool IsRecorded { get; } // Outcome.Status is Applied or Duplicate
}
```

The overload runs the existing `WriteInTransactionAsync` body through `ExecuteInCallerTransactionAsync`. It reuses
the same lease fence (`CompleteLockedScopeAsync`), result validation, inference rule, result document, capacity
wake and `DurableOutcomeMessage` staging. It does not use the completion batch, because a batch owns its own
transaction.

### DR-1: Complete an attempt in a transaction the caller owns

Source: #337 Outcome and Scope bullets 1 and 3.

**Acceptance criteria:**
- Given an open read-committed transaction on the durable database
  When the host calls the overload with the active lease and a valid result
  Then the outcome, result document and outcome notice are staged in that transaction, and Bifrost does not
  commit, roll back or dispose the transaction or its connection.
- Given a serializable transaction, a completed transaction, a transaction on another database, or a host with a
  recovery session
  When the host calls the overload
  Then it throws `InvalidOperationException` before any write.
- The existing `CompleteAsync` without a transaction keeps its signature, its own transaction and its batch path.

### DR-2: Commit or roll back together with the host record

Source: #337 Acceptance bullet 1.

**Acceptance criteria:**
- Given a completion and a host record in one caller transaction
  When the caller rolls back
  Then no outcome revision, result document, outcome notice or host record is visible, and the same lease can
  still complete.
- When the caller commits and calls `Commit.AfterCommitAsync()`
  Then the outcome, the result document, one outcome notice and the host record are all visible, and the workflow
  resumes from the notice.

### DR-3: A stale lease never records a terminal outcome

Source: #337 Scope bullet 2 and Acceptance bullet 2.

**Acceptance criteria:**
- Given an expired or replaced lease
  When the host calls the overload
  Then the status is `Stale`, `IsRecorded` is false, and no outcome, result document or outcome notice is staged.
- Given many caller-owned completions that race lease expiry and reclaim by another worker
  When all transactions finish
  Then each work item has at most one terminal outcome, and no outcome notice comes from an expired lease.

### DR-4: Both entry points agree, including retries

Source: #337 Acceptance bullet 3.

**Acceptance criteria:**
- Given an outcome committed through either entry point
  When the host retries the same completion through the other entry point (the ambiguous-commit retry)
  Then the status is `Duplicate` with the same receipt, and no second notice or result document is written.
- The existing HTTP and standalone completion tests still pass.

### DR-5: Document the contract

Source: #337 Scope bullet 4.

**Acceptance criteria:**
- The XML docs and the platform architecture reference state lifetime (caller owns the transaction), concurrency
  (one call per transaction at a time, row lock held until commit), isolation (read committed), the minimum
  database grants (the same as the durable store role), and that the host checks `IsRecorded` before it writes a
  success follow-up and makes that follow-up idempotent across `Duplicate` retries.
- `PublicAPI.Unshipped.txt` and the `[Unreleased]` CHANGELOG section list the new surface.

### Technical Design

- `WorkflowTransactions.ExecuteInCallerTransactionAsync` and `ValidateCallerTransaction` become generic over the
  step. Their refusal messages name a caller-owned transaction, not only admission.
- `DurableOutcomeWriter` gets a private `StageCompletion` delegate shared by both overloads, so one body holds the
  completion rules.
- The lease fence is the existing `UPDATE ... WHERE lease_id = $n AND lease_expires_at > clock_timestamp()`. The
  update takes the intent row lock, so a reclaim waits for the caller's commit or rollback and then sees the
  committed state. A host that holds its transaction open past the lease therefore blocks reclaim; this is
  documented.
- Telemetry uses `DurableExecutionTelemetry.ObserveOutcomeAsync` like the existing path.

### Integration Points

The steward and other trusted hosts call the overload from their own `NpgsqlConnection`. HTTP worker completion and
the supervisor keep using the existing overload. Core contracts in `Bifrost` gain nothing: the overload is in
`Bifrost.Durable`, which already depends on Npgsql.

### Alternatives considered

- A separate `IPostgresOutcomeCompletion` interface like `IPostgresRemoteJobAdmission`. Rejected: completion has
  no remote-principal surface, and `DurableOutcomeWriter` is already the public, DI-registered completion type.
- Throwing on `Stale` so a careless host cannot commit a success follow-up. Rejected: it differs from the existing
  overload, and a host that catches the exception still owns the decision. `IsRecorded` makes the check one line.
- Caller-owned `DecideAsync` and effect-bound completion. Out of scope for #337; they stay internal or standalone.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Add the caller-owned completion overload",
      "implements": ["DR-1", "DR-5"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableOutcomeWriter.cs",
        "src/Bifrost.Durable/Workflow/WorkflowTransactions.CallerOwned.cs",
        "src/Bifrost.Durable/PublicAPI/net10.0/PublicAPI.Unshipped.txt",
        "src/Bifrost.Durable/PublicAPI/net11.0/PublicAPI.Unshipped.txt",
        "docs/src/content/docs/reference/platform-architecture.md",
        "CHANGELOG.md"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerCompletion.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The overload stages outcome, result and notice in the caller transaction and never commits, rolls back or disposes it.",
        "Serializable, completed, foreign-database and recovery-protected transactions are refused before any write.",
        "The existing CompleteAsync overload keeps its signature, own transaction and batch path."
      ],
      "instructions": "Route the existing WriteInTransactionAsync body through ExecuteInCallerTransactionAsync. Test against real PostgreSQL with BIFROST_ALLOCATION_TEST_CONN.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Prove rollback, stale-lease races and retry agreement",
      "implements": ["DR-2", "DR-3", "DR-4"],
      "blockedBy": ["T-01"],
      "files": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerCompletionRaces.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CallerCompletionRaces.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A rollback after completion leaves no outcome, result, notice or host record, and the lease can complete again.",
        "A commit makes outcome, result, one notice and the host record visible together, and the run resumes.",
        "Racing completions against lease expiry and reclaim give at most one terminal outcome per work item and zero notices from an expired lease.",
        "A retry through either entry point after a commit through the other returns Duplicate with the same receipt and no second notice."
      ],
      "instructions": "Use temp host tables and count msg.wolverine_outgoing_envelopes for DurableOutcomeMessage. Run the race several rounds with concurrent connections.",
      "parallelizable": false
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "Completion overload result: a named record PostgresOutcomeCompletion(Outcome, Commit), or a tuple like StartWorkflowAsync?", "default": "A named record, like PostgresRemoteJobAdmission (U-9, FDG avoids tuples in public API).", "status": "approved", "tier": "recommended", "appliesTo": ["DR-1"], "round": 1 },
    { "id": "D-2", "question": "Stale or conflicting completion in a caller transaction: return the status, or throw?", "default": "Return the status like the existing overload, and add IsRecorded so the host checks it in one line.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-3"], "round": 1 },
    { "id": "D-3", "question": "Retry after an ambiguous commit: is Duplicate a recorded completion for the host?", "default": "Yes. IsRecorded is true for Duplicate, and the docs tell the host to make its follow-up idempotent.", "status": "approved", "tier": "recommended", "appliesTo": ["DR-4"], "round": 1 },
    { "id": "D-4", "question": "Parameter order of the overload: mirror the existing CompleteAsync (workId, leaseId), or introduce a typed claim now?", "default": "Mirror the existing overload. The #449 API-break pass changes both overloads together if it changes one.", "status": "approved", "tier": "recommended", "appliesTo": ["T-01"], "round": 1 },
    { "id": "D-5", "question": "Helper names, test layout and doc placement.", "default": "The builder chooses.", "status": "delegated", "appliesTo": ["T-01", "T-02"], "round": 1 }
  ]
}
```
