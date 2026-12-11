# Append to a task ledger without a hash string

Date: 2026-12-11. Status: proposed. Source: [issue #525, item 6](https://github.com/lvlup-sw/bifrost/issues/525) ("In-Memory `Ledger Append` Allocation Target"). Base: `claude/project-thread-tylt5x` at aec0c42.

## Design & Rationale

### Problem Statement

`docs/architecture/benchmarks/PERFORMANCE.md` keeps one row that misses its optimized target: ledger append allocation, 443 B against `< 200 B`. A fresh run of `LedgerAllocationBenchmarks` (BenchmarkDotNet `MemoryDiagnoser`, .NET 10) on the base gives these figures. They are the same at 10, 100 and 1,000 existing entries:

| Operation | Allocated per append |
|---|---|
| `ProgressLedger.WithEntry` | 120 B |
| `TaskLedger.WithTask` | 288 B |

`ProgressLedger` already meets the target. `TaskLedger.WithTask` allocates the new ledger object, the new `ChunkedAppendList` node, and a 64-character hexadecimal `ContentHash` string. The string is 152 B, more than half of the append. Most callers never read the hash of an intermediate ledger.

The invariants that apply: **U-7** (immutable record state: an append returns a new ledger and never changes its input) and **U-9** (no public API change; `Bifrost.Infrastructure` keeps its surface).

### DR-1: An append keeps the content digest inline and makes the hash text on first read

Source: issue #525 item 6, "Pool or value-type the per-append ledger entry / metadata wrapper allocation"; `src/Bifrost.Infrastructure/Ledgers/TaskLedger.cs` `WithTask`, `WithUpdatedTask`, `Create`, `ComputeContentHash`, `VerifyIntegrity`.

`Create`, `WithTask` and `WithUpdatedTask` compute the same length-prefixed UTF-8 SHA-256 digest as now, at the same time as now, into a 32-byte inline value type in the ledger object. `ContentHash` keeps its public shape (`required string`, `get`, `init`). Its getter makes the lowercase hexadecimal text from the inline digest on the first read and keeps it. A value that a caller sets with `init` or `with` always wins over the inline digest.

The digest is computed eagerly, not lazily, on purpose. A `with { Tasks = ... }` copy carries the digest of the original content, so `VerifyIntegrity` still detects the replaced tasks, also when nobody read the hash before the copy. A lazy hash would describe the replaced tasks and hide the tampering.

`VerifyIntegrity` keeps its fast path: when the request and task references are the ones the digest was computed for, it compares the digest with no allocation. Otherwise it recomputes, as now. `ComputeContentHash` stays and returns the same text.

**Acceptance criteria:**
- Given a ledger with 100 tasks after warm-up, when `WithTask` appends one task, then the calling thread allocates less than 200 bytes.
- Given an appended ledger, when `ContentHash` is read, then it equals `ComputeContentHash` of the same request and tasks, and `VerifyIntegrity` returns true.
- Given an appended ledger whose tasks are replaced with `with` before anyone reads its hash, when `VerifyIntegrity` runs, then it returns false.
- Given an appended ledger whose `ContentHash` is set with `with` to a wrong value, when it is read, then it returns that value and `VerifyIntegrity` returns false.
- Given the existing `Bifrost.Infrastructure.Tests` suite, when it runs, then every test passes, including the hashing parity and the zero-allocation `VerifyIntegrity` tests.

### DR-2: The performance table shows the measured append allocation

Source: issue #525 item 6, "turn every row in `PERFORMANCE.md` green"; `docs/architecture/benchmarks/PERFORMANCE.md`.

The ledger append allocation row shows the measured `TaskLedger.WithTask` figure and a ✓. The Ledger Operations section lists the per-operation allocation with its date. Allocated bytes do not depend on the host, so the local measurement is valid for this row.

**Acceptance criteria:**
- Given `LedgerAllocationBenchmarks` after the change, when it runs with `MemoryDiagnoser`, then both append benchmarks report less than 200 B per operation, and `PERFORMANCE.md` states those figures.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2"],
  "tasks": [
    {
      "id": "T-1",
      "title": "Keep the task ledger digest inline and make the hash text on first read",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": ["src/Bifrost.Infrastructure/Ledgers/TaskLedger.cs"],
      "testFiles": ["tests/Bifrost.Infrastructure.Tests/Ledgers/TaskLedgerAllocationTests.cs"],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": [
        "WithTask on a warm 100-task ledger allocates less than 200 bytes on the calling thread.",
        "ContentHash of an appended ledger equals ComputeContentHash of the same content, and VerifyIntegrity returns true.",
        "Replacing the tasks with a with-expression before any hash read makes VerifyIntegrity return false.",
        "A caller-set ContentHash wins over the inline digest and a wrong value fails VerifyIntegrity.",
        "The whole Bifrost.Infrastructure.Tests suite passes."
      ],
      "instructions": "Run dotnet run -c Release --project tests/Bifrost.Infrastructure.Tests and record the totals.",
      "parallelizable": false
    },
    {
      "id": "T-2",
      "title": "Record the measured ledger append allocation",
      "implements": ["DR-2"],
      "blockedBy": ["T-1"],
      "files": ["docs/architecture/benchmarks/PERFORMANCE.md"],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": ["LedgerAllocationBenchmarks reports less than 200 B per append for both ledgers, and PERFORMANCE.md states the figures."],
      "instructions": "Run dotnet run -c Release --project src/Bifrost.Benchmarks -- --filter '*LedgerAllocationBenchmarks*' --job short --memory and copy BytesAllocatedPerOperation from the JSON report.",
      "parallelizable": false
    }
  ],
  "decisions": [
    { "id": "D-1", "question": "Task ledger hash: compute the digest at append time or on first read?", "default": "At append time, kept inline as 32 bytes, so a with-copy keeps the digest of the original content and tampering stays detectable.", "status": "approved", "tier": "recommended", "contrast": { "input": "ledger.WithTask(t) with { Tasks = other } before any ContentHash read", "optionA": "Eager inline digest: VerifyIntegrity returns false.", "optionB": "Lazy digest: VerifyIntegrity would hash the replaced tasks and return true.", "frame": "integrity" }, "appliesTo": ["DR-1"], "round": 1 }
  ]
}
```
