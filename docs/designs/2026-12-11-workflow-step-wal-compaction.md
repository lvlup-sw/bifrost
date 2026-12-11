# Workflow step WAL compaction

Date: 2026-12-11. Issue: lvlup-sw/bifrost#525, item 4. Base: the 4.2.0 stack (PR #531, `claude/project-thread-tylt5x`).

## Problem

A three-step `Bifrost.Server` workflow writes about 13.3 KB of WAL per run on the local profile of the base commit
(the published 4.2.0 number is 12,992.6 B/run). Restate writes about 2.8 KB. The issue asks for less than
7,500 B/run (2.5 KB/step).

`BIFROST_BENCH_WAL=1` on the base commit, 2,048 runs, splits the WAL per run as follows (bytes, rounded):

| Source | B/run | Why |
|---|---:|---|
| `intent` heap insert | 3,480 | One row per step. The `payload` text is 916 B, and most of it copies data that the checkpoint holds. |
| `intent` indexes (5) | 2,350 | Allocator indexes. Each step inserts one entry in each. |
| `workflow_checkpoint` heap and key | 2,510 | One row per step with the state, the loop counters and the staged dispatch. |
| `workflow_run` indexes | 1,600 | Every step update writes `updated_at`, an indexed column, so no update is HOT. Each update adds an entry to all three indexes. |
| `workflow_run` heap | 1,735 | The start insert and one update per step. Each copy holds the full state again. |
| `open_work` | 910 | Pool slot accounting for each step lease. |
| Other | ~700 | `HEAP_CONFIRM` of speculative inserts, row locks (`generation FOR SHARE`, 162 B/run), commits. |

So the state of a step is written three times in one transaction: in the run row, in the checkpoint, and in the
intent payload. The run row also pays three index entries per step for a timestamp.

## Scope

This change compacts the `Bifrost.Server` workflow tables and the intent payload that the server writes. It does
not change the allocator schema (`intent` indexes, `open_work`), because standalone jobs and the embedded
runtime share them. It does not move embedded `bifrost-workflow` onto the server kernel (D-1, #533). The allocator rows per step are #534 (D-3).

`Bifrost.Server` is new in 4.2.0 and has not shipped. Its tables and its stored payload have no released data, so
this change edits the schema in place and needs no data migration (U-9: no compatibility shim).

## Design & Rationale

### DR-1 WAL profile for the workflow benches

Source: issue #525 item 4, remediation 2 ("Profile `bifrost-server-workflow` with `BIFROST_BENCH_WAL=1`").
`BifrostServerBench` and `BifrostWorkflowBench` print the WAL of the timed window by relation and record type when
`BIFROST_BENCH_WAL=1`, through one shared `Shared/BenchWal.cs` (`pg_walinspect`). The default output stays the same. `BifrostWorkflowBench` also gets the `onReviewRequired` reducers that BF113 now asks for, so it builds again.

### DR-2 A step intent stores a pointer, not a copy

Source: issue #525 item 4, remediation 2 ("delta/cursor step journaling").
A `workflow-step` intent that the server writes stores only what locates its checkpoint: the kind, the workflow name,
version and scope, the generation, the checkpoint revision, the deployment, the graph digest, the job name and
version, the operation key and the effect scope. It does not store the state, the loop counters, the step input or
the continuation context. The host that writes the intent keeps the full step in memory (at most 65,536 steps) until
it claims the intent, so a local claim reads nothing. A claim on another host, after a restart, or past the memory
limit rebuilds the step from the checkpoint at `(tenant, workflow, version, scope, revision)`. If that checkpoint is
missing or has another generation, the claim runs no handler and fails the step with the reason
`StepCheckpointSuperseded`. A worker lease cannot record supersession, and in a real rewind the operator has already
superseded the intent, so that completion changes nothing. Every writer of a step intent
writes its checkpoint first or in the same transaction, so a live intent always has its checkpoint.

### DR-3 HOT run-row progression

Source: issue #525 item 4, remediation 2 ("compact intermediate non-terminal step transitions").
A non-terminal step update of `workflow_run` changes no indexed column, so PostgreSQL applies it as a HOT update in
the page slack that `fillfactor = 50` keeps. The workflow-list index keys on `started_at`, which never changes, and
inspection lists runs newest-started first (D-2). `status` changes only at the terminal transition, so
`workflow_run_running_idx` still matches.

### DR-4 The run row does not copy checkpointed state

Source: issue #525 item 4, remediation 2.
The run row has no `loop_iterations` column: nothing read it. The batched start, the batched continuation and the
fused handoff write `state_envelope = NULL` when they write the checkpoint of the same revision. Readers take the
state from the checkpoint at the current revision when the row holds none: the snapshot, the deployment
state-schema scan, and the three updates that move the revision without a checkpoint (quarantine on recovery,
quarantine on review, mark failed), which copy the checkpointed state into the row first. A snapshot that a caller
gets holds the same state as before.

### DR-5 Workflow JSON as text

Source: the profile above (the checkpoint and run rows).
`state_envelope`, `loop_iterations` and `staged_dispatch` are `text`, not `jsonb`. The server writes and reads them
only as whole documents, and the compact UTF-8 text is about a third smaller than the `jsonb` encoding of these
small documents. The deployment state-schema scan casts to `jsonb` where it reads a field. `visited_nodes` stays
`jsonb` because the server appends to it in SQL.

### DR-6 Measured relative reduction

Source: issue #525 item 4, acceptance gate.
On the same host, `bifrost-server-workflow` at 2,048 runs writes at least 20% less WAL per run than the base commit,
with no lower runs/s, in a 3-round median. The PR reports relative numbers only, and the remaining allocator share of
the WAL by relation, as evidence for the follow-up that targets 7,500 B/run (D-3). The generation `FOR SHARE` lock
in the fused handoff stays: the resume verb advances the generation before it locks the run row.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5", "DR-6"],
  "tasks": [
    {
      "id": "T-01",
      "title": "WAL profile by relation in the workflow benches",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "verification/benchmarks/postgres-dispatch/Shared/BenchWal.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/BifrostServerBench.csproj",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/BifrostWorkflowBench.csproj",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/BenchFlow.cs",
        "verification/benchmarks/postgres-dispatch/README.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "unit",
      "acceptance": ["With BIFROST_BENCH_WAL=1 each workflow bench prints WAL bytes per run by relation and record type; without it the CSV output is unchanged."],
      "instructions": "Build both benches and run one cell of each with and without the variable.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Compact the server workflow write path",
      "implements": ["DR-2", "DR-3", "DR-4", "DR-5"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.StepPayload.cs",
        "src/Bifrost.Server/ServerDeploymentRegistry.cs",
        "scripts/ci/schema-ownership.expected"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/ServerWorkflowCompactionTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A stored workflow-step intent payload holds no state, loop counters, input or continuation context.",
        "A step claimed outside the fused path, a recovered step and a job status read see the same step as before.",
        "Rebuilding a stored step whose checkpoint is missing or has another generation returns nothing, so the claim runs no handler and fails closed.",
        "A non-terminal step transition is a HOT update of workflow_run (n_tup_hot_upd grows with n_tup_upd).",
        "Workflow snapshots, recovery and the deployment state-schema scan return the same values as before.",
        "A quarantined or failed run keeps the state of its last checkpoint in its snapshot.",
        "The existing Bifrost.Server.Tests suite passes."
      ],
      "instructions": "Run against a real PostgreSQL 16. Compare snapshots before and after with a fixed workflow; read pg_stat_user_tables for the HOT check.",
      "parallelizable": true
    },
    {
      "id": "T-03",
      "title": "Measure and record the relative WAL reduction",
      "implements": ["DR-6"],
      "blockedBy": ["T-01", "T-02"],
      "files": [
        "docs/architecture/benchmarks/theoretical-performance-bounds.md"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "acceptance",
      "acceptance": ["bifrost-server-workflow at 2,048 runs writes at least 20% less WAL per run than the base commit on the same host, with no lower runs/s, in a 3-round median."],
      "instructions": "Run base and head on the same host and PostgreSQL settings; record relative numbers and the remaining WAL by relation.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1", "question": "Embedded bifrost-workflow on the server kernel: in this PR, or a follow-up?",
      "default": "Follow-up: a separate design and PR, because it replaces the Marten run documents of the embedded coordinator.",
      "status": "answered", "answer": "A: follow-up PR, filed as #533.", "tier": "fork", "appliesTo": ["DR-6"], "round": 1,
      "contrast": { "input": "Issue #525 item 4 asks for both WAL compaction and embedded unification.", "optionA": "This PR compacts the server kernel only; unification gets its own design.", "optionB": "This PR also moves the embedded coordinator's persistence onto the server tables.", "frame": "scope" }
    },
    {
      "id": "D-2", "question": "Workflow list order once updated_at leaves the index?",
      "default": "Index and list by started_at, newest first.",
      "status": "answered", "answer": "A: index and list by started_at.", "tier": "fork", "appliesTo": ["DR-3"], "round": 1,
      "contrast": { "input": "Inspection lists runs of one workflow ORDER BY updated_at DESC LIMIT n.", "optionA": "Index (workflow_name, workflow_version, started_at DESC) and list by started_at.", "optionB": "Keep updated_at order with no index on it; the list sorts every run of the workflow.", "frame": "behavior" }
    },
    {
      "id": "D-3", "question": "Gate for this PR: server-table compaction, or also the allocator rows per step?",
      "default": "Server tables only, at least 20% less WAL; the allocator share goes to a follow-up with this profile as evidence.",
      "status": "answered", "answer": "A: server tables only; the allocator rows are #534.", "tier": "fork", "appliesTo": ["DR-6"], "round": 1,
      "contrast": { "input": "About 3.3 KB/run of the remaining WAL is intent indexes and open_work, shared with standalone jobs.", "optionA": "Stop at the server tables in this PR.", "optionB": "Also reuse one allocator intent per run across fused steps to chase 7,500 B/run.", "frame": "scope" }
    },
    {
      "id": "D-4", "question": "Where does the full step come from when a compact intent is claimed?",
      "default": "From the writing host's memory when it has the step, else one primary-key read of the checkpoint.",
      "status": "delegated", "tier": "delegated", "appliesTo": ["DR-2"], "round": 1
    }
  ]
}
```
