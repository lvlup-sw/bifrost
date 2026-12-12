# Embedded workflows on the shared set-based kernel

Date: 2026-12-11. Status: proposed. Issues: [#533](https://github.com/lvlup-sw/bifrost/issues/533) (primary),
[#534](https://github.com/lvlup-sw/bifrost/issues/534), [#528](https://github.com/lvlup-sw/bifrost/issues/528) (gates),
[#525](https://github.com/lvlup-sw/bifrost/issues/525) §4. Builds on the
[Restate parity roadmap](2026-12-10-restate-parity-roadmap.md) (DR-3, DR-4) and the
[#528 gate campaign plan](../plans/2026-12-11-issue-528-gate-campaign.md). Measured at `1285f3e1`.

## Design & Rationale

### Problem Statement

Embedded `bifrost-workflow` runs are slower than the same workflows on `Bifrost.Server`, which also sends every step
over HTTP/2. The embedded path is limited by the database, and it writes far more per run than the server kernel.

T1 test bed (Azure `Standard_D8ds_v5`, store on 2 vCPUs, worker on 2 vCPUs, fdatasync 35-42 us), gate protocol
(64-run warm-up), `DOTNET_TieredPGO=0`, 3-step workflow, 2,048 runs:

| | Embedded (`DurableCoordinator`) | Server (`ServerWorkflowRuntime`) | v4.2.0 embedded |
|---|---|---|---|
| Runs/s | 1,429 | 1,752 | 898 |
| Store CPU per run | 1.08 ms | 0.54 ms | 1.60 ms |
| Worker CPU per run | 1.18 ms | 0.99 ms | 1.59 ms |
| SQL statements per run | 4.05 | 0.84 | 5.17 |
| WAL per run | 10.5 KB | 6.0 KB | 12.0 KB |

Where the embedded work goes (local store, 512 runs, `pg_walinspect` by relation and `pg_stat_statements`):

| Embedded item per run | WAL | Statements per run |
|---|---|---|
| `mt_doc_workflowvisitdocument` (2 inserts at settlement) | 3.3 KB | 0.23 |
| `mt_doc_workflowrundocument` (insert at start, full upsert at settlement) | 2.6 KB | 0.42 |
| `mt_doc_workflowresultdocument` (3 inserts) | 2.2 KB | 0.38 |
| `workflow_run_cursor` (1 insert, 3 updates) | 1.2 KB | 0.56 |
| `mt_doc_workflowdeliverydocument` | 0.8 KB | 0.18 |
| `bifrost_allocation.intent` (1 carrier row, 1 HOT update) | 1.1 KB | 0.36 (admission and release) |
| `generation` | 0.3 KB | 0.18 |
| `BEGIN` / `COMMIT` / planner pin / pending probe | - | 1.95 |

Statement counts are from a local 2,048-run cell (4.35 per run in total); the T1 cell above ran 4.05.

The server kernel keeps one compact `workflow_run` row per run (HOT-updated in place), appends one
`workflow_checkpoint` row per step, rotates one carrier `intent` row, and commits each phase for many runs in one
`unnest` statement: about 8 runs per start call, 15 hand-offs per hand-off call and 8 runs per finish call on
this bench.

The embedded path also has a visibility gap. Since DR-4 it defers visit documents until the run settles, so a
carried step in flight has no visit document and no allocator row of its own. Status, search, stop, rerun and effect
lookups cannot find it until the run ends.

### Goals and gates

| Gate | Source | Target on T1 | Today |
|---|---|---|---|
| G-WFE | #528 | >= 4.65x v4.2.0 embedded (about 4,180 runs/s) and above G-WFS | 1.59x |
| G-WFE-STMT | #528 | <= 0.20 statements per run | 4.05 |
| #533 | #533 | embedded >= server steps/s, <= 1.0 statement per run | 0.82x, 4.05 |
| G-WFS-WAL | #528 | <= 5,400 B per server run | 6,014 |
| #534 | #534 | < 7,500 B per 3-step run, no new allocator row per step | server 6,014, embedded 10,471 |

At 4,180 runs/s on two store CPUs at about 85% use, store CPU must be at most about 0.41 ms per run; the worker
has the same budget. #533's limits are the first milestone; #528's are the finish line.

Non-goals: changing workflow semantics, the authoring DSL, or the document path for workflows that do not qualify;
latency (G-LAT) and job drain WAL (G-WAL), which have their own items (L1, L2).

### Invariants

- **U-1.** All new tables live in `Bifrost.Durable`'s PostgreSQL store and are written in the same transaction as the
  allocator rows and the Wolverine outbox. No `Saga`, no second store, no Wolverine or Marten reference in
  `src/Bifrost`. The U-1 prose names Marten document storage; it gains one sentence that names the shared kernel
  tables (a priority PR, because it changes `docs/architecture/invariants/`).
- **U-7.** Resident state handed between steps stays an immutable snapshot.
- **U-9.** No shipped type changes shape. `WorkflowRunDocument`, `WorkflowVisitDocument`, `WorkflowResultDocument`
  and the other shipped document types stay, because the document path keeps using them. New types are internal.
- **I-1 to I-4** (roadmap): lease fencing, shared-database admission, PITR and `pg_promote`, and unconfirmed-effect
  quarantine keep their current guarantees.

### Chosen approach

Move the server kernel's persistence into `Bifrost.Durable` as one shared kernel, then run qualifying embedded
workflows on it with an in-process step executor. The document path stays for every workflow that does not qualify
and for every run that started before the upgrade. Then make the kernel cheaper for both runtimes: one statement per
flush, slot hand-over without counter writes, and compact rows.

### DR-1: A shared kernel store in `Bifrost.Durable`

Create a `workflow` store in `Bifrost.Schema` (schema `bifrost_workflow`), with an EF migration and a
`StoreShape.sql` digest like the allocator and effects stores. Today both runtimes create their tables with ad hoc
DDL (`ServerWorkflowRuntime.SchemaSql`, `WorkflowActivationStore`'s cursor DDL), with no version or digest.

The first migration moves the server tables with metadata-only statements (`ALTER TABLE ... SET SCHEMA`, `RENAME`),
so existing server runs keep their rows: `bifrost_server.workflow_run` becomes `bifrost_workflow.run`,
`workflow_checkpoint` becomes `bifrost_workflow.checkpoint`, and `workflow_signal` and `workflow_operator_event`
move with them. `deployment` stays in `bifrost_server`, because it is server-only.

Move the persistence half of `ServerWorkflowRuntime` into an internal `WorkflowKernel` in
`src/Bifrost.Durable/Workflow/Kernel/`: the group-commit statements, the flush lanes, the recovery and
generation-bump SQL, and the checkpoint reader and history synthesis. It takes state as JSON text and returns
`Bifrost.Durable.Allocation` grants, as the statements already do. `Bifrost.Server` keeps the HTTP/2 step executor,
the binding RPC, the deployment registry, the lease and awakeable token codecs, and the wire contract types.
`Bifrost.Durable` does not reference `Bifrost.Platform.Contracts`.

**Acceptance criteria:**
- Given a database with server runs in `bifrost_server.workflow_run`, when the `workflow` store migration runs, then
  the rows are in `bifrost_workflow.run` with the same values, and the server suite passes unchanged.
- Given a host whose `workflow` store shape is unknown, when it starts, then `DurableSchemaPreflight` refuses to start,
  as it does for the other stores.

### DR-2: Which workflows run on the kernel

A workflow runs on the kernel when its compiled graph and routes qualify at start; the run's path is fixed for its
lifetime and recorded on its row. A graph qualifies when every reachable node is a `Dispatch` step, a loop over
dispatch steps, or an `End`, and every step's route passes today's carry rules (`IsCarriable`, `CanCarry`,
`TryGetDirectLeaseDuration`): a direct pool, no fairness key, no relaxed or virtual priority, no external work, no
compensable step, no admission window. Failure and cancel edges are allowed. History recording, a transaction
observer or a recovery session turns the kernel off for that host, as it turns off the fast path today.

Approvals, signals, sleep, child calls, forks and compensation stay on the document path in this design. A later
design can let a kernel run move to documents when it reaches such a node, by writing its visit and run documents
from the run row at that boundary (the deferred projection DR-4 already does at settlement).

**Acceptance criteria:**
- Given a 3-step sequential workflow on a direct pool, when it starts, then its run is a `bifrost_workflow.run` row and
  no Marten run, visit, result or delivery document is written for it.
- Given a workflow with an approval node, when it starts, then it runs on the document path exactly as today.

### DR-3: The embedded executor and continuation

The embedded adapter gives the kernel an in-process step executor (today's `DirectStepExecutionService` runs the
handler) and an in-process continuation planner (today's `TryPlanResidentFastContinuationAsync` evaluates the
compiled bindings). After the kernel commits a transition, the adapter runs the next step from the resident state,
with no reload and no document write. State is serialized once per step with source-generated JSON metadata.

**Acceptance criteria:**
- Given a 3-step kernel run, then it issues no `SELECT` of run or visit state between steps, and each step's input is
  the previous step's committed state.
- Given the same workflow and inputs on the document path and on the kernel, then the final state, outcome and step
  history are equal (differential test).

### DR-4: Visibility, history and readers

Every in-flight kernel step is visible: the run row holds the active step's work id, node and effect scope, and the
carrier `intent` row holds its lease. `ResolveWorkAsync` finds a kernel step through the carrier intent and the run row,
so status, search, stop and rerun work while the step runs, which closes today's gap.

| Reader | Kernel source |
|---|---|
| `IWorkflowInspectionSource` (`PostgresWorkflowInspectionSource`) | `run` row and `checkpoint` rows |
| Work status, outcome and attempt history, search, pool search | carrier `intent` plus `run` row; per-step history synthesized from `checkpoint` rows, as the server does |
| Duplicate-start check | the run key in `run` and in the Marten run document (both, so a document-path run blocks a kernel start of the same identity) |
| Run census, history reader | `run` row |
| Work stop, rerun | `run` row; a rerun of a kernel step starts a document-path rerun visit from the step's checkpoint |
| Recovery snapshot (`RecoveryPostgresSnapshot`) | adds the `workflow` store tables |

Embedded hosts gain the server's operator verbs for kernel runs (pause, resume, rewind) at no extra storage cost,
because the kernel already implements them.

**Acceptance criteria:**
- Given a kernel run with step 2 in flight, when a caller asks for that step's work status, then it gets `Leased`
  with the step's work id, and a stop request reaches it.
- Given a settled kernel run, when its history is read, then it lists the three steps with distinct effect scopes.

### DR-5: One statement per flush

G-WFE-STMT needs at most 0.20 statements per run. A run makes 4 transitions (start, 2 hand-offs, finish), so each
statement must carry at least 20 transitions. The server kernel today spends 0.38 statements per run on its three
phase statements, 0.24 on `BEGIN`/`COMMIT` and 0.26 on the planner pin.

- **One advance statement.** Each flush sends one `unnest` statement with a `kind` column. Data-modifying CTEs apply
  starts, hand-offs, finishes and slot releases together, fenced row by row as today.
- **No explicit transaction.** A single statement is its own transaction. When a flush must send two statements, it
  sends one `NpgsqlBatch` with no `BeginTransaction`, which PostgreSQL runs as one implicit transaction.
- **No pin statement.** The kernel's lanes own their connections. They come from a dedicated `NpgsqlDataSource` built
  from the application's connection string with `Options=-c enable_seqscan=off -c jit=off`, so the settings belong to
  connections nothing else uses. When the application supplies only a data source, the kernel falls back to
  `PlannerPinnedCommand`.
- **Batch size from load, not from waiting.** A lane flushes as soon as the previous flush commits, so batches grow
  with load (the work-conserving rule of #525 §5). At 4,180 runs/s that is 16,700 transitions per second; at 20 per
  statement, one flush every 1.2 ms.

**Acceptance criteria:**
- Given 2,048 runs at the bench's 16 producers, then statements per run are at most 1.0 (#533) after this DR and at
  most 0.20 (#528) at the certification load.
- Given a flush whose advance statement fails, then no row of that flush changed, and every waiter gets the error.

### DR-6: Slot hand-over without counter writes (E7)

Today every admission locks the pool row (`FOR NO KEY UPDATE`) and every release updates its counter through a
trigger; the lock-wait log shows them waiting on each other, and the release statement averages 3.9 ms. In the
advance statement, a finishing run passes its carrier slot straight to a queued start in the same statement, with no
change to `pool.active_count`. The counter changes once per flush, by the net difference. The server already moves
terminal slots to starts in memory (`TryDispatchReservedDirectGrant`); this makes the database do the same.

**Acceptance criteria:**
- Given a full pool with queued starts, when runs finish, then each freed slot goes to a queued start in the same
  statement, and the pool's leased rows never exceed its capacity (the capacity test in
  `WorkflowCoordinatorTests.CarrierLifecycle.cs`, ported to the kernel).
- Given 20,000 runs, then `log_lock_waits` shows no wait on the pool row.

### DR-7: Compact rows (rest of #534, W1, W2)

#534's ask is met: neither path writes a new `intent` or `open_work` row per step any more (one carrier row per run,
HOT-updated), and the server writes 6,014 B per run. The kernel then cuts the rest toward G-WFS-WAL (5,400 B) for
both runtimes:

| Item (server, per run today) | Change | Expected |
|---|---|---|
| `run` row, 2.7 KB (state copied on every update) | The run row keeps only the header (revision, node, status, active step); the current state is the newest `checkpoint` row, and the finish appends one more row with the final state | about 0.8 KB, plus one checkpoint row |
| `checkpoint` rows, 2.2 KB (key of 4 text columns) | Key by `run_id uuid, revision`; drop the always-empty legacy `checkpoints` column (W1) | about 1.6 KB |
| `visited_nodes` appended on every update | Derive from `checkpoint` rows (W2) | in the `run` row figure |
| carrier `intent` row, 1.5 KB | Leave `payload` empty for kernel carriers; the run row holds the staged step | about 1.0 KB |
| `generation`, 0.3 KB | No change | 0.3 KB |

That puts a 3-step run near 4 KB on both runtimes (four checkpoint rows). The estimate assumes the bench's small
state.

**Acceptance criteria:**
- Given a 3-step run, then `pg_walinspect` within the run window shows at most 5,400 B per run on the server and on
  the embedded kernel, and no relation outside `run`, `checkpoint`, `intent`, `generation` and `pool` gains a row.
- Given a rewind from step 2, then the state restored equals the checkpoint row for step 2.

### DR-8: Fencing and recovery

The kernel keeps the server's three fences: the scope generation, the run revision (compare-and-set on every update)
and the carrier lease (`lease_id` and `lease_expires_at`). The effect id of a step is derived from the run id and the
step's revision, so a resumed step keeps its effect id. Recovery is the server's sweeper: it scans running runs with an
expired carrier lease through a partial index on running runs (the status changes only at start and finish, so
intermediate updates stay HOT). It replaces today's embedded `candidate_intents` supervisor scan, which costs about
6.4 ms 14 times a second. A step with an unconfirmed external effect is quarantined as `ReviewRequired` (I-4).

**Acceptance criteria:** the tests in `WorkflowCoordinatorTests.CarrierLifecycle.cs` pass on the kernel: restart at
step 2 and step 3 resumes once with the same effect id; a lost slot release after settlement is recovered without
re-running a step; an expired carrier lease never runs a later step twice; a generation bump fences the hand-off.

### DR-9: Existing runs and upgrades

Runs are not converted. A run that started on the document path finishes there, and readers look in both places. A
new start of a qualifying workflow uses the kernel only when `DurableWorkflowOptions.UseWorkflowKernel` is on. It is off
by default for one release, so an operator turns it on after every host is upgraded; an older host does not know the
kernel tables and must never reclaim a kernel carrier. Kernel carriers are marked on the `intent` row (a new nullable
column `kernel_run_id`), and the document-path reclaimer skips marked rows. The next major release turns the option on
by default and requires the `workflow` store.

**Acceptance criteria:**
- Given document-path runs in flight, when the option is turned on, then they finish on the document path and new
  starts use the kernel.
- Given a host without the option and a kernel carrier with an expired lease, then that host does not reclaim it.

### Technical design and integration points

- `src/Bifrost.Schema/Workflow/` (new store and migration), `StoreDefinition`, `StoreShape.sql` digest.
- `src/Bifrost.Durable/Workflow/Kernel/` (new): `WorkflowKernel`, lanes, advance statement, recovery sweeper.
- `src/Bifrost.Server/ServerWorkflowRuntime*.cs`: uses the kernel; keeps HTTP, bindings, deployments, tokens.
- `src/Bifrost.Durable/Workflow/`: start routing (`DurableWorkflowClient`, `DurableStartBatch`), the in-process
  adapter (`DirectStepExecutionService`, `DurableCoordinator.FusedContinuation.cs`), readers
  (`PostgresWorkflowInspectionSource`, `DurableRemoteJobAdmission*`, `DurableWorkflowRunCensus`).
- `src/Bifrost.Durable/Allocation/`: `kernel_run_id` on `intent` (allocator migration 0035), reclaimer skip.

### Alternatives considered

- **Tune the document path (E7, E2, E3).** Split the pool counter, slim the documents, write results at settlement.
  Estimated ceiling about 0.7 ms store CPU per run and 2.5 statements per run, about 2.1-2.4x v4.2.0. It cannot reach
  G-WFE or either statement gate. E7's slot hand-over is kept as DR-6.
- **Deferred projection only (roadmap DR-4, on this branch).** Already in place. It removed per-step document writes
  but still writes about 8.9 KB of documents per run at settlement and leaves in-flight steps invisible.
- **Run embedded workflows through an in-process `Bifrost.Server`.** It would reuse the kernel without moving it, but
  it ties embedded hosts to HTTP types and the deployment registry, and leaves two copies of the persistence logic.
- **A separate store for workflow state.** Excluded by U-1.

### Verification and measurement

- Port `WorkflowCoordinatorTests.CarrierLifecycle.cs` and the server's three-step and rewind tests to run against
  the kernel on both adapters.
- Differential tests: the same workflows on the document path and the kernel give the same state, outcome and history.
- Crash injection at every kernel statement, in a database of its own (a trigger changes the allocator shape).
- Coexistence and upgrade tests (DR-9).
- Performance: `ab.py` with `--warmup 64` and `--warmup 2048,2048,2048`, `DOTNET_TieredPGO=0`, 3 rounds per batch,
  and `pg_walinspect` by relation inside the run window (`BIFROST_BENCH_KEEP_DB=1`). Certification as in the campaign
  plan, section 6.

### Risks and open questions

- **Two run representations.** The document path and the kernel must agree on outcomes and history. The differential
  tests are the guard; the kernel starts narrow (DR-2) so the surface stays small.
- **G-WFE-STMT at bench load.** 0.20 statements per run needs about 20 transitions per statement. If the bench's 16
  producers cannot supply that at the gate's throughput, the gate needs the certification load stated, or the target
  moves to #533's 1.0. P0 measures this first.
- **Worker CPU.** The worker must also fall to about 0.41 ms per run. P0 measures the in-process kernel's worker
  cost before the move.
- **State size.** DR-7's figures assume small state. Large states make the checkpoint rows dominate; TOAST with
  `lz4` (`default_toast_compression`) should be set on the new tables.

### Related follow-ups folded into this work

- A carried step whose completion brings an effect, inference result or recovery fence gets no fast completion and
  returns `UnknownWork` (campaign plan, section 7). The kernel excludes compensable steps (DR-2); the document path
  should fail loudly in that case.
- The remaining `LANGUAGE sql` allocator functions are re-planned on every call (19 `LANGUAGE sql` definitions across the migrations); audit the ones
  on hot paths after `1285f3e1`.
- A user-facing hosting page that recommends `TieredPGO=false`.

## Decomposition

Phase P0 runs first and can stop the plan: if the in-process kernel prototype needs more than 0.45 ms store CPU or
0.5 ms worker CPU per run under the gate protocol, revisit this design before P1.

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5", "DR-6", "DR-7", "DR-8", "DR-9"],
  "tasks": [
    {
      "id": "T-00",
      "title": "Measure an in-process prototype of the server kernel",
      "implements": ["DR-3", "DR-5"],
      "blockedBy": [],
      "files": ["verification/benchmarks/postgres-dispatch/BifrostServerBench/Program.cs"],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "benchmark",
      "acceptance": [
        "A bench mode runs ServerWorkflowRuntime with an in-process step executor and no HTTP, and reports store CPU, worker CPU and statements per run on T1 under the gate protocol."
      ],
      "instructions": "Add a bench-only in-process step executor. Record the results in docs/architecture/benchmarks/528-campaign.csv and decide go or stop against the P0 thresholds.",
      "parallelizable": false
    },
    {
      "id": "T-01",
      "title": "Create the workflow store and move the server's persistence into Bifrost.Durable",
      "implements": ["DR-1"],
      "blockedBy": ["T-00"],
      "files": [
        "src/Bifrost.Schema/Workflow/",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Workflow/Kernel/",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs"
      ],
      "testFiles": ["tests/Bifrost.Server.Tests/", "tests/Bifrost.Schema.Tests/"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The workflow store migration moves the server tables with metadata-only statements and the server suite passes unchanged with a database.",
        "Server throughput and WAL per run are within 3% of the base in an ab.py batch."
      ],
      "instructions": "No behavior change. The server calls WorkflowKernel for every statement it runs today.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "One advance statement per flush and slot hand-over",
      "implements": ["DR-5", "DR-6"],
      "blockedBy": ["T-01"],
      "files": ["src/Bifrost.Durable/Workflow/Kernel/"],
      "testFiles": ["tests/Bifrost.Durable.Tests/"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Server statements per run are at most 1.0 at 2,048 runs, with no BEGIN, COMMIT or pin statement on the kernel lanes.",
        "No pool-row lock wait in 20,000 runs, and the capacity test holds."
      ],
      "instructions": "Measure on the server first; it has the kernel already.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Run qualifying embedded workflows on the kernel",
      "implements": ["DR-2", "DR-3", "DR-8", "DR-9"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableWorkflowClient.cs",
        "src/Bifrost.Durable/Workflow/DurableStartBatch.cs",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.FusedContinuation.cs",
        "src/Bifrost.Durable/Allocation/"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CarrierLifecycle.cs"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The carrier lifecycle tests pass on the kernel.",
        "Differential tests show the same state, outcome and history on both paths.",
        "A host without the option never reclaims a kernel carrier."
      ],
      "instructions": "Behind DurableWorkflowOptions.UseWorkflowKernel, off by default.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Readers, visibility and operator verbs for kernel runs",
      "implements": ["DR-4"],
      "blockedBy": ["T-03"],
      "files": [
        "src/Bifrost.Durable/Workflow/PostgresWorkflowInspectionSource.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowRunCensus.cs",
        "src/Bifrost.Durable/Recovery/RecoveryPostgresSnapshot.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "An in-flight kernel step is found by status, search and stop.",
        "Inspection and history read kernel runs and document-path runs alike."
      ],
      "instructions": "Readers look in both places while document-path runs exist.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Compact kernel rows",
      "implements": ["DR-7"],
      "blockedBy": ["T-03"],
      "files": ["src/Bifrost.Schema/Workflow/", "src/Bifrost.Durable/Workflow/Kernel/"],
      "testFiles": ["tests/Bifrost.Durable.Tests/", "tests/Bifrost.Server.Tests/"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "pg_walinspect shows at most 5,400 B per 3-step run on both runtimes.",
        "Rewind restores the checkpoint state."
      ],
      "instructions": "A second workflow store migration; measure with BIFROST_BENCH_KEEP_DB=1.",
      "parallelizable": true
    },
    {
      "id": "T-06",
      "title": "Certify and turn the kernel on by default",
      "implements": ["DR-9"],
      "blockedBy": ["T-04", "T-05"],
      "files": ["src/Bifrost.Durable/Workflow/DurableWorkflowOptions.cs", "docs/architecture/benchmarks/"],
      "testFiles": [],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "benchmark",
      "acceptance": [
        "A T2 certification session passes G-WFE, G-WFE-STMT, G-WFS and G-WFS-WAL with no guard regression."
      ],
      "instructions": "The default flips in the next major release.",
      "parallelizable": false
    }
  ]
}
```
