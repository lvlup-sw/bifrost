# Embedded workflows on the shared set-based kernel

Date: 2026-12-11. Status: revised after an adversarial review and the T-00 measurement (same day). **T-00 missed both
P0 limits, so the work after T-00 waits for a decision** (see "T-00 result"). Issues:
[#533](https://github.com/lvlup-sw/bifrost/issues/533) (primary),
[#534](https://github.com/lvlup-sw/bifrost/issues/534), [#528](https://github.com/lvlup-sw/bifrost/issues/528) (gates),
[#525](https://github.com/lvlup-sw/bifrost/issues/525) §4. Builds on the
[Restate parity roadmap](2026-12-10-restate-parity-roadmap.md) (DR-3, DR-4) and the
[#528 gate campaign plan](../plans/2026-12-11-issue-528-gate-campaign.md). First measured at `1285f3e1`.

## Design & Rationale

### Problem Statement

Embedded `bifrost-workflow` runs are slower than the same workflows on `Bifrost.Server`, which also sends every step
over HTTP/2. The embedded path is limited by the database, and it writes far more per run than the server kernel.

T1 test bed (Azure `Standard_D8ds_v5`, store on 2 vCPUs, worker on 2 vCPUs, fdatasync 35-61 us), gate protocol
(64-run warm-up), `DOTNET_TieredPGO=0`, 3-step workflow, 2,048 runs, batch `t00-gate`:

| | Embedded (`DurableCoordinator`) | Server (`ServerWorkflowRuntime`) | v4.2.0 embedded |
|---|---|---|---|
| Runs/s | 1,453 | 1,750 | 832 |
| Store CPU per run | 1.10 ms | 0.52 ms | 1.78 ms |
| Worker CPU per run | 1.14 ms | 1.00 ms | 1.72 ms |
| SQL statements per run | 3.97 | 0.85 | 5.13 |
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

The server kernel keeps one compact `workflow_run` row per run (HOT-updated in place), appends one
`workflow_checkpoint` row per step, rotates one carrier `intent` row, and commits each phase for many runs in one
`unnest` statement. It has two flush lanes: a slot lane (run finishes, then run starts, in one transaction) and a step
lane (hand-offs).

The embedded path also has a visibility gap. Since DR-4 of the roadmap it defers visit documents until the run
settles, so a carried step in flight has no visit document and no allocator row of its own. Status, search, stop, rerun
and effect lookups cannot find it until the run ends.

### Goals and gates

| Gate | Source | Target on T1 | Today |
|---|---|---|---|
| G-WFE | #528 | >= 4.65x v4.2.0 embedded in the same batch (3,870 to 4,180 runs/s) and above G-WFS | 1.75x |
| G-WFE-STMT | #528 | <= 0.20 statements per run | 3.97 |
| #533 | #533 | embedded >= server steps/s, <= 1.0 statement per run | 0.83x, 3.97 |
| G-WFS-WAL | #528 | <= 5,400 B per server run | 6,034 |
| #534 | #534 | < 7,500 B per 3-step run, no new allocator row per step | server 6,034, embedded 10,498 |

#533's limits are the first milestone; #528's are the finish line.

Non-goals: changing workflow semantics, the authoring DSL, or the document path for workflows that do not qualify;
latency (G-LAT) and job drain WAL (G-WAL), which have their own items (L1, L2).

### Gate arithmetic

The review recomputed the budgets. Three limits apply at the same time; the first version of this design stated only
the first.

1. **CPU.** The store has 2 CPUs and the worker has 2 CPUs. At 4.65x (3,870 to 4,180 runs/s) each side has 0.48 to
   0.52 ms per run at 100% use, and 0.41 to 0.44 ms at 85%. The worker figure includes all JIT work done inside the
   cell: the measured cell lasts about 0.5 s at the target, so a fixed JIT cost of 0.2 CPU-seconds is 0.1 ms per run.
2. **Closed-loop producers.** The bench has 16 producers, and each waits for its start to commit. Throughput cannot
   exceed 16 divided by the mean start latency, so the mean start latency must be at most 3.8 to 4.1 ms.
3. **Statements.** 0.20 statements per run is 410 top-level statements in a 2,048-run cell. The kernel needs two lanes
   (see DR-5), so each lane may make at most 0.10 calls per run less the background statements: the slot lane must
   carry at least 10 finishes and 10 starts per call, and the step lane at least 20 hand-offs per call. At the target
   rate that is one call per lane about every 2.4 ms.

Limits 2 and 3 pull against each other. Larger batches need longer lane cycles, but a producer waits one to two
cycles for its start. The window that meets both is a slot-lane cycle of 2.4 to 3.8 ms in which nearly every producer
catches every flush. "Batch size from load" does not reach that window by itself; DR-5 adds a pacing rule. The
margin on G-WFE-STMT is small, and background statements (recovery sweep, lease renewal, supervisor polls) must stay
under 0.02 per run.

A measurement note: `pg_stat_database.xact_commit` is reported by each backend at most once a second, so
commits-per-run is wrong for cells shorter than about 1 s (the in-process cell showed 0.019). Statement counts,
WAL bytes and CPU are not affected.

### T-00 result (2026-12-11)

T-00 ran `ServerWorkflowRuntime` with an in-process step handler and direct start calls, with no HTTP
(`BifrostServerBench workflow-inproc`, `ab.py` cell `srvinproc`). Batches `t00-gate` and `t00-warm` on one T1 VM
(Xeon 8370C), interleaved with v4.2.0 and the branch, 3 rounds, `DOTNET_TieredPGO=0`.

| Gate protocol (64-run warm-up) | v4.2.0 embedded | Branch embedded | Branch server | In-process kernel |
|---|---|---|---|---|
| Runs/s (median of 3) | 832 | 1,453 | 1,750 | 2,399 |
| Ratio to v4.2.0 embedded | 1.00x | 1.75x | - | 2.88x |
| Store CPU per run | 1.78 ms | 1.10 ms | 0.52 ms | **0.546 ms** |
| Worker CPU per run | 1.72 ms | 1.14 ms | 1.00 ms | **0.543 ms** |
| Statements per run | 5.13 | 3.97 | 0.85 | 0.84 |
| WAL per run | 11,994 B | 10,498 B | 6,034 B | 6,034 B |

| Warm (3 x 2,048-run warm-up) | v4.2.0 embedded | Branch embedded | Branch server | In-process kernel |
|---|---|---|---|---|
| Runs/s (median of 3) | 910 | 1,475 | 1,921 | 2,484 |
| Ratio to v4.2.0 embedded | 1.00x | 1.62x | - | 2.73x |
| Store CPU per run | 1.79 ms | 1.17 ms | 0.57 ms | 0.567 ms |
| Worker CPU per run | 1.03 ms | 0.65 ms | 0.84 ms | 0.470 ms |

fdatasync 55-61 us, drift at most 5%, run-to-run CV 1-6%.

**Both P0 limits are missed** under the gate protocol: store CPU 0.546 ms per run (limit 0.45) and worker CPU
0.543 ms per run (limit 0.5).

What the numbers and a `pg_stat_statements` trace of one gate-protocol cell show:

- **Removing HTTP is worth 1.37x over the server and 1.65x over the embedded path**, but the kernel then reaches only
  62% of the G-WFE rate (3,870 runs/s in this batch).
- **Store CPU does not change without HTTP** (0.52 to 0.57 ms per run in every cell). It is the cost of the three
  statements, and it must fall by 20 to 25%.
- **The cost is per row, not per statement.** The planner pin, `BEGIN` and `COMMIT` are 53% of the statements but
  0.4% of the execution time. Execution time per transition is 0.131 ms for a start, 0.091 ms for a hand-off and
  0.088 ms for a finish: 0.40 ms per run, 80% of store CPU. So DR-5 cuts the statement count, and only cheaper rows
  (DR-7) cut store CPU.

  | Statement | Calls per 2,048 runs | Rows per call | Mean time | WAL per row |
  |---|---|---|---|---|
  | Hand-off | 305 | 13.4 | 1.22 ms | 1,398 B |
  | Start | 161 | 12.7 | 1.67 ms | 2,618 B |
  | Finish | 148 | 13.8 | 1.22 ms | 592 B |
  | Pin, `BEGIN`, `COMMIT` | 706 | - | 0.004 ms | 0 |

- **Throughput is bound by the slot-lane cycle, not by CPU.** At 2,400 to 2,600 runs/s the store's two CPUs and the
  worker's two CPUs are each about 65 to 70% used. The 16 producers wait 6.4 ms for a start on average: the slot lane
  completes one flush about every 4.9 ms, of which 2.9 ms is statement time, and a producer catches every second
  flush.
- **Worker CPU is 0.47 ms warm**, so about 0.07 ms per run of the gate-protocol figure is JIT inside the cell.
  `DOTNET_TC_CallCountingDelayMs=0` on top of `TieredPGO=0` did not change the in-process cell (2,431 runs/s); it
  raised the server cell by 9% (1,750 to 1,912 runs/s) and cut embedded worker CPU from 1.14 to 0.72 ms per run. It
  is worth its own A/B against v4.2.0 with the same setting.
- With one call per lane flush and today's batch sizes (about 13 rows per call) the kernel would run 0.23 statements
  per run. 0.20 needs 20 hand-offs per call, which is what the pacing rule of DR-5 is for.

**Decision needed.** The limits were set to stop the plan, and both are missed, by 21% (store) and 9% (worker). The
measurement does not show that the limits are out of reach: the store cost sits in per-row work that DR-7 targets
(state written twice per hand-off, two descents of a four-column text key, five indexes on the carrier insert), and
the worker cost includes two lanes that spin for up to 200 us per flush. It also does not show that they are in
reach. The recommendation is to run T-01 below as a bounded experiment on the same cell, with the same limits as its
exit test, and to start nothing else until it passes.

### Invariants

- **U-1.** Kernel tables live in `Bifrost.Durable`'s PostgreSQL store. The embedded kernel path is entered only
  through `DurableCoordinator` and the compiled transition tables: the kernel is a second storage form for a run, not
  a second runtime. No `Saga`, no second store, no Wolverine or Marten reference in `src/Bifrost`.
  U-1 rates a runtime that bypasses `DurableCoordinator` as HIGH, and its text names Marten document storage, so the
  invariant text and its deterministic check change in the same PR as the embedded adapter. That is a priority PR and
  needs a maintainer's decision; it is not a wording fix.
- **U-1, outbox.** A kernel lane commits on its own connection. It is not in the caller's transaction and not in the
  Wolverine outbox transaction. A transition that must be atomic with an outbox message or with a caller's
  transaction cannot use a lane (DR-2).
- **U-7.** Resident state handed between steps stays an immutable snapshot.
- **U-9.** No shipped type changes shape. `WorkflowRunDocument`, `WorkflowVisitDocument`, `WorkflowResultDocument`
  and the other shipped document types stay, because the document path keeps using them. New types are internal.
  `Bifrost.Server` already sees `Bifrost.Durable` internals (`InternalsVisibleTo`), so the two packages must ship
  with the same version; the release roster enforces that.
- **I-1 to I-4** (roadmap): lease fencing, shared-database admission, PITR and `pg_promote`, and unconfirmed-effect
  quarantine keep their current guarantees. I-2 keeps the pool-row lock and the counter triggers as its only
  authority (DR-6).

### Chosen approach

Keep the direction: one shared kernel for the server and for qualifying embedded workflows, with an in-process step
executor on the embedded side. Change the order and the scope:

1. Make the kernel cheaper **in place in `Bifrost.Server` first**, measured with the T-00 in-process cell. This is
   the cheapest work, it helps G-WFS at once, and it decides whether the kernel can reach the CPU budgets before the
   large move.
2. Then give the server tables a versioned store **without moving them**, and move the persistence code into
   `Bifrost.Durable`.
3. Then run a **narrow** class of embedded workflows on it, with the document path unchanged for everything else.

### DR-1: A versioned kernel store, adopted in place

Create a `workflow` store in `Bifrost.Schema` over the existing `bifrost_server` schema. Its first migration adopts
the tables that `ServerWorkflowRuntime.SchemaSql` creates today; it does not move or rename them.

- The store accepts every table layout that a released server could have created. `SchemaSql` gives two column orders
  (columns declared inline, or added later by `ADD COLUMN IF NOT EXISTS`), and `StoreShape.sql` hashes `attnum`, so
  each shipped layout gets an accepted legacy digest through the migrator's adopt path.
- The same release adds allocator migration 0035 (DR-9). An older server checks the allocator shape before it runs
  its own DDL, so it stops at startup and cannot recreate or write the tables.
- The ad hoc `CREATE ... IF NOT EXISTS` DDL is deleted from the server; `DurableSchemaPreflight` covers the store.
- A rename to `bifrost_workflow` waits for the next major release, with the migrator's both-schemas guard.

Then move the persistence half of `ServerWorkflowRuntime` into an internal `WorkflowKernel` in
`src/Bifrost.Durable/Workflow/Kernel/`: the lanes, the statements, the generation-bump SQL and the checkpoint reader.
It takes state as JSON text and returns `Bifrost.Durable.Allocation` grants. `Bifrost.Server` keeps the HTTP/2 step
executor, the binding RPC, the deployment registry, the token codecs, the wire contract types and the part of
recovery that rebuilds a step request from `Bifrost.Platform.Contracts` types. `Bifrost.Durable` does not reference
`Bifrost.Platform.Contracts`.

**Acceptance criteria:**
- Given a database created by each released server version, when the `workflow` store migrates, then every row is
  unchanged, the shape digest is accepted, and the server suite passes.
- Given an older server binary and a migrated database, when it starts, then it fails the allocator shape check
  before it runs any DDL.
- Given a host whose `workflow` store shape is unknown, when it starts, then `DurableSchemaPreflight` refuses to
  start.

### DR-2: Which runs use the kernel

A run uses the kernel when all of these hold at start; the choice is fixed for the run and recorded on its row.

Graph, decided once per activation:
- Every reachable node is a `Dispatch` step, a loop over dispatch steps, or an `End` that emits nothing.
- No step is compensable, and no step can complete with an effect, inference evidence or a recovery fence. Those
  completions need visit and run documents today.

Start, decided per call:
- The start is not inside a caller's transaction (`StartWorkflowAsync(..., NpgsqlTransaction)` stays on the document
  path), has no parent call, no schedule origin and no `NotBefore`.
- Every step's route passes today's carry rules (`IsCarriable`, `CanCarry`, `TryGetDirectLeaseDuration`): one direct
  pool registered on this host and one allocation class for all steps, no fairness key, no relaxed or virtual
  priority, no external work, no admission window, a live deadline.
- History recording, a transaction observer or a recovery session turns the kernel off for the host, as they turn off
  the fast path today (`FastPathEnabled`).

Only a `Succeeded` step is handed off on the kernel. A failed or cancelled step ends the kernel run through the
finish statement with that outcome; a failure edge that leads to another node sends the run to the document path
only in a later design.

Pool policy differs between the runtimes: the server's start statement requires a `fifo:1` pool, and the embedded
carry rules refuse first-in-first-out routes. The kernel start therefore takes its admission predicate from the
runtime: the server keeps `pool_ok`, and the embedded adapter uses the predicate of
`TryRecordAndLeaseDirectBatchSql`.

Approvals, signals, sleep, child calls, forks, compensation, emitting ends and transactional starts stay on the
document path. A later design can add a caller-transaction form of each kernel statement, so that a finish can run
inside `WorkflowTransactions` with the outbox.

**Acceptance criteria:**
- Given a 3-step sequential workflow on a direct pool with a silent `End`, when it starts outside a transaction, then
  its run is a kernel row and no Marten run, visit, result or delivery document is written for it.
- Given the same workflow started with a caller transaction, with a parent call, or with an `End` that emits, then it
  runs on the document path exactly as today.
- Given a kernel run whose step fails, then the run settles as failed in one finish statement and no later step runs.

### DR-3: The embedded executor and continuation

`DurableCoordinator` gives the kernel an in-process step executor (today's `DirectStepExecutionService` runs the
handler) and plans each continuation with the compiled bindings (today's `TryPlanResidentFastContinuationAsync`).
After the kernel commits a transition, the coordinator runs the next step from the resident state, with no reload and
no document write. State is serialized once per step with source-generated JSON metadata. The embedded adapter does
not build wire envelopes or state digests; those belong to the server's HTTP contract.

**Acceptance criteria:**
- Given a 3-step kernel run, then it issues no `SELECT` of run or visit state between steps, and each step's input is
  the previous step's committed state.
- Given the same workflow and inputs on the document path and on the kernel, then the final state, outcome and step
  history are equal (differential test).

### DR-4: Visibility, history and readers

A kernel run has one carrier `intent` row and one work id for the whole run; a step is the pair of that work id and
the run revision. The carrier row holds the lease, the run row holds the active step, and `intent.kernel_run_id`
(DR-9) links them, so `ResolveWorkAsync` finds an in-flight kernel step with two primary-key reads and no index that
changes on a hand-off.

Kernel tables are database-wide, and Marten documents are per service schema, so the run row records the service
(documents schema) and every reader filters on it.

| Reader or writer | For a kernel run |
|---|---|
| `IWorkflowInspectionSource`, run census, history reader | `run` row and `checkpoint` rows, filtered by service |
| `ResolveWorkAsync` and its callers (work status, outcome and attempt history, search, pool search, action audit, worker launch history, effect review, review resolution) | carrier `intent` and `run` row; per-step history from `checkpoint` rows |
| Duplicate-start check | the `generation` row (DR-9) |
| Work stop | a generation bump that closes the run row as stopped in the same statement; the stop decision id is stored on the run row |
| Supersede (a start with a higher generation) | closes the kernel run row; today it retires the carrier and then fails because no visit document exists |
| Work rerun | refused with a stable reason in this design; a rerun needs the run document, and conversion is out of scope |
| `SupervisorStore`, direct reclaimer (`candidate_intents`) | skip rows with `kernel_run_id`; the kernel sweeper owns them |
| Effect journal (review, publication, pre-admission closer), signal delivery, `WorkflowPendingDeadlineSweeper` | never reached: DR-2 excludes runs that can have effects, signals or pending visits; each gets a test that a kernel run is refused or skipped |
| `PostgresWorkerDemandSource` | counts kernel carriers through `intent`, as today |
| Recovery snapshot (`RecoveryPostgresSnapshot`) | adds the `workflow` store tables |

**Acceptance criteria:**
- Given a kernel run with step 2 in flight, when a caller asks for its work status, then it gets `Leased` with the
  run's work id and the step's revision, and a stop request ends the run.
- Given a settled kernel run, when its history is read, then it lists the three steps with their effect scopes.
- Given two services in one database, then each service's census and inspection show only its own kernel runs.

### DR-5: One call per lane flush

The kernel keeps its two lanes: the slot lane (finishes, then starts) and the step lane (hand-offs). They never
write the same row, so they use both store CPUs without waiting on each other. One lane for everything would need
less than 0.24 ms of backend CPU per run at the target, which is out of reach; several lanes that each do everything
would wait on the pool row.

- **One top-level statement per flush.** Each lane calls one PL/pgSQL function per flush
  (`advance_slots_v1`, `hand_off_v1`) with `unnest` arrays. The slot function runs the finish statement and then the
  start statement, so the start sees the freed slots. No `BEGIN`, `COMMIT` or pin statement: the function is one
  implicit transaction, and it carries `SET enable_seqscan = off`, `SET jit = off` and
  `SET plan_cache_mode = force_generic_plan` as function settings. PL/pgSQL keeps the plans of its statements for the
  session (a `LANGUAGE sql` function would plan them on every call before PostgreSQL 18).
- **Alternative to measure:** plain prepared statements on a dedicated `NpgsqlDataSource` whose startup options carry
  the two planner settings. It cannot work when the application supplies only a data source, and it cannot fuse the
  finish and start statements. Keep it only if the function form costs more than 5% of store CPU.
- **Pacing rule.** Today each lane spins on `Task.Yield` for up to 180 to 200 us to gather 16 items. Replace the spin
  with a rule that costs no CPU: a lane that has been idle flushes at once; a lane that has just flushed waits until
  the waiters it released have queued again or a short deadline passes (start at 0.5 ms and tune by A/B). This gives
  the 2.4 to 3.8 ms cycle of the gate arithmetic under load and no added delay at low load.
- **Versioning.** A function whose body changes gets a new name; the old one stays for one release for hosts that
  still call it.

**Acceptance criteria:**
- Given 2,048 runs at the bench's 16 producers, then statements per run are at most 1.0 (#533) and, at the
  certification load, at most 0.20 (#528), counted as top-level statements by `pg_stat_statements`.
- Given a flush whose call fails, then no row of that flush changed, and every waiter gets the error.
- Given a low start rate (one run at a time), then the start latency is not higher than before the pacing rule.

### DR-6: Slot accounting (E7)

The lock waits on the pool row came from the embedded document path, where several start lanes and the carrier
releases update `pool.active_count`. The kernel has one slot lane per host, so one host never waits on itself. The
first version proposed to hand a slot from a finish to a start with no counter change; the review found that this
breaks I-2 with several hosts (the tenant cap is checked only under the pool-row lock, and a hand-over that skips
the lock starves `workflow_pending` and fairness work).

- The pool-row lock and the `log_inserted_work` / `log_admitted_work` triggers stay the only authority for caps.
- A kernel start that finds no room becomes a queued run row (no carrier). The embedded client can still answer
  `Full` when the route's pending limit is reached, as today. The server's overflow path
  (`dispatcher.StartAndClaimAsync` with a plain intent) is not used on an embedded pool: an embedded batch grant
  that draws such an intent rolls back its whole batch.
- The slot function admits queued kernel runs after its finishes, oldest first, in the same pool and tenant, and only
  when the pool has no `workflow_pending` row and no fairness work, the rule the embedded hand-over uses today.
- Whether the two trigger firings per flush (finish, then start) are worth merging is an experiment with a kill
  rule: keep a merged counter update only if it saves at least 3% of store CPU.

**Acceptance criteria:**
- Given a full pool with queued kernel runs and two hosts, when runs finish, then the pool's and each tenant's leased
  rows never exceed their caps (the capacity test in `WorkflowCoordinatorTests.CarrierLifecycle.cs`, ported, with two
  hosts).
- Given `workflow_pending` rows for the pool, then a finish releases its slot to them and does not admit a queued
  kernel run ahead of them.
- Given 20,000 runs on one host, then `log_lock_waits` shows no wait on the pool row.

### DR-7: Compact rows (rest of #534, W1, W2)

#534's ask is met: neither path writes a new `intent` or `open_work` row per step any more, and the server writes
6,034 B per run. The kernel then cuts the rest toward G-WFS-WAL (5,400 B) for both runtimes:

| Item (server, per run today) | Change | Expected |
|---|---|---|
| `run` row, 2.7 KB (state copied on every update) | The run row keeps only the header (revision, node, status, active step); the current state is the newest `checkpoint` row, and the finish appends one more row with the final state | about 0.8 KB, plus one checkpoint row |
| `checkpoint` rows, 2.2 KB (key of 4 text columns) | Key by `run_id uuid, revision`; drop the always-empty legacy `checkpoints` column (W1) | about 1.6 KB |
| `visited_nodes` appended on every update | Derive from `checkpoint` rows (W2) | in the `run` row figure |
| carrier `intent` payload, a stub of the workflow name and version | Leave empty only after recovery and `ExecuteDispatchedGrantAsync` read the step from the run row; both reject an empty payload today | about 0.2 KB less |
| `generation`, 0.3 KB | No change | 0.3 KB |

Store CPU items found in the statements, for the same migration: the hand-off and finish statements find each run
row twice (a lock CTE, then the update) through a four-column text key compared with the database collation; address
the run by `run_id`, declare text key columns `COLLATE "C"`, and lock in the update itself with the input sorted by
key.

**Acceptance criteria:**
- Given a 3-step run, then `pg_walinspect` within the run window shows at most 5,400 B per run on the server and on
  the embedded kernel, and no relation outside `run`, `checkpoint`, `intent`, `generation` and `pool` gains a row.
- Given a rewind from step 2, then the state restored equals the checkpoint row for step 2.
- Given a crash at step 2 with an empty carrier payload, then recovery rebuilds the step from the run row.

### DR-8: Fencing and recovery

The kernel keeps the server's three fences: the scope generation, the run revision (compare-and-set on every update)
and the carrier lease (`lease_id` and `lease_expires_at`).

- **Effect id.** A step's effect scope is generated once and stored in the fenced transition that stages the step
  (run row and checkpoint). A resumed step reads it back; a rewind keeps the checkpoint's scope unless the operator
  clears memos. The first version derived it from the run id and revision, which changes on every rewind.
- **Sweeper.** The server's sweeper is not yet a safe replacement for the embedded supervisor scan. It reads
  `WHERE status = 'Running' LIMIT 64` with no order and filters in C#, so 64 healthy runs can hide a stalled one; it
  scans one pool; and attempt numbers live only in memory. The kernel sweeper puts the lease-expiry predicate in SQL
  (a join to the carrier `intent`), pages by key, covers every kernel pool, and stores the attempt number on the run
  row.
- The embedded `candidate_intents` scan stays for document-path work and skips kernel carriers (DR-9).
- A step with an unconfirmed external effect is quarantined as `ReviewRequired` (I-4) on the server. Embedded kernel
  runs cannot have effects (DR-2).

**Acceptance criteria:** the tests in `WorkflowCoordinatorTests.CarrierLifecycle.cs` pass on the kernel: restart at
step 2 and step 3 resumes once with the same effect id; a lost slot release after settlement is recovered without
re-running a step; an expired carrier lease never runs a later step twice; a generation bump fences the hand-off.
In addition: given 200 healthy running runs and one stalled run, the sweeper recovers the stalled run in one pass.

### DR-9: Existing runs, mixed versions and duplicate starts

Runs are not converted. A run that started on the document path finishes there. A new start of a qualifying workflow
uses the kernel only when `DurableWorkflowOptions.UseWorkflowKernel` is on; it is off by default for one release.

- **Fence against older hosts.** An older host never claims a kernel carrier, because it claims only work that has a
  visit document, and the lease, revision and generation fences stop any stale writer. That holds today for server
  carriers in shared databases. `intent.kernel_run_id` (allocator migration 0035) is not that fence: it gives readers
  the run (DR-4) and lets reclaimers skip kernel rows, which ends the head-of-line blocking of the direct reclaimer
  (it reads 8 rows from the lowest id).
- **0035 is a flag day**, like every allocator shape change: older hosts fail preflight and health until they are
  upgraded. DR-1 relies on this to stop older servers.
- **Duplicate starts.** The `generation` row decides which representation owns a run identity. The kernel start
  inserts it and continues only for the rows its insert returned; every other start goes to the slow path, which
  reads both the run row and the Marten run document. An `EXISTS` test on the other table is not enough: a kernel
  statement that waited on an uncommitted document start cannot see that commit in its snapshot. The run row stores
  what start replay compares today in `WorkflowDeliveryDocument`: delivery key, state schema, facts, actor, work
  class and activation id.
- **Supersede.** A start with a higher generation closes the kernel run row in the same transaction that bumps the
  generation.

**Acceptance criteria:**
- Given document-path runs in flight, when the option is turned on, then they finish on the document path and new
  starts use the kernel.
- Given a document start and a kernel start of the same run identity that commit in either order, then exactly one
  run exists and the other caller gets the replay or conflict answer of today.
- Given a kernel run and a start with generation 2 for the same identity, then the kernel run is closed and the new
  run starts.
- Given a host without the option and a kernel carrier with an expired lease, then that host does not reclaim it.

### Technical design and integration points

- `src/Bifrost.Server/ServerWorkflowRuntime*.cs`: first the in-place changes of DR-5, then a client of the kernel;
  keeps HTTP, bindings, deployments, tokens.
- `src/Bifrost.Schema/Workflow/` (new store over `bifrost_server`), `StoreDefinition`, accepted legacy digests.
- `src/Bifrost.Durable/Workflow/Kernel/` (new): `WorkflowKernel`, lanes, functions, recovery sweeper.
- `src/Bifrost.Durable/Workflow/`: start routing (`DurableWorkflowClient`, `DurableStartBatch`, `DurableCoordinator`),
  the in-process adapter (`DirectStepExecutionService`, `DurableCoordinator.FusedContinuation.cs`), readers
  (`PostgresWorkflowInspectionSource`, `DurableRemoteJobAdmission*`, `DurableWorkflowRunCensus`, `SupervisorStore`).
- `src/Bifrost.Durable/Allocation/`: `kernel_run_id` on `intent` (allocator migration 0035), reclaimer skip.
- `docs/architecture/invariants/U-1-*.md` and `.exarchos/invariants.md`.

### Review record (2026-12-11)

An independent reviewer checked the first version against the code; the gate arithmetic was rechecked separately.
Each row is a change to this document.

| # | First version | Finding | Change |
|---|---|---|---|
| 1 | Kernel writes are "in the same transaction as the Wolverine outbox" | False for lanes. The document path sends terminal messages, child outcomes and stop outcomes through the outbox (`DurableTerminalMessages.cs`, `DurableCoordinator.Child.cs`, `DurableRemoteJobAdmission.WorkStop.cs`); the finish statement sends none | Invariant restated; emitting ends, child runs and transactional starts excluded (DR-2) |
| 2 | Duplicate starts checked in "both" tables | Races under snapshot rules, and the server start ignores its `generation` insert. A generation-2 start retires a kernel carrier and then throws | The `generation` row is the arbiter; supersede closes the run (DR-9) |
| 3 | Move the tables with `ALTER TABLE ... SET SCHEMA` | An older server recreates empty tables at startup and splits the data; the shape digest cannot match two shipped layouts | Adopt in place; allocator bump in the same release; rename next major (DR-1) |
| 4 | No pool-full path | The server's overflow intent breaks embedded batch grants | Queued run rows; `Full` at the pending limit (DR-6) |
| 5 | Hand a slot to a start with no counter change | Breaks tenant caps and starves pending and fairness work with several hosts | Lock and triggers stay the authority; hand-over only to queued kernel runs under today's rule (DR-6) |
| 6 | Effect id derived from run id and revision | Matches neither runtime and changes on rewind | Generated once, stored in the fenced transition (DR-8) |
| 7 | The server sweeper replaces the supervisor scan | Unordered `LIMIT 64`, one pool, attempts in memory | Sweeper requirements added (DR-8) |
| 8 | Eligibility: dispatch steps on a direct pool | Incomplete (pool and class, schedule origin, `NotBefore`, deadlines, effects, inference) and the two runtimes need opposite pool policies | Full list; admission predicate per runtime (DR-2) |
| 9 | Reader table | Missed the supervisor store, effect journal, demand source, pending sweeper, signal delivery and the `ResolveWorkAsync` callers; stop and rerun need documents; kernel tables are not per service | Table redone; rerun refused; service column (DR-4) |
| 10 | `kernel_run_id` fences older hosts | Older hosts never read it; the visit-document check is the fence | Column kept for lookup and reclaimer skip only (DR-9) |
| 11 | One sentence added to U-1 | U-1 rates a bypass of `DurableCoordinator` as HIGH | Kernel entered through the coordinator; invariant change is its own decision (Invariants) |
| 12 | One advance statement for all kinds; batch size from load | Two lanes that each do everything wait on the pool row; one lane cannot use two CPUs; 16 closed-loop producers bound the cycle | Two lanes, one function call each, pacing rule (Gate arithmetic, DR-5) |
| 13 | Planner settings from a dedicated data source, fallback to a pin statement | Fails when only a data source is supplied; the fallback doubles the statement count | Function settings; data source options kept as a measured alternative (DR-5) |
| 14 | Move the kernel, then optimize | The move is the high-risk step and its value depends on the CPU budgets | Optimize in place first, with the T-00 cell and kill limits (Decomposition) |
| 15 | Empty carrier payload | Recovery and execution reject it | Only after both read the run row (DR-7) |

Checked and found sound: pool caps are exact across hosts today; an older host cannot claim or double-run a kernel
carrier; hand-off and finish are atomic and fenced row by row; the fast-path gating by history, observer and recovery
session; the dependency direction Server -> Durable -> Schema; rewind keeps revisions monotonic.

### Alternatives considered

- **Tune the document path (E7, E2, E3).** Split the pool counter, slim the documents, write results at settlement.
  Estimated ceiling about 0.7 ms store CPU per run and 2.5 statements per run, about 2.1-2.4x v4.2.0. It cannot reach
  G-WFE or either statement gate.
- **Deferred projection only (roadmap DR-4, on this branch).** Already in place. It removed per-step document writes
  but still writes about 8.9 KB of documents per run at settlement and leaves in-flight steps invisible.
- **Run embedded workflows through an in-process `Bifrost.Server`.** It would reuse the kernel without moving it, but
  it ties embedded hosts to HTTP types and the deployment registry, and leaves two copies of the persistence logic.
- **A caller-transaction form of every kernel statement now.** It would let emitting ends and child runs use the
  kernel through `WorkflowTransactions`. It is the right next design, but it cannot use lanes, so it does not help the
  gates; left out to keep the first step small.
- **A separate store for workflow state.** Excluded by U-1.

### Verification and measurement

- Port `WorkflowCoordinatorTests.CarrierLifecycle.cs` and the server's three-step and rewind tests to run against
  the kernel on both adapters.
- Differential tests: the same workflows on the document path and the kernel give the same state, outcome and history.
- Crash injection at every kernel statement, in a database of its own (a trigger changes the allocator shape).
- Coexistence, duplicate-start and upgrade tests (DR-1, DR-9), with two hosts where the criterion says so.
- A refusal or skip test for every reader in DR-4 that a kernel run must not reach.
- Performance: `ab.py` with `--warmup 64` and `--warmup 2048,2048,2048`, `DOTNET_TieredPGO=0`, 3 rounds per batch,
  cells `srvinproc`, `srv` and `emb`, and `pg_walinspect` by relation inside the run window
  (`BIFROST_BENCH_KEEP_DB=1`). Certification as in the campaign plan, section 6.

### Risks and open questions

- **The CPU budgets.** T-00 missed both P0 limits. T-01 has to show, on the same cell, that the kernel reaches them
  before anything is moved.
- **Scope of the first embedded step.** DR-2 leaves out every workflow whose end emits, every child run and every
  transactional start. The benchmark workflow qualifies; many production workflows will not until the
  caller-transaction form exists.
- **G-WFE-STMT.** The gate arithmetic leaves little margin at 16 producers. If the pacing rule cannot hold 10 starts
  per slot call at the gate's throughput, the gate needs its load stated, or the target moves to #533's 1.0.
- **Two run representations.** The differential tests are the guard; the kernel starts narrow so the surface stays
  small.
- **U-1.** The invariant change needs a maintainer's decision before the embedded adapter merges.
- **State size.** DR-7's figures assume small state. Large states make the checkpoint rows dominate; TOAST with
  `lz4` (`default_toast_compression`) should be set on the tables.

### Related follow-ups folded into this work

- A carried step whose completion brings an effect, inference result or recovery fence gets no fast completion and
  returns `UnknownWork` (campaign plan, section 7). DR-2 excludes those steps from the kernel at activation; the
  document path should fail loudly in that case.
- The remaining `LANGUAGE sql` allocator functions are re-planned on every call (19 `LANGUAGE sql` definitions across
  the migrations); audit the ones on hot paths after `1285f3e1`.
- A user-facing hosting page that recommends `TieredPGO=false`.

## Decomposition

T-00 is done and missed its limits. **T-01 and later wait for a decision.** If the work goes on, T-01 carries the
same limits as its exit test: the in-process cell must show at most 0.45 ms store CPU and 0.50 ms worker CPU per run
under the gate protocol, or the plan stops before the move.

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
      "files": [
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/Program.cs",
        "verification/benchmarks/postgres-dispatch/ab.py",
        "src/Bifrost.Server/HttpStepExecutor.cs"
      ],
      "testFiles": [],
      "riskTier": "low",
      "boundaryTouching": false,
      "testLayer": "benchmark",
      "acceptance": [
        "A bench mode runs ServerWorkflowRuntime with an in-process step executor and no HTTP, and reports store CPU, worker CPU and statements per run on T1 under the gate protocol."
      ],
      "instructions": "Done 2026-12-11: store 0.546 ms and worker 0.543 ms per run; both P0 limits missed. Results are in docs/architecture/benchmarks/528-campaign.csv.",
      "parallelizable": false
    },
    {
      "id": "T-01",
      "title": "Make the kernel cheaper in place: one call per lane flush, the pacing rule and cheaper rows",
      "implements": ["DR-5", "DR-7"],
      "blockedBy": ["T-00"],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs"
      ],
      "testFiles": ["tests/Bifrost.Server.Tests/"],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "integration",
      "acceptance": [
        "Each lane flush is one top-level statement with no BEGIN, COMMIT or pin statement, and server statements per run are at most 0.45 at 2,048 runs.",
        "The in-process cell shows at most 0.45 ms store CPU and 0.50 ms worker CPU per run under the gate protocol; if not, stop and report.",
        "The server cell does not regress by the campaign plan's decision rule, and the server suite passes with a database."
      ],
      "instructions": "Start with a perf profile of the store backends in a 20,000-run srvinproc cell to rank the per-row costs. Then measure every change with the srvinproc and srv cells and keep or revert each one by the campaign plan's decision rule. Prototype the DR-7 row changes here for the measurement (state written once per hand-off, the run addressed by run_id); their shipped migration is T-06. This task is the exit test for the CPU budgets.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Adopt the server tables as the workflow store and move the persistence into Bifrost.Durable",
      "implements": ["DR-1", "DR-9"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Schema/Workflow/",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Schema/Allocator/Migrations/",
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
        "A database created by each released server version migrates with every row unchanged and an accepted shape digest.",
        "An older server binary fails the allocator shape check before it runs any DDL.",
        "Server throughput and WAL per run are within 3% of the base in an ab.py batch."
      ],
      "instructions": "No behavior change. No table is moved or renamed. Allocator migration 0035 (kernel_run_id) ships here so that older servers stop at startup.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Kernel recovery sweeper, stored effect scopes and attempts, queued runs",
      "implements": ["DR-6", "DR-8"],
      "blockedBy": ["T-02"],
      "files": ["src/Bifrost.Durable/Workflow/Kernel/", "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs"],
      "testFiles": ["tests/Bifrost.Durable.Tests/", "tests/Bifrost.Server.Tests/"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "With 200 healthy running runs and one stalled run, the sweeper recovers the stalled run in one pass, on every kernel pool.",
        "With two hosts and a full pool, pool and tenant caps hold while queued kernel runs are admitted, and workflow_pending rows are served first.",
        "No pool-row lock wait in 20,000 runs on one host."
      ],
      "instructions": "The pool-row lock and the counter triggers stay the only authority for caps.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Run qualifying embedded workflows on the kernel",
      "implements": ["DR-2", "DR-3", "DR-9"],
      "blockedBy": ["T-03"],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableWorkflowClient.cs",
        "src/Bifrost.Durable/Workflow/DurableStartBatch.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.cs",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.FusedContinuation.cs",
        "docs/architecture/invariants/",
        ".exarchos/invariants.md"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CarrierLifecycle.cs", "tests/Bifrost.Architecture.Tests/"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The carrier lifecycle tests pass on the kernel.",
        "Differential tests show the same state, outcome and history on both paths.",
        "A document start and a kernel start of one run identity give exactly one run in either commit order.",
        "A transactional start, a child run and a workflow with an emitting end stay on the document path."
      ],
      "instructions": "Behind DurableWorkflowOptions.UseWorkflowKernel, off by default. The U-1 text and check change here and need a maintainer's decision first.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Readers, visibility, stop and supersede for kernel runs",
      "implements": ["DR-4"],
      "blockedBy": ["T-04"],
      "files": [
        "src/Bifrost.Durable/Workflow/PostgresWorkflowInspectionSource.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowRunCensus.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Recovery/RecoveryPostgresSnapshot.cs"
      ],
      "testFiles": ["tests/Bifrost.Durable.Tests/"],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "An in-flight kernel step is found by status and search, and a stop ends the run.",
        "A generation-2 start closes a kernel run.",
        "Every reader in the DR-4 table has a test for a kernel run: it reads it, skips it or refuses it.",
        "Two services in one database see only their own kernel runs."
      ],
      "instructions": "The option cannot be offered to users before this task is done.",
      "parallelizable": false
    },
    {
      "id": "T-06",
      "title": "Compact kernel rows",
      "implements": ["DR-7"],
      "blockedBy": ["T-02"],
      "files": ["src/Bifrost.Schema/Workflow/", "src/Bifrost.Durable/Workflow/Kernel/"],
      "testFiles": ["tests/Bifrost.Durable.Tests/", "tests/Bifrost.Server.Tests/"],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "pg_walinspect shows at most 5,400 B per 3-step run on both runtimes.",
        "Rewind restores the checkpoint state, and recovery works with an empty carrier payload."
      ],
      "instructions": "A second workflow store migration; measure with BIFROST_BENCH_KEEP_DB=1.",
      "parallelizable": true
    },
    {
      "id": "T-07",
      "title": "Certify and turn the kernel on by default",
      "implements": ["DR-9"],
      "blockedBy": ["T-05", "T-06"],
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
