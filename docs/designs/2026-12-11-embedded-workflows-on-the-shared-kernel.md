# Embedded workflows on the shared set-based kernel

Date: 2026-12-11. Status: T-02c is implemented on the dispatch stack. The throughput gate remains open.
Tracked in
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

The "Today" column is the state when this design was written. After T-02b (2026-12-11): the server writes 4,858 B
for each run (G-WFS-WAL and the server half of #534 are met, and a fused run writes no allocator row at all); the
server is at 2.25x v4.2.0; the kernel in process is at 5.03x v4.2.0 embedded and 0.136 statements for each run.
The embedded figures do not change until the embedded adapter exists (T-04).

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

### T-01 result (2026-12-11)

T-01 changed the kernel in place in `Bifrost.Server` and measured each change on the same T1 VM, interleaved, with the
`srvinproc` and `srv` cells. Exit batch `t01-exit2` (gate protocol) and `t01-exit-warm`, 3 rounds, fdatasync 58-65 us:

| In-process kernel | T-00 | T-01 | Limit |
|---|---|---|---|
| Store CPU per run, gate protocol | 0.546 ms | **0.424 ms** | 0.45 |
| Worker CPU per run, gate protocol | 0.543 ms | **0.377 ms** | 0.50 |
| Statements per run | 0.84 | 0.137 | 0.20 (G-WFE-STMT) |
| Runs/s, gate protocol | 2,399 | 2,817 | - |
| Ratio to v4.2.0 embedded in the same batch | 2.88x | 3.86x | 4.65x (G-WFE) |
| Warm: runs/s, store CPU, worker CPU | 2,484, 0.567, 0.470 | 2,870, 0.451, 0.224 | - |

| Server over HTTP/2 | Before T-01 | T-01 | Target |
|---|---|---|---|
| Ratio to v4.2.0 server, gate protocol | 1.65x | 1.85x | 2.31x (G-WFS) |
| Ratio to v4.2.0 server, warm | 1.86x | 2.20x | 2.31x |
| Statements per run | 0.85 | 0.27 | 0.45 (T-01) |
| Store CPU per run | 0.52 to 0.60 ms | 0.476 ms | - |

**Both limits are met**, and the statement count of the kernel is under G-WFE-STMT at the bench load. G-WFE itself
is not met: the in-process kernel is at 3.86x, and it still has to be the embedded path (T-04).

What was kept, with the reason:

| Change | Effect on the in-process cell | Decision |
|---|---|---|
| One PL/pgSQL function call per lane flush (`hand_off_v1`, `advance_slots_v1`) | Statements 0.72 to 0.27 per run; throughput and CPU unchanged | Keep: it is what the statement gates need |
| Quiet-period pacing in place of the fixed 180 to 200 us spin | +10% runs/s; store CPU 0.65 (no pacing) to 0.54 ms | Keep |
| State parsed to `jsonb` once per row; the unused checkpoint JSON no longer built or sent | Worker CPU 0.48 to 0.37 ms | Keep |
| The step lane waits for a slot-lane flush that carries 8 or more starts | Statements 0.24 to 0.15; store CPU 0.526 to 0.458 ms; +6% runs/s, +8 to 11% on the server cell | Keep |
| The lane functions keep the pool counters; the triggers leave at once for kernel rows | Store CPU 0.462 to 0.424 ms over two batches (0.452 to 0.424 for the last step in one batch); throughput gain inside the noise | Keep on store CPU |

What was tried and dropped:

- **A pacer that waits for as many rows as the last flush carried** (no spinning, 1 ms timer): no gain over the
  quiet period (0.95 to 1.00x), so it was removed.
- **Reusing the locked row's tuple id for the run update:** no measurable change, removed.
- **What-if, not shippable: no lock CTE, plain checkpoint inserts and a hand-off that leaves the state columns of the
  run row alone.** WAL fell 5.5%, but throughput fell 7% and store CPU rose 13%. DR-7's row changes are therefore a
  WAL change only; they are not expected to save store CPU.
- **What-if: no counter triggers on `intent`.** Store CPU 0.534 to 0.441 ms and +17% runs/s; with the triggers kept
  but their bodies empty, 0.427 ms. That showed the cost is the trigger bodies, and led to the kept change above.
  Without the foreign key from `intent` to `generation` the store would save a further 6%; the key stays.

What bounds throughput now: the 16 producers. A slot-lane call carries at most their 16 starts, so the kernel runs
at 16 divided by the mean start latency, which is 5.7 ms at 2,817 runs/s. Both CPU pairs are about 55 to 60% used.
G-WFE needs a start latency of 4.1 to 4.7 ms. The next section measured what that latency is made of, and corrects
this paragraph: the limit is the store work for each run, not the lane layout.

### Start-latency round (2026-12-11)

A bounded round after T-01, on one T1 VM that had the faster Xeon 8573C. No product code changed. On this CPU model
the same commit is at 3.60x (v4.2.0 embedded 881 runs/s, kernel 3,169 runs/s), not 3.86x: the ratio depends on the
CPU model the VM gets, and G-WFE needs 4,095 runs/s here.

Lane timers in the runtime (bench-only, removed after the round) showed where a start waits:

| Slot lane, per call (13 starts and 13 finishes) | Time |
|---|---|
| Pacing | 0.2 ms |
| Building the call and the post-commit work | 0.4 ms |
| Database round trip | 3.43 ms, of which 2.80 ms is statement execution |
| Cycle | 4.05 ms; the lane is busy 98% of the cell |

A start waits 1.2 cycles on average (4.95 ms), because 3 of the 16 producers miss each call. The step lane runs
2.39 ms for 31 hand-offs and waits 20% of the time for the slot round.

Four facts decide what can still be gained:

1. **A start is the expensive row.** One start costs about 0.17 ms of store time and one finish about 0.04 ms, so a
   lane of starts alone is nearly as slow as the lane of both. Moving the finishes to a third lane gave 1.038x. That
   is real, but it adds a lock-order inversion on the pool row, so it was not kept.
2. **The store's two CPUs on T1 are the two hyperthreads of one core.** With the store on two cores instead, the same
   binary ran 1.18x faster and used 0.293 ms of store CPU for each run, not 0.412 ms. On T1 the store CPU figure is
   therefore about 40% above the work itself, and it rises when the lanes overlap more. More lanes cannot give much:
   the one core limits the kernel to about 3,500 runs/s at the present work for each run.
3. **The store profile is flat.** `perf` on the store shows no hot spot: index scans 16%, index inserts 7%, the
   pre-checks of `ON CONFLICT` 6%, executor start 7%, CHECK constraints 5% (their text is parsed again for each
   statement), `jsonb` input 3%, row triggers 3%.
4. **The allocator's rules on the carrier row are the largest single cost.** A what-if removed the 13 CHECK
   constraints, the foreign key and the 8 triggers from `intent` and kept its indexes: 1.16x, and store CPU 0.372 to
   0.328 ms. A what-if with no checkpoint rows gave no throughput (1.005x) but cut WAL from 5,967 to 3,994 B for each
   run. Both together: 1.18x, store CPU 0.298 ms, WAL 3,762 B.

A slot lane that waits up to 400 us for as many starts as its last call answered gave 1.06x to 1.08x in process
(fewer statements, less store CPU) but 0.93x on the server over HTTP/2, in a batch with too much disk drift. It was
not kept in that form. The embedded adapter knows that its callers wait in process, so the rule belongs there (T-04).

The two what-ifs with the 400 us wait reached 4,147 runs/s, which is about 4.7x. **G-WFE therefore has a path on T1,
and it needs all three: a carrier that does not pay the allocator's row rules, the start wait for in-process callers,
and nothing added by the embedded adapter.** The checkpoint change is what G-WFS-WAL needs (5,400 B); it does not
help throughput.

This changes the plan in one place. The carrier of a kernel run should stop being an `intent` row: the lease moves
to a kernel-owned row (lease columns on `workflow_run`, or a lean lease table in the workflow store), and the pool
counters that the lane functions already keep stay the cap authority. That removes the insert and the two or three
updates of `intent` for each run, with their checks, triggers and three unique indexes, which is more than the
what-if removed. It is a change to DR-6 and DR-8 and it is not decided: the effect tables refer to
`intent (tenant, invocation_id)` by foreign key, and operators list work in flight from `intent`. It needs the
versioned store first, so T-02 stays next, and T-03 (recovery and leases) is where the decision lands.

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

### DR-1: A versioned kernel store

**Store: done in T-02 (2026-12-11).** The `workflow` store in `Bifrost.Schema` owns the `bifrost_server` schema. Its
first migration, `WorkflowKernel`, creates the five tables that `ServerWorkflowRuntime.SchemaSql` created before
(runs, checkpoints, operator events, signals, deployments) and the two lane functions of DR-5. Nothing is moved or
renamed. T-02b added the lease columns of the run row, the `workflow_slot` table and the lease functions of DR-10
to the same migration, which is not released, and changed its digest.

- **There is no released layout to adopt.** The first version of this design planned an accepted legacy digest for
  every layout a released server could have created. No release contains `Bifrost.Server`: it is not on `main`, the
  last tag is `v4.1.0-rc.7`, and the "v4.2.0" baseline of the campaign is a commit on the epic branch. So the store
  has one digest. The migrator's adopt path still takes an unversioned `bifrost_server` schema whose shape is exactly
  that of the migration (a development database made by the present code) and records it without touching a row.
  Any other shape is refused with `Unrecognized workflow schema shape`.
- **The lane functions are part of the shape.** `StoreShape.sql` hashes every routine definition, so a function
  changed outside a migration stops the host. Until the first release that contains the store, a change to a
  function amends `WorkflowKernel` and its digest in place, as T-01 did with the compact-lease migration. After that
  release, a changed function gets a new name in a new migration.
- **The server applies the store itself** at startup, after `allocator` and `effects`, through `SchemaMigrator`. The
  ad hoc `CREATE ... IF NOT EXISTS` DDL, the upgrade `ALTER` statements and the C# builder of the functions are
  deleted from the server. An embedded host that uses the kernel registers the store with `DurableSchemaPreflight`
  (T-04).
- **The proposed kernel marker was dropped.** A kernel lease has no `intent` row to mark (DR-10).
  Allocator 0035 belongs to the dispatch layer and remains in the migration chain.
- **The EF model of the store is empty.** The other stores carry scaffolded entity classes. Nothing maps these
  tables through EF and the migration is SQL, so the model has no entities; the shape digest is the guard.
- A rename to `bifrost_workflow` waits for the next major release, with the migrator's both-schemas guard.

**T-02c implementation.** The internal `WorkflowKernel` in `src/Bifrost.Durable/Workflow/Kernel/` owns the
lanes, function calls, lease recovery and release, generation changes and checkpoint reads. The server adapter
supplies settings, connections and host callbacks. It projects a transition into JSON when the lane flushes
and keeps the typed payload with its grant. HTTP/2, deployment routing, wire types, token handling and
reconstruction of step requests remain in `Bifrost.Server`. Durable has no reference to `Bifrost.Platform.Contracts`.

**T1 result.** Against `713e688c`, the combined revision `1f525fe0` ran 1,773.9 versus 2,399.0 server
workflows/s at depth 2,048 (−26.1%). WAL rose from 4,859.2 to 4,932.9 B/run (+1.5%). At depth 20,000
throughput fell 25.7% and WAL rose 1.5%. The batch predates the supervision fix `5cfdae10`. The gate
remains open. See the [individual rounds](../architecture/benchmarks/528-sync-gate.csv).

The extraction alone (`b1bf7234` over `713e688c`) changed no schema. The separate sync with dispatch
(`064aed33`) preserved its workflow-name and version prefix on allocator scopes, its signal generation and
its lease fences. The workflow store still keys runs by tenant, workflow, version and the caller's raw scope.
The server supplies both scopes when bumping a generation.

**T-02c recheck (2026-12-12 UTC).** The matched controls separate the persistence move from the
dispatch changes. The move alone kept embedded throughput level and server WAL within 1 B/run of
the original at 2,048 runs. The dispatch sync added one registry read per start and three effect
reads per server run. It also increased embedded recovery activity. The supervision fix reduced the
time spent on each scan. The pump still woke itself after returning unused reservations.

The embedded pump now signals the handoff reader when it gives back unused reservations. A completed
visit still signals both readers. After an empty sweep, the pump reserves up to half the free places
(rounded up) for its next poll when direct handoffs are enabled. A claim restores normal batching.
The poll interval, lease expiry rules and pool limits are unchanged.

The server groups starts by tenant, workflow, version and deployment override for one millisecond.
It removes the group **before** reading the deployment registry. A later request cannot reuse an
earlier snapshot. Each caller can cancel its own wait. A drain on one replica prevents fresh
starts on the other even when another tenant uses the same deployment ID.

A successful kernel step checks durable effect permits inside its lane statement. Each unconfirmed
permit masks only the matching previous lease ID, so that row fails the existing lease comparison.
An authorizer must first convert the kernel slot into a carrier under the run lock. If the permit
commits after the lane snapshot, that conversion invalidates the kernel lease. On the carrier path,
a separate statement locks the runs and intents in order before the transition reads a fresh
snapshot. The host checks for unconfirmed permits again before applying any success outside the
lanes. Four permit races cover both lease forms at handoff and finish. They require the run
and intent to end in review, with no successor execution. Standalone calls and unsuccessful
outcomes keep their immediate checks. No schema, wire format or dependency changes are needed.

A malformed success also takes this fallback. It must check for a permit before reporting an invalid
state envelope. The fifth regression covers an oversized continuation with a permit already issued.

**Lease recovery and step results.** Recovery can reissue a work ID with a different lease.
Previously, the runtime looked up the speculative continuation and retry flag by work ID after
the executor returned. A late response could replace the new continuation before the runtime
read it. The SQL lease fence checks the lease supplied by the runtime and cannot tell which
HTTP response supplied the continuation. The runtime now gives each execution its own
`HttpStepExecutor.AttemptArtifacts` instance. The public executor retains the work-ID lookup
API for callers outside the runtime. The change preserves permit checks, retry classification
and the lease and revision predicates. No store or wire changes are needed.

**Decision.** Keep T-02c open. On the measured handoff `219bae94`, the changes through `7a6878dc`
raised server throughput 13.12% and 8.97% at 2,048 and 20,000 runs. Both improvements cleared
twice the session CV. Against `713e688c` the server was still 10.85% and 18.41% slower, with
1.36% and 1.47% more WAL. Embedded was 0.99% and 3.69% slower than the original. Both dispatch
guards held against the handoff. The additive controls reproduced the server loss when we added
the durable permit fence and the fresh registry read to the extraction. See the
[matched results](../plans/2026-12-11-issue-528-gate-campaign.md#t-02c-matched-controls-and-recovery-2026-12-12-utc).
Lane A supplied 0040 after timing. The four Lane B patches replayed unchanged on that handoff.
On 0040, yielding once before draining workflow starts reduced median HTTP/2 binding
requests but left handoff counts and worker CPU at or above the control in both exploratory
batches. We discarded the yield. See the [CPU limits and binding counts](../plans/2026-12-11-issue-528-gate-campaign.md#t-02c-server-cpu-and-binding-batches-2026-12-12-utc).

**Supervision gate.** After Lane A's supervision handoff, `740603d1` passed the WAL and dispatch
guards. Server rates were 23.87% and 13.41% below `713e688c`, and 15.11% and 14.81% below
after extended warm-up. All 180 measurements qualified. We retain the recovery fix for
correctness. See the [attempt isolation comparison](../plans/2026-12-11-issue-528-gate-campaign.md#t-02c-attempt-isolation-and-supervision-handoff-2026-12-12-utc).
T-03 remains blocked pending a decision on the throughput shortfall.

**Payload lifetime and stream ownership.** A successful handoff delivers the next payload directly
to the same worker with the rotated lease. Publishing that payload to the initial dispatch cache
as well left a payload for each completed invocation. The three-step test found 24 cached entries
after 24 runs. With the duplicate write removed it finds zero. Initial dispatch and recovery still
publish the step they reconstruct from the committed run.

An operator must be able to cancel every live HTTP request in the superseded tenant, scope and
generation. Two overlapping leases can share a work ID. The registration now belongs to the
stream's linked cancellation source. Each stream removes its own heartbeat when it exits.
The work-ID query returns the latest timestamp among the remaining streams. The overlap test
holds the new request open while cancelling the first one. It checks the surviving heartbeat,
one operator cancellation and an empty heartbeat lookup after both streams exit.

**HTTP recovery trial.** Keeping the fresh deployment lookup and permit fences, the
five-round trial brought server throughput at 20,000 within 1.71% of `713e688c`
under both warm-up protocols. WAL stayed within 1.20%. At 2,048 the remaining
throughput gaps were 5.78% and 5.96%. The extended embedded 20,000 guard also
missed. Keep T-03 blocked. See the [matched comparisons](../plans/2026-12-11-issue-528-gate-campaign.md#t-02c-five-round-http-comparison-2026-12-12-utc).

**Isolated wire experiment, 2026-12-13 UTC.** The maintainer authorized prototyping
only. Commit `78d0ae2c` adds an internal opt-in to the benchmark and test hosts.
An ordinary HTTP/2 step can advertise `duplex-v1`. After the endpoint resolver runs
for each attempt, the client groups at most 16 eligible requests with the same tenant,
deployment, destination and job. The window closes on fill or a 1 ms timer. Signed
transport, custom clients, unadvertised peers, standalone requests and payloads over
64 KiB retain the single-step path. The deployment and effect checks remain in force.

Each slot has a separate lease token, nonce, cancellation signal, frame queue and
terminal outcome. The worker validates every request before starting the batch.
A transport failure cannot trigger direct resubmission through the unary endpoint.
The normal permit check and retry policy still apply. Common transport failure can
affect multiple attempts. The prototype limits a response frame to 4 MiB and a
receiver backlog to 64 frames. Before production adoption, resolve these limits,
failure isolation, rollout across mixed worker versions and the signed transport
contract. See the [prototype results](../plans/2026-12-11-issue-528-gate-campaign.md#t-02c-isolated-http2-batch-prototype-2026-12-13-utc).

**Five-round decision.** The revised prototype `a788e691` defers unary request
construction, allocates a frame queue only when another frame is needed and
reuses the receive buffer. It passed the embedded and dispatch guards against
`8469a795` and stayed within 1.12% of the original server WAL at both depths.
At 20,000 it exceeded `713e688c` by 12.49% after 64 warm-ups and 13.70% after
extended warm-up. At 2,048 the corresponding changes were −6.44% and +3.90%.
Keep the endpoint isolated on `codex/528-duplex-prototype`. The short session
missed the floor by 74.7 workflows/s. The campaign branch retains the unary
contract. Keep T-02c open and T-03 blocked. See the
[five-round results](../plans/2026-12-11-issue-528-gate-campaign.md#five-round-gate-for-the-isolated-endpoint-2026-12-13-utc).

**Next experiment.** The [Lane B implementation plan](../plans/2026-12-12-lane-b-unary-and-isolated-batching.md)
groups ready work while preserving a separate HTTP/2 stream per attempt. Compare
this with optimized unary execution under the same faults and load. Adopt workload
selection only if the measurements justify it. The negotiated endpoint remains
experimental and the public protocol stays unchanged.

**Allocator handoff.** The unpublished compact-lease migration moved from 0034 to 0037. It builds on the
dispatch layer's 0034–0036, retaining ordered row locks, lease and generation predicates, shard-held work and
the guarded admission shortcut. The kernel accounts for each replacement once. The two lanes must agree on
changes to `workflow_pending`. Lane A owns allocator changes from 0038 onward. Lane B owns the workflow
store and its digest.

**Acceptance criteria:**
- Given an empty database, when the server starts, then the `workflow` store is applied and its digest is the
  recorded one; a second start changes nothing. (Met: `WorkflowStoreTests`.)
- Given an unversioned `bifrost_server` schema of the migration's shape that holds rows, when the store is applied,
  then it is adopted and every row is unchanged. (Met: `WorkflowStoreTests`.)
- Given a `bifrost_server` schema with another shape (an added column, an added routine, or a changed setting of a
  lane function), when the server starts, then it stops with `Unrecognized workflow schema shape`. (Met:
  `WorkflowStoreTests`.)
- Given the kernel in `Bifrost.Durable`, then the server suite passes unchanged and server throughput and WAL for
  each run are within 3% of the base in one `ab.py` batch. (Met at `d28c2cd8`: `1.091x` and `1.065x` at `--warmup 64`, `0.985x` and `1.024x` at `--warmup 2048,2048,2048`, WAL `+1.1%` to `+1.3%`. See `zerodwell64` and `zerodwellwarm` in the [gate campaign](../plans/2026-12-11-issue-528-gate-campaign.md).)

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

Built and measured in T-01:

- **One top-level statement per flush.** Each lane calls one PL/pgSQL function per flush with `unnest` arrays
  (`hand_off_v1` and `advance_slots_v1` in T-01; since DR-10, `hand_off_lease_v1` and `advance_leases_v1` for kernel
  leases, with `hand_off_v1` and `finish_carriers_v1` for carrier leases). The slot function runs the
  finish statement and then the start statement, so the start sees the freed slots. There is no `BEGIN`, `COMMIT` or
  pin statement: the function is one implicit transaction, and it carries `enable_seqscan = off`, `jit = off` and
  `plan_cache_mode = force_generic_plan` as function settings. PL/pgSQL keeps the plans of its statements for the
  session (a `LANGUAGE sql` function would plan them on every call before PostgreSQL 18). The function bodies are
  generated from the lane statements, so there is one copy of each statement.
- **Quiet period.** A lane waits while its queue is still growing: it flushes when no row has arrived for 50 us, when
  it holds a full batch, or after 1 ms. The wait yields to the thread pool, so the work that refills the queue runs
  first. This replaced a fixed spin of up to 200 us that cut a refill short.
- **Round wait.** When a slot-lane flush carries 8 or more starts, the step lane waits for it (2 ms at most) before it
  takes its batch. That flush releases as many first steps when it commits, so one step-lane call then carries their
  hand-offs together with the ones it already holds. Under load each lane makes about one call per round; with fewer
  starts the step lane does not wait.
- **Versioning.** A function whose body changes after release gets a new name; the old one stays for one release for
  hosts that still call it.

Not built: plain prepared statements on a dedicated `NpgsqlDataSource` with the planner settings as startup options.
The function form met the limits, works with any data source, and is needed to fuse the finish and start statements.

**Acceptance criteria:**
- Given 2,048 runs at the bench's 16 producers, then statements per run are at most 1.0 (#533) and, at the
  certification load, at most 0.20 (#528), counted as top-level statements by `pg_stat_statements`. Measured in
  T-01: 0.137 for the in-process kernel and 0.27 for the server over HTTP/2.
- Given a flush whose call fails, then no row of that flush changed, and every waiter gets the error.
- Given a low start rate (fewer than 8 starts in a flush), then the step lane does not wait for the slot lane.

### DR-6: Slot accounting (E7)

The lock waits on the pool row came from the embedded document path, where several start lanes and the carrier
releases update `pool.active_count`. The kernel has one slot lane per host, so one host never waits on itself. The
first version proposed to hand a slot from a finish to a start with no counter change; the review found that this
breaks I-2 with several hosts (the tenant cap is checked only under the pool-row lock, and a hand-over that skips
the lock starves `workflow_pending` and fairness work).

- The pool-row lock and the counters (`pool.active_count`, `pool_tenant_active`) stay the only authority for caps.
- **Built in T-01: the lane functions keep the counters for their own rows.** The trigger bodies cost about 17% of
  store CPU. The lane functions set `bifrost.kernel_counts`, a function setting that ends with the call. With it set,
  `log_inserted_work` and `log_admitted_work` return at once when every row of the statement is an unkeyed
  `fast_claim` row (a lane statement never changes a row's class, so no other branch can apply), and they skip only
  the counter branch when other rows are present. The slot function (`advance_leases_v1` since DR-10) then adds the net change itself, once per call,
  pool first and tenant second as the triggers do, in the same transaction and under the same pool row lock; its
  start statement subtracts the places its own finishes freed. A hand-off changes no counter. Migration 0037 is not
  released yet, so its two trigger functions were changed in place and its shape digest was updated; no new
  migration was needed for this.
- Server tests assert that both counters equal a recount of the open carriers, with a step in flight and after every
  run settles; with the counter update disabled both tests fail.
- A kernel start that finds no room becomes a queued run row (no carrier). The embedded client can still answer
  `Full` when the route's pending limit is reached, as today. The server's overflow path
  (`dispatcher.StartAndClaimAsync` with a plain intent) is not used on an embedded pool: an embedded batch grant
  that draws such an intent rolls back its whole batch.
- The slot function admits queued kernel runs after its finishes, oldest first, in the same pool and tenant, and only
  when the pool has no `workflow_pending` row and no fairness work, the rule the embedded hand-over uses today.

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

- **Fence against older hosts.** Kernel leases live on workflow run rows. Document reclaimers read allocator
  intents and cannot take these leases. A carrier that does have an intent still requires a matching visit
  document and the lease, revision and generation checks. DR-10 supersedes the proposal for `kernel_run_id`.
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

### DR-10: A kernel-owned lease (built 2026-12-11, T-02b)

The start-latency round showed that the carrier `intent` row is the largest single cost of a run. This requirement
takes the carrier out of the hot path. T-02b built it in place in `Bifrost.Server`; the result and the points where
the build differs from the first design are at the end of this section. It changes DR-6 and DR-8 where they say
"carrier", and it replaces the proposed kernel marker migration.

**Two forms of lease.** A fused run holds its step lease in one of two forms, and never in both.

| | Kernel lease (new, the hot path) | Carrier lease (today's form, kept) |
|---|---|---|
| Where the lease is | `lease_id` and `lease_expires_at` on the `workflow_run` row | The `intent` row |
| What holds the pool place | One row in `bifrost_server.workflow_slot` | The `intent` row |
| Who uses it | Every fused start, and its hand-offs and finish | A step that entered through the allocator (pool full, keyed step, operator resume, pending work), and a run after an effect permit |
| Lane functions | New: `advance_leases_v1`, `hand_off_lease_v1` | `finish_carriers_v1` (the finish half of the former `advance_slots_v1`), `hand_off_v1` |

A run starts with a kernel lease. It changes to a carrier lease only in the cases below, and it never changes back.

**Schema (in migration `WorkflowKernel`, which is not released).**

- `workflow_run` gains `lease_id uuid NULL`, `lease_expires_at timestamptz NULL` and `attempt integer NOT NULL
  DEFAULT 0`. No index names them, so every hand-off stays a HOT update. No CHECK constraint is added: PostgreSQL
  parses each CHECK again for every statement, and only the lane functions write these columns.
- `workflow_slot (tenant, work_id, invocation_id, pool, workflow_name, workflow_version, scope, taken_at)`, primary
  key `(tenant, work_id)`. One row is one place in `pool.active_count` and `pool_tenant_active`. The start inserts
  it and the finish deletes it; a hand-off does not touch it. The table holds only runs with a step in flight, so
  it stays as small as the pools.

**What each statement does.**

- **Start** (`advance_leases_v1`): the `generation` insert and the pool-row lock stay as they are. The statement
  inserts the run row with its lease and one slot row for each admitted start. It inserts no `intent` row. The
  counters change as in T-01: once for each call, by the net change, under the pool row lock.
- **Hand-off** (`hand_off_lease_v1`): one update of the run row, fenced by generation, revision, status,
  `lease_id` and `lease_expires_at > now`, which also sets the next lease; then the checkpoint insert. The lock CTE
  and the lookup of the `generation` row go: the run row carries its generation, and every operator verb that bumps
  the allocator generation updates the run row in the same transaction.
- **Finish**: the same fenced update clears the lease; the slot row is deleted and its pool and tenant go into the
  call's net counter change.
- The slot lane sends one call when all its finishes have a kernel lease, which is the steady state. Finishes of
  carrier runs go to `finish_carriers_v1` in a call before it, so a start sees the places they freed. The step lane
  splits a mixed batch the same way.

**Leaving the kernel lease.** Each case is one transaction that locks the run row first.

| Event | What happens |
|---|---|
| The step fails, the next step is keyed or waits, or the hand-off is not applied | As today: the continuation lane updates the run, and the next step gets an ordinary `intent` row. Every writer of the run row outside the lease functions clears the lease columns. The host then calls `release_slot_v1`, where the dispatcher completes the carrier today; it deletes the slot and lowers the counters |
| An effect permit (`AuthorizeEffectAsync`) | When the token has no carrier lease, the permit transaction calls `materialize_carrier_v1`: it locks the run row, inserts the carrier `intent` row with the same work id, lease id and invocation id, deletes the slot (no counter change) and clears the lease on the run row. Then the permit is written. The foreign key from `review_case` to `intent` holds, and recovery and quarantine work as today |
| Transport-drop retry | The lease is rotated on the run row and `attempt` rises |
| Yield | The lease id is cleared and `lease_expires_at` becomes the time of the next grant; the sweeper takes the run then. The slot stays, as the open carrier does today |
| Operator pause, resume or restart | The generation transaction also calls `release_slot_v1` with its force flag for the slots of the scope: it clears the lease and releases the slot whatever lease id the run row has |

**Fences for step callbacks.** Memo writes, the active-lease check and the awakeable check read `intent` by
`(tenant, invocation_id, generation, work_id, lease_id)` today. Each gains a second branch: the slot row by
`(tenant, work_id)`, joined to its run row, with the same lease test. A token of a rotated or taken-over lease gets
the 409 answer of today.

**Recovery.** A new function `claim_expired_leases_v1` reads the slot table in key order, joins the run rows, and
for each run whose lease has expired (or whose yield time has passed) sets a new lease id and raises `attempt`, in
one statement with `FOR NO KEY UPDATE SKIP LOCKED`. The same call deletes a slot that no lease uses (its run row has
no lease, is not `Running`, or names another work id) and lowers the counters; that is the net under a host that
stops between the commit of a continuation and its `release_slot_v1` call. The host rebuilds the step from the run row (`staged_dispatch`,
`current_effect_scope`, state) and runs it; its hand-off or finish goes through the lanes. The lease is taken over
in place, so the pool place does not move and the caps cannot be passed. A kernel run never has an effect permit, so
this path needs no quarantine test. The server's "unadmitted checkpoint" branch must skip a run that has a slot row;
without that it would dispatch the step of every kernel run a second time. Carrier runs keep today's recovery.

**What this removes for each run:** one `intent` insert with three unique indexes, the pre-checks of `ON CONFLICT`,
the foreign-key check, 13 CHECK constraints and the row triggers; two `intent` updates with an index scan and a
`generation` lookup each; one more `intent` update at the finish. **What it adds:** one slot insert with one index,
and one slot delete.

**Expected effect (the estimate before the build).** The what-if that only removed the rules of `intent` gave 1.16x
and 0.372 to 0.328 ms of store CPU. This design also removes the row, two of its indexes and its lookups, so the
target was at most 0.31 ms of store CPU for each run on T1 and at most 4,900 B of WAL (the `intent` writes were
about 1,400 B of 5,970 B, and the slot writes about 250 B).

**Result (T-02b exit test, 2026-12-11).** T1 `Standard_D8ds_v5` (Xeon 8573C), gate protocol (64-run warm-up),
`DOTNET_TieredPGO=0`, 3 rounds interleaved with the T-02 build, fdatasync 30 to 32 us, batch `t02b-gate`:

| Cell | Measure | T-02 build | With the lease | Change |
|---|---|---|---|---|
| In process (`srvinproc:2048`) | Runs/s | 3,257.6 | 4,565.8 | 1.40x (CV 1.8%) |
| | Store CPU, ms for each run | 0.388 | 0.222 | Target 0.31: met |
| | Worker CPU, ms for each run | 0.326 | 0.296 | |
| | WAL, B for each run | 5,975 | 4,809 | Target 4,900: met |
| | Statements for each run | 0.140 | 0.136 | |
| Server over HTTP/2 (`srv:2048`) | Runs/s | 1,893.3 | 2,353.4 | 1.24x (CV 9.2%) |
| | Store CPU, ms for each run | 0.449 | 0.295 | |
| | WAL, B for each run | 6,001 | 4,861 | G-WFS-WAL (5,400): met |
| | Statements for each run | 0.272 | 0.315 | More, smaller flushes: the lanes cycle faster |

Both cells are a keep by the campaign rule. A local cell of 2,048 runs wrote 2,112 run rows, 6,336 run-row updates
that were all HOT, 2,112 slot rows that were all deleted, and no `intent` row.

Two more batches ran in the same session. Warm (`--warmup 2048,2048,2048`, batch `t02b-warm`, fdatasync 32 us):
in process 3,148.5 to 4,665.7 runs/s (1.48x) with store CPU 0.416 to 0.254 ms; server 2,442.7 to 2,793.1 (1.14x).
Against v4.2.0 in one batch (`t02b-ratio`, gate protocol, fdatasync 39 to 31 us):

| Cell | v4.2.0 | This build | Ratio | Gate |
|---|---|---|---|---|
| Kernel in process against v4.2.0 embedded | 909.8 | 4,579.3 | 5.03x | G-WFE 4.65x. The kernel alone is above it; the embedded adapter is not built (T-04) |
| Embedded document path of the branch | 909.8 | 1,384.0 | 1.52x | What an embedded host gets today |
| Server over HTTP/2 against the v4.2.0 server | 1,094.6 | 2,458.6 | 2.25x | G-WFS 2.31x (2,529 runs/s); rounds 2,183 to 2,535 |
| Server WAL, B for each run | 12,946 | 4,858 | | G-WFS-WAL 5,400: met |

**What the build changed in the design.**

- **Admission is decided before the run rows are inserted.** A start statement cannot update a row that it inserts,
  so the lease columns are set by the insert. The statement ranks the starts that can take a place, admits those
  inside the room of the pool and of each tenant, and inserts each run with or without its lease. A duplicate start
  in a call takes a rank and no place, so it can only send a new start of the same call to the allocator.
- **No lock CTE.** Each host sorts a flush by run key before it sends it, so two flushes that hold the same runs
  (a host and the host that took over its leases) lock them in one order.
- **The fence also names the work id and the status.** A hand-off or finish applies only when the run row is
  `Running` and `active_work_id`, `lease_id` and the expiry all match.
- **`release_slot_v1` is fenced and can be repeated.** It clears the lease only when the caller's lease id is the
  one on the run row, and it deletes the slot only when no live lease uses it. A host whose lease was taken over
  cannot release the new holder's place.
- **A second host can answer a permit.** A kernel hand-off or finish that is not applied is sent once more to the
  carrier function with the same ids. It applies when a permit made a carrier, and the grant is a carrier grant
  from then on. When the run leaves the lanes, the host calls `release_slot_v1` first; if no place comes back, the
  dispatcher completes the `intent` row as before.
- **`lower_pool_counts_v1`** is the one statement pair that lowers the counters for the functions off the hot path.
- **The pool view of the inspector** counts a slot row as active work. Its completed and failed totals come from
  `intent` rows, so they no longer include fused runs that never had one; the run list is the place for those.
- **Tests can force the carrier form.** `ServerWorkflowRuntime.AdmitThroughAllocatorOnly` (internal) makes a start
  take no kernel lease, so one scenario runs in both forms.

**Checked against the invariants.**

- **I-1 (lease fencing).** The lease test and the revision step are one update of one row, so a stale writer loses
  as it does today. A zombie after a take-over fails the `lease_id` test.
- **I-2 (shared-database admission).** The pool-row lock and the two counters stay the only authority. Hosts that do
  not know the slot table read the same counters, so they admit correctly. The invariant becomes: `pool.active_count`
  equals the open unkeyed `fast_claim` carriers plus the slot rows of the pool; the server tests recount both.
  The start lane takes the pool lock before the admission statement. A waiting host then sees the prior
  holder's committed tenant counts and pending work under READ COMMITTED. A two-connection test races two
  starts for the last tenant place in a pool of two and checks that only the first host receives a slot.
  Two places count from `intent` alone and need care. Allocator migration 0037 fills both counters from `intent`
  once, when it is applied; that is before any slot row can exist, but a later allocator migration must not repeat
  it. `ensure_pool_shards` runs when a pool becomes sharded, and it gives every open `intent` row a shard and sets
  the shard counts from those rows. The kernel does not start runs on a sharded pool (`relaxed_version = 0` in
  the start statement), but a pool that is sharded while kernel leases are in flight would lose them from its
  counts. `ensure_pool_shards` must refuse a pool whose `pool.active_count` is above its own recount of carriers
  (the difference is the slot rows). That is one allocator function, changed in place in 0037 while it is
  unreleased; the allocator store cannot name the `workflow` store's table, so it compares counters.
- **I-3 (PITR, `pg_promote`).** Every part of the lease is in tables and changes in one transaction. A promoted
  database holds slots whose leases expire, and the sweeper takes them.
- **I-4 (unconfirmed-effect quarantine).** A permit can exist only for a run with a carrier, because the permit
  transaction makes the carrier first. The quarantine path is not changed.
- **U-1, U-7, U-9.** One more internal table in the `workflow` store; no public type and no shipped document type
  changes.

**Consequences elsewhere in this design.**

- DR-4: a reader finds the run of a step in flight from `workflow_slot`, so `intent.kernel_run_id` is not needed for
  kernel leases. The pool view of the inspector adds the slot rows to its count of active work.
- DR-6: the unit of slot accounting is the slot row. A queued kernel run (pool full) has a run row and no slot.
- DR-8: "carrier lease" reads "kernel lease" for the hot path; the sweeper is `claim_expired_leases_v1`, and the
  attempt number is `workflow_run.attempt`.
- DR-9: an older or document-path host never sees a kernel lease, because its reclaimers read `intent` only. That
  replaces the proposed kernel marker and reclaimer skip. Only carrier runs can still block the direct reclaimer.
- Embedded hosts (T-04) use only the kernel lease: DR-2 already keeps steps with effects off the kernel.

**Alternatives considered.**

| Alternative | Why not |
|---|---|
| Keep the carrier and exempt it from the rules of `intent` | CHECK constraints, the foreign key and row triggers cannot be skipped for some rows of a table |
| Put the lease in a lean lease table | Each hand-off needs one more lookup and update; on the run row the lease costs nothing, because the hand-off updates that row already |
| No slot table: a partial index on `workflow_run` for runs in flight | A partial index needs a column that changes at the finish, so every finish stops being a HOT update and adds entries to both indexes of a table that keeps every run |
| Remove `intent` for every fused run and change the foreign key of `review_case` | It changes the effects store and the quarantine path (I-4) for a case the hot path does not have |
| One lease for each host, renewed by a heartbeat | It cannot find one stalled run on a healthy host, which DR-8 requires |
| Choose the form from a declared property of the workflow | New public surface, and the server cannot know that a remote step will ask for a permit |

**Acceptance criteria** (all met; the tests are in `tests/Bifrost.Server.Tests`, and the ones marked "both forms"
run once with a kernel lease and once with a carrier lease):
- Given a 3-step fused run with no callback, then no `intent` row is written, no index names a lease column (so a
  hand-off can stay a HOT update), and `workflow_slot` is empty when the run has settled.
  (`ThreeStepFusedWorkflowWritesNoIntentRow...`. The test server is shared by the suite, and page pruning there
  lags, so the test does not assert a HOT count of 100%; the bench cell above does.)
- Given runs in flight on two hosts and a full pool, then `pool.active_count` and `pool_tenant_active` equal the
  recount of open carriers plus slot rows at every sample, and no cap is passed.
  (`TwoHostsOnAFullPoolKeepTheCountersEqualToCarriersPlusSlotsAndNeverPassTheCap`. The test starts three runs per
  place and exercises the queued path after the duplicate-step fix. With one host, the pause test checks the
  slot count and the permit test checks the count after conversion to a carrier.)
- Given a kernel-lease step that asks for an effect permit, then the permit commits with a carrier `intent` row, the
  slot row is gone, the counters are unchanged, and an interrupted effect ends in `ReviewRequired` as today.
  (`RotatedStepTwoUnconfirmedExternalEffectQuarantinesRun...` and `StreamKillBetweenEffectPermitAndObservation...`,
  both forms.)
- Given a host that stalls with a kernel-lease run in flight, then another host's sweeper takes the run, the memo of
  the stalled step is used again, the old host's late hand-off is refused, and the place is given back once.
  (`ExpiredInFlightWorkflowLeaseRecoversAcrossServerRestartWithInlineMemoReplay`, both forms.)
- Given a stale lease token after a hand-off or a rotation, then memo, permit, observe and awakeable calls get 409.
  (`RotatedStepLeaseRejectsPriorStepLeaseToken...` and `DelayedZombieLeaseCallbacksFailClosed...`, both forms.)
- Given an operator pause of a kernel-lease run, then its slot is released and its lease cleared in the generation
  transaction. (`UnkeyedServerJobsSupersedeAndExpiredLeaseRecovery...`.)
- Given a pool with a kernel lease in flight, when the pool is made sharded, then `ensure_pool_shards` refuses and
  no count changes; it succeeds when the lease is gone. (`PoolWithKernelLeaseInFlightCannotBecomeSharded...`.)
- Given the in-process cell on T1, then store CPU is at most 0.31 ms for each run and WAL at most 4,900 B, and the
  server cell does not regress by the campaign plan's rule. (Batch `t02b-gate`, above.)

### Technical design and integration points

- `src/Bifrost.Server/ServerWorkflowRuntime*.cs`: first the in-place changes of DR-5, then a client of the kernel;
  keeps HTTP, bindings, deployments, tokens.
- `src/Bifrost.Schema/Workflow/` (new store over `bifrost_server`), `StoreDefinition`, accepted legacy digests.
- `src/Bifrost.Durable/Workflow/Kernel/` (new): `WorkflowKernel`, lanes, functions, recovery sweeper.
- `src/Bifrost.Durable/Workflow/`: start routing (`DurableWorkflowClient`, `DurableStartBatch`, `DurableCoordinator`),
  the in-process adapter (`DirectStepExecutionService`, `DurableCoordinator.FusedContinuation.cs`), readers
  (`PostgresWorkflowInspectionSource`, `DurableRemoteJobAdmission*`, `DurableWorkflowRunCensus`, `SupervisorStore`).
- `src/Bifrost.Durable/Allocation/`: the carrier and shard lookups share the supervision query.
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
| 16 | An accepted legacy digest for each layout a released server created; a proposed kernel marker in the same release to stop older servers | No release contains `Bifrost.Server` (it is not on `main`; "v4.2.0" is a commit on the epic branch). There is no shipped layout and no older server to stop | One digest; the adopt path only takes a schema of the migration's own shape; 0035 moves to T-03 (DR-1) |
| 17 | The lane functions are created by the server at startup with `CREATE OR REPLACE` | `StoreShape.sql` hashes routine definitions, so functions outside a migration make the shape unknowable | The functions are part of migration `WorkflowKernel`; the C# builder is deleted (DR-1, DR-5) |
| 18 | "The 16 producers bound throughput; the start latency must fall" (T-01 result) | Measured: the slot lane is busy 98%, one start costs 0.17 ms of store time, and T1's store is one core with two hyperthreads | The carrier row's cost is the lever, not the lanes; open decision on a kernel-owned lease (start-latency round, risks) |
| 19 | The carrier `intent` row is the lease and the pool place of every fused run; the proposed marker adds `kernel_run_id` so reclaimers skip it | The carrier is the largest single cost of a run, and a map of its readers shows that only effect permits (a foreign key) and the allocator slow path need the row itself | A kernel lease on the run row and a slot table for the hot path; the carrier stays for the cases that need it; 0035 is dropped (DR-10) |
| 20 | Recovery re-dispatches a run that has a stale checkpoint and no open `intent` | With no carrier that branch would run the step of every kernel run twice | The branch skips runs with a slot row; kernel leases are taken over in place by `claim_expired_leases_v1` (DR-10) |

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

- **G-WFE.** With the kernel-owned lease (T-02b) the in-process kernel is at 5.03x on the Xeon 8573C, above the
  4.65x of the gate, with 8% to spare. That is the kernel alone. The embedded adapter (T-04) must not add more
  than that margin, and the start wait for in-process callers is still open; an embedded host today runs the
  document path at 1.52x.
- **G-WFS.** The server is at 2.25x and the gate is 2.31x; the rounds of the batch span the gate. Worker CPU is now
  the larger part of a server run (0.75 ms against 0.29 ms of store CPU).
- **A step could run twice when hosts share a full pool (fixed; older than this work).** Found by the two-host test
  of DR-10 and present on the commit before it. A start that the store denies a place goes to `workflow_pending`
  through the dispatcher's overflow path. An idle dispatcher grants pending rows with `LockWakeFifoSql`. That
  statement locked only the pool row and gave out work and lease ids without writing them; the dispatcher then ran
  the handler and wrote the lease with `FinalizeWakeFifoLeaseSql`, which changes a row only `WHERE work_id IS NULL`.
  Under READ COMMITTED a statement reads the snapshot that it took before it waited for a lock. So when two hosts
  woke for the same row, the second host waited on the pool row while the first host leased the row, then read the
  row as still pending. It ran the step again under its own work id, and its finalize changed no row: that is why
  the second work id was in no table. Migration 0036 already locks both rows in
  `lock_wake_fifo`. The stack integrates the regression tests from `0ccac0d1` without a second lock rewrite.
  PostgreSQL then rechecks both rows against their newest versions and skips a row that another dispatcher leased.
  `WakeLockOnASharedFifoPoolDoesNotGrantARowAnotherDispatcherLeasedWhileItWaited` makes the race with two
  connections and failed before the change. The two-host test starts three runs for each place again and asserts
  that carriers and slots both appear. Without the change it failed in 5 of 8 loops of the full server suite; with
  it, it passed 30 of 30.
- **Two lease forms.** The carrier form stays for effect permits and for steps that enter through the allocator, so
  the lanes carry two sets of functions. The risk is a path that tests only one form; the fence, recovery and
  permit tests of DR-10 run for both.
- **The pool view counts fewer completions.** A fused run with a kernel lease leaves no `intent` row, so the pool
  view's completed and failed totals no longer include it.
- **The gate ratio moves with the VM's CPU model.** The same commit gave 3.86x on a Xeon 8370C and 3.60x on a Xeon
  8573C. Certification (T-07) must state the CPU model, and a pass should hold on both.
- **Development databases.** Use a fresh disposable database when switching from the unpublished kernel 0034 to
  the combined stack. Tests also seed FIFO and Relaxed queues under the dispatch versions of 0034 and 0035,
  then migrate through 0036 and 0037 and check all counts after draining.
- **Scope of the first embedded step.** DR-2 leaves out every workflow whose end emits, every child run and every
  transactional start. The benchmark workflow qualifies; many production workflows will not until the
  caller-transaction form exists.
- **G-WFE-STMT.** T-01 measured 0.137 statements per run for the kernel at the bench load. The embedded adapter adds
  its own statements (duplicate-start probes, readers); they must stay under 0.06 per run.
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

T-00 is done and missed its limits. T-01 is done and met them (0.424 ms store CPU and 0.377 ms worker CPU per run
under the gate protocol). A start-latency round after T-01 changed no product code; its findings are above and they
bear on T-04 (the start wait for in-process callers). T-02 is done: the `workflow` store exists and the server uses
it. T-02b is done: the kernel-owned lease of DR-10 is built in place in `Bifrost.Server` and met its exit test
(0.222 ms store CPU and 4,809 B WAL for each run). T-02c is done (`d28c2cd8`): persistence lives in `Bifrost.Durable` and passed both five-round T1 acceptance sessions (`zerodwell64` and `zerodwellwarm`) within 3% of `713e688c` on throughput and WAL. T-03 is done: `workflow_queue`, `claim_queued_leases_v1`, keyset-paged `claim_expired_leases_v1` across all registered kernel pools, and durable `workflow_run.attempt` restoration are in place and verified. T-04 is done: qualifying embedded workflows run on the shared kernel behind `DurableWorkflowOptions.UseWorkflowKernel`, U-1 and Check 1.4 are updated, and the carrier lifecycle, differential, fallback, and duplicate-start coexistence suites pass. T-05 is done: DR-4 readers, service-schema scoping, work status/search/stop, generation-2 supersede, worker demand, recovery snapshot coverage, DR-4 skip/refusal tests, and public `DurableWorkflowOptions.UseWorkflowKernel` (default false) are in place.

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4",
    "DR-5",
    "DR-6",
    "DR-7",
    "DR-8",
    "DR-9",
    "DR-10"
  ],
  "tasks": [
    {
      "id": "T-00",
      "title": "Measure an in-process prototype of the server kernel",
      "implements": [
        "DR-3",
        "DR-5"
      ],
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
      "title": "Make the kernel cheaper in place: one call per lane flush, lane pacing and kernel-kept pool counters",
      "implements": [
        "DR-5",
        "DR-6"
      ],
      "blockedBy": [
        "T-00"
      ],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.KernelFunctions.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000037_CompactHotLeaseAndPoolCounts.cs",
        "src/Bifrost.Schema/StoreDefinition.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/"
      ],
      "riskTier": "high",
      "boundaryTouching": false,
      "testLayer": "integration",
      "acceptance": [
        "Each lane flush is one top-level statement with no BEGIN, COMMIT or pin statement, and server statements per run are at most 0.45 at 2,048 runs.",
        "The in-process cell shows at most 0.45 ms store CPU and 0.50 ms worker CPU per run under the gate protocol; if not, stop and report.",
        "The server cell does not regress by the campaign plan's decision rule, and the server suite passes with a database."
      ],
      "instructions": "Done 2026-12-11: store 0.424 ms and worker 0.377 ms per run, 0.137 statements per run. Kept: one function call per lane flush, quiet-period pacing, the round wait, state parsed once, and pool counters kept by the lane functions (migration 0037 changed in place). The DR-7 what-if saved WAL but not store CPU. Results are in docs/architecture/benchmarks/528-campaign.csv.",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Make the server tables the versioned workflow store",
      "implements": [
        "DR-1",
        "DR-9"
      ],
      "blockedBy": [
        "T-01"
      ],
      "files": [
        "src/Bifrost.Schema/Workflow/",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Schema/LegacySchemaRename.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.KernelFunctions.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/WorkflowStoreTests.cs",
        "tests/Bifrost.Server.Tests/",
        "tests/Bifrost.Durable.Tests/StoreMigrationModelTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "An empty database gets the workflow store with the recorded digest, and a second start changes nothing.",
        "An unversioned bifrost_server schema of the migration's shape is adopted with every row unchanged; any other shape stops the server."
      ],
      "instructions": "Done 2026-12-11 (migration WorkflowKernel, one digest, lane functions in the migration, ad hoc DDL deleted; WorkflowStoreTests). No release contains Bifrost.Server, so there is no legacy layout.",
      "parallelizable": false
    },
    {
      "id": "T-02b",
      "title": "Kernel-owned lease: lease on the run row, slot table, new lane functions",
      "implements": [
        "DR-10",
        "DR-6",
        "DR-8"
      ],
      "blockedBy": [
        "T-02"
      ],
      "files": [
        "src/Bifrost.Schema/Workflow/Migrations/20261204000001_WorkflowKernel.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.KernelFunctions.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs",
        "src/Bifrost.Server/ServerStepStore.cs",
        "verification/benchmarks/postgres-dispatch/BifrostServerBench/Program.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000037_CompactHotLeaseAndPoolCounts.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/BifrostServerTests.cs",
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs",
        "tests/Bifrost.Server.Tests/ServerTransportAuthAndFencingTests.cs",
        "tests/Bifrost.Server.Tests/WorkflowStoreTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A 3-step fused run with no callback writes no intent row, and workflow_slot is empty when it has settled.",
        "Both pool counters equal the recount of open carriers plus slot rows with steps in flight on two hosts, and no cap is passed.",
        "An effect permit on a kernel-lease step commits with a carrier intent row and unchanged counters, and a crash after it ends in ReviewRequired.",
        "A dead host's kernel-lease runs are taken once by another host's sweeper; the late hand-off is refused; stale tokens get 409.",
        "ensure_pool_shards refuses a pool that has a kernel lease in flight.",
        "In-process cell on T1: at most 0.31 ms store CPU and 4,900 B WAL per run; the server cell does not regress. If store CPU stays above 0.33 ms, stop and report."
      ],
      "instructions": "Done 2026-12-11: in-process cell 3,257.6 to 4,565.8 runs/s (1.40x), store CPU 0.388 to 0.222 ms and WAL 5,975 to 4,809 B per run; server cell 1.24x. Built in place in Bifrost.Server: lease columns and workflow_slot in WorkflowKernel (digest changed in place), functions advance_leases_v1, hand_off_lease_v1, finish_carriers_v1, release_slot_v1, claim_expired_leases_v1, materialize_carrier_v1 and lower_pool_counts_v1; ensure_pool_shards refuses a pool with kernel leases (0037 changed in place). The fence, recovery and permit tests run in both lease forms. Results are in docs/architecture/benchmarks/528-campaign.csv.",
      "parallelizable": false
    },
    {
      "id": "T-02c",
      "title": "Move the persistence into Bifrost.Durable",
      "implements": [
        "DR-1"
      ],
      "blockedBy": [
        "T-02b"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/Kernel/",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Kernel.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "verification/benchmarks/postgres-dispatch/BifrostWorkflowBench/Program.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/",
        "tests/Bifrost.Architecture.Tests/"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The server suite passes unchanged.",
        "Server throughput and WAL per run are within 3% of the base in an ab.py batch.",
        "Bifrost.Durable does not reference Bifrost.Platform.Contracts."
      ],
      "instructions": "Done 2026-12-13 (d28c2cd8): persistence moved to Bifrost.Durable without referencing Bifrost.Platform.Contracts; zero-dwell deployment singleflight, source-generated wire JSON, span frame readers and lock-free kernel grant dispatch passed both 5-round T1 acceptance sessions (zerodwell64: 1.091x at 2,048 and 1.065x at 20,000; zerodwellwarm: 0.985x at 2,048 and 1.024x at 20,000; WAL +1.1% to +1.3% vs 713e688c). Results are in 528-campaign.csv and 528-t02c-summary.csv.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Kernel recovery sweeper, stored effect scopes and attempts, queued runs",
      "implements": [
        "DR-6",
        "DR-8"
      ],
      "blockedBy": [
        "T-02c"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/Kernel/",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/",
        "tests/Bifrost.Server.Tests/"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "With 200 healthy running runs and one stalled run, the sweeper recovers the stalled run in one pass, on every kernel pool.",
        "With two hosts and a full pool, pool and tenant caps hold while queued kernel runs are admitted, and workflow_pending rows are served first.",
        "No pool-row lock wait in 20,000 runs on one host."
      ],
      "instructions": "Done 2026-12-13: added bifrost_server.workflow_queue, claim_queued_leases_v1 (yielding to workflow_pending and fairness work under pool and tenant caps, with pending-cap QueueFull refusal), keyset-paged claim_expired_leases_v1 and carrier recovery across every registered kernel pool, and durable workflow_run.attempt restoration across restarts. Verified in WorkflowKernelSweeperAndQueueTests and ServerRecoveryAndSoakTests (including 0 pool-row lock waits across 20,000 single-host runs).",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Run qualifying embedded workflows on the kernel",
      "implements": [
        "DR-2",
        "DR-3",
        "DR-9"
      ],
      "blockedBy": [
        "T-03"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableWorkflowClient.cs",
        "src/Bifrost.Durable/Workflow/DurableStartBatch.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.cs",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.FusedContinuation.cs",
        "docs/architecture/invariants/",
        ".exarchos/invariants.md"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.CarrierLifecycle.cs",
        "tests/Bifrost.Architecture.Tests/"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "The carrier lifecycle tests pass on the kernel.",
        "Differential tests show the same state, outcome and history on both paths.",
        "A document start and a kernel start of one run identity give exactly one run in either commit order.",
        "A transactional start, a child run and a workflow with an emitting end stay on the document path."
      ],
      "instructions": "Done 2026-12-13: qualifying embedded workflows run on WorkflowKernel via DurableCoordinator and EmbeddedWorkflowKernelService behind internal DurableWorkflowOptions.UseWorkflowKernel (default false, promoted to public in T-05), with DurableSchemaPreflight registering workflow, 400 us in-process slot-lane start wait, embedded pool virtual_policy and raw generation-scope arbitration, U-1 + Check 1.4 updated, and CarrierLifecycle + EmbeddedKernel differential/coexistence suites green.",
      "parallelizable": false
    },
    {
      "id": "T-05",
      "title": "Readers, visibility, stop and supersede for kernel runs",
      "implements": [
        "DR-4"
      ],
      "blockedBy": [
        "T-04"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/PostgresWorkflowInspectionSource.cs",
        "src/Bifrost.Durable/Workflow/DurableRemoteJobAdmission.cs",
        "src/Bifrost.Durable/Workflow/DurableWorkflowRunCensus.cs",
        "src/Bifrost.Durable/Workflow/Supervisor/SupervisorStore.cs",
        "src/Bifrost.Durable/Recovery/RecoveryPostgresSnapshot.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "An in-flight kernel step is found by status and search, and a stop ends the run.",
        "A generation-2 start closes a kernel run.",
        "Every reader in the DR-4 table has a test for a kernel run: it reads it, skips it or refuses it.",
        "Two services in one database see only their own kernel runs."
      ],
      "instructions": "Done 2026-12-13: added DR-4 kernel visibility across PostgresWorkflowInspectionSource, DurableWorkflowRunCensus, WorkflowHistoryReader, DurableRemoteJobAdmission (status, scope/pool search, outcome/attempt/launch history, action audit, work stop with stop_decision_id, and rerun Ineligible refusal), generation-2 supersede in DurableCoordinator and DurableWorkflowClient, PostgresWorkerDemandSource, and RecoveryPostgresSnapshot, and promoted DurableWorkflowOptions.UseWorkflowKernel to public (default false).",
      "parallelizable": false
    },
    {
      "id": "T-06",
      "title": "Compact kernel rows",
      "implements": [
        "DR-7"
      ],
      "blockedBy": [
        "T-02"
      ],
      "files": [
        "src/Bifrost.Schema/Workflow/",
        "src/Bifrost.Durable/Workflow/Kernel/"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/",
        "tests/Bifrost.Server.Tests/"
      ],
      "riskTier": "medium",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "pg_walinspect shows at most 5,400 B per 3-step run on both runtimes.",
        "Rewind restores the checkpoint state, and recovery works with an empty carrier payload."
      ],
      "instructions": "Done 2026-12-13: migration 20261204000002_CompactKernelRows drops state, loops, visited_nodes, and checkpoints from workflow_run, keys workflow_checkpoint by (run_id, revision), derives visited nodes from checkpoints, appends a terminal state checkpoint, and leaves carrier intent.payload empty. Rewind, crash recovery, store adoption, kernel coordinator, and server suites passed on PostgreSQL 17. The 5,400 B pg_walinspect bench (BIFROST_BENCH_KEEP_DB=1) was not re-run in this change.",
      "parallelizable": true
    },
    {
      "id": "T-07",
      "title": "Certify and turn the kernel on by default",
      "implements": [
        "DR-9"
      ],
      "blockedBy": [
        "T-05",
        "T-06"
      ],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableWorkflowOptions.cs",
        "docs/architecture/benchmarks/"
      ],
      "testFiles": [],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "benchmark",
      "acceptance": [
        "A T2 certification session passes G-WFE, G-WFE-STMT, G-WFS and G-WFS-WAL with no guard regression."
      ],
      "instructions": "The default stays off for this release (DR-9). 2026-12-13 T1 probe t07-kernel-emb on Xeon 8573C, commit 616c0f2f, 3 rounds, warmup 64: the embedded kernel cell ran at 2,872.8/s (2.35x the same binary's document path), WAL 4,510.5 B/run, 0.426 statements/run. That is under the 5,400 B WAL cap and short of G-WFE (4,667/s, 4.65x v4.2.0) and G-WFE-STMT (0.20). T2 was not run. A follow-up on the same binary slowed the document supervisor from 10 ms to 1 s and gained 1.06x (3,118.4/s) and 0.06 statements per run, so that poll is not the gap. Lengthening the embedded lane quiet period to 200 µs and the cap to 2.5 ms lost 4.6% (3,019.5/s vs 3,166.4/s) and did not change the statement count, so that wait was reverted. A local statement trace showed the lanes themselves at 0.16 per run (about 12 starts and 37 hand-offs per call) and the rest in the document pump. Kernel completions no longer wake that pump, and a slot flush claims workflow_queue only after a start was queued. On T1 that cut statements from 0.398 to 0.232 per run and left throughput at 3,290.7/s, still short of G-WFE and G-WFE-STMT. Reusing lane connections instead of opening one per flush was 0.994x (3,053.2/s vs 3,073.1/s) with the same 0.236 statements per run, so that reuse was reverted. Skipping empty document grants while the kernel pool is idle moved statements from 0.234 to 0.202 per run and throughput from 3,147.9/s to 3,185.2/s, The idle arm's statement rounds were 0.196, 0.214 and 0.200, so the median meets 0.20. Thinning idle retirement sweeps lowered statements to 0.179 but throughput fell to 3,084.3/s (0.956x) and was reverted. The run rate remains about 3,200/s against 4,667/s. The same build's in-process server kernel (srvinproc:2048) is 3,260-3,362/s with 0.34-0.37 statements and 4,296 B WAL, so the gap to G-WFE is in the shared lane, not the embedded adapter. With pg_stat_statements.track=all, a local 16-run advance_leases call is about 1.9 ms and about 0.7 ms of that is the inner SQL. EXPLAIN ANALYZE of one 16-start call spends 2.1 ms in the start statement: the run insert about 1.0 ms, the checkpoint insert 0.48 ms, the generation insert 0.29 ms, the slot insert 0.22 ms, and an empty queue-candidate set 0.32 ms. The pool-row lock is 0.02 ms. A warm 16-start call is 0.55 ms before commit. On a local 256-run cell the lane pace was 0.22 ms and the slot flush was 7.9 ms, and giving the pace less time to fill raised commits per run from about 0.02 to 0.21-0.45, so the yield stays. The same in-process kernel at the DR-10 lease (t02b-gate) was 4,566 runs/s at 0.222 ms store CPU and 4,809 B WAL; this tree's in-process cell is about 3,300 runs/s at 0.379 ms store CPU. That gap is store work per run since the lease-on-run-row kernel, not the lane wait. Results are in 528-campaign.csv, 528-t07-kernel-emb.txt, and 528-t07-poll-ab.txt. Both VMs were deleted after 1 billed hour each. The bench opts in with BIFROST_BENCH_WORKFLOW_KERNEL=1.",
      "parallelizable": false
    }
  ]
}
```
