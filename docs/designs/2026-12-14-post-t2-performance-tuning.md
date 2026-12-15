# Post-T2 performance tuning: KeyedRelaxed, low-depth HTTP/2, G-WAL, and kernel run readers

Date: 2026-12-14. Status: proposed. Base: `a90ae807` (`main`, post-`v4.1.0-rc.8`).
Sources: [T2 shared-kernel certification](../architecture/benchmarks/2026-12-14-t2-kernel-certification.md),
[T2 throughput summary](../architecture/benchmarks/postgres-dispatch-2026-12-14-t2-summary.csv),
[T2 open-loop latency summary](../architecture/benchmarks/postgres-dispatch-2026-12-14-t2-latency-summary.csv),
[#525](https://github.com/lvlup-sw/bifrost/issues/525), [#528](https://github.com/lvlup-sw/bifrost/issues/528), and
[#533](https://github.com/lvlup-sw/bifrost/issues/533).

## Design & Rationale

### Problem Statement

The December 14 T2 qualification at `25fe4c34` (`Standard_FX8mds_v2`, Xeon Platinum 8573C, 2 store vCPUs, 2 worker
vCPUs, `fdatasync` 44 us) certified the shared workflow kernel (`G-WFE` `6,138.5 runs/s`, `4.830x` `v4.2.0`;
`G-WFE-STMT` `0.160 stmts/run`; `G-WFS-WAL` `4,098.8 B/run`; `G-LAT` `5.92 / 10.17 ms` at `1,000/s`) and exposed four
remaining performance and adoption gaps:

| Priority | Gap in T2 (`25fe4c34`) | Empirical evidence | Target gate |
|---|---|---|---|
| **P0 (`DR-1`)** | `KeyedRelaxed` 20k regression, `4,000/s` open-loop saturation, and `64`-job wake lag | `20k`: `11,409.7/s` vs `13,694.3/s` `v4.2.0` (`0.833x`, guard requires `>= 0.97x`); `4,000/s`: `3/5` saturated (`1,153/s` achieved); `64`: `3,062.2/s` vs Restate `3,809.5/s` (`first_handler_s 8.2 ms`) | `20k >= 13,300/s` (`>= 0.97x` `v4.2.0`), `4,000/s` `0/5` sat (`p99 <= 25 ms`), `64 >= 3,900/s` |
| **P1 (`DR-2`)** | `Bifrost.Server` standalone-job per-job permit SQL (`1.031-1.203 stmts/job`) and `G-WAL` (`920.1 B/job`) | `64` jobs fell `3,787.0/s` (`v4.2.0`) to `1,576.4/s` (`2.09x` bimodal); `4,000/s` HTTP/2 `p99` rose `33.76 -> 52.35 ms`; `srvdrain:20000` WAL `920.1 B/job` (`+20.1 B` over `900 B`) | `stmts/job <= 0.15` at `20k`, `64` HTTP/2 jobs `>= 3,600/s` (`spread <= 1.45x`), `G-WAL <= 900 B/job` |
| **P2 (`DR-3`)** | `Bifrost.Server` workflow `20k` bimodality (`2.09x` spread) and `64` / `2,048` HTTP/2 rate vs Restate `.NET` (`G-WFS`) | `20k` round 4 dropped to `2,073.4/s` (`1.075 stmts/run`, `db_ms 0.675 ms`); `2,048`: `3,355.2/s` (`2.301x`, Restate `3,681.5/s`, `346` deployment reads, `0.544 ms` worker CPU); `64`: `1,403.5/s` (Restate `2,169.5/s`) | `20k` spread `<= 1.25x` (`0` full `workflow_run` sweeps), `2,048 >= 2.35x` `v4.2.0` and `>= 3,700/s`, `64 >= 2,200/s` |
| **P3 (`DR-4`)** | Typed `IWorkflowRunClient` & `AddAllRoles` blocked from `WorkflowKernel` | `WorkflowRunAccess`, `WorkflowHistoryReader.ReadUpdatesAsync`, and `CancelRunAsync` read Marten documents only; `AddAllRoles` throws when `UseWorkflowKernel = true` | Full `IWorkflowRunClient` + `AddAllRoles` parity on `UseWorkflowKernel = true` (`PublicAPI.*.txt` untouched, default stays `false` per `#533 DR-9`) |

### Applicable Invariants and Precedents

- **U-1 (`workflow-durability`)**: All persistence changes remain inside `Bifrost.Schema`, `Bifrost.Durable`, and
  `Bifrost.Server`. `src/Bifrost` takes no storage dependency. Embedded kernel readers and cancellation enter through
  `Bifrost.Durable` without using kernel flush lanes for caller-owned transactions or Wolverine outbox messages.
- **U-5, U-6, U-7**: No `AGWF*`/`AONT*` diagnostic IDs change; new internal helpers are `sealed` and state stays immutable.
- **U-9 (`idiomatic-public-api`) & append-only schema safety**: `PublicAPI.*.txt` stays untouched, `Bifrost.Durable`
  remains independent of `Bifrost.Platform.Contracts`, `DurableWorkflowOptions.UseWorkflowKernel` stays `false` by
  default (`#533 DR-9`), and because `v4.1.0-rc.8` shipped allocator migrations `0002..0041` and workflow migrations
  `0001..0002`, all SQL/PLpgSQL updates ship as append-only allocator migrations `0043` and `0044`.
- **Live Remit precedents**:
  - `zero-dwell-workflow-kernel-unary#D-2@1`: `SyncTenantFromDatabaseAsync` coalesces concurrent callers onto an
    immediate follow-up snapshot (`0 ms` delay) so committed registrations/drains are visible on endpoint miss.
  - `issue-528-restate-parity#D-4@1`: Compact `DispatchedGrantPayload` omits derivable fields on write and hydrates
    pre-upgrade and post-upgrade rows identically on read.
  - `typed-workflow-consumption#DR-4@1`: `IWorkflowRunClient` enforces tenant/actor policy on every read, replay,
    observation, and cancellation without cross-tenant existence leaks under a single-generation snapshot.
  - `zero-dwell-workflow-kernel-unary#D-1@1` (superseded by `D-1`): Scoped `perf/528-zero-dwell-unary-kernel` to
    read-only migrations; post-`v4.1.0-rc.8` store changes require new append-only migrations on `main`.

### Technical Design and Staged Execution Plan

1. **Stage 1 — `T-01` (`DR-1`, P0) + `T-04` (`DR-4`, P3) in parallel (disjoint file scopes)**:
   - `T-01` adds allocator migration `20261204000043_KeyedShardedFastTransitions`: gives sharded `fast_claim` rows with
     non-null `fairness_key` (`dispatch_shard IS NOT NULL AND fast_claim AND supervisor_retry_at IS NULL`) a dedicated
     fast exit in `bifrost_allocation.log_admitted_work()` (`shard_held_work` insert/delete plus `pool_shard` and
     `pool_shard_key` completion decrements, skipping all 6 unsharded `open_work` and `work_history` scans), and lets
     sharded `KeyedRelaxed` pools collapse to shard 0 at low depth using full-pool `FairnessKey.Concurrency` bounded by
     pool-wide `pool_shard_key` occupancy across collapse/expand transitions.
   - `T-04` adds `bifrost_server.workflow_run` and `workflow_checkpoint` support to `WorkflowRunAccess`,
     `WorkflowHistoryReader.ReadUpdatesAsync`, `WorkflowAdmission` (`StartAudience.Typed`), and
     `DurableCoordinator.CancelRunAsync`, and lifts the `UseWorkflowKernel = true` rejection in `AddAllRoles` while
     transparently preserving the document path for non-qualifying workflows.
2. **Stage 2 — `T-02` (`DR-2`, P1, after `T-01`)**:
   - Adds allocator migration `20261204000044_BatchedStandalonePermitFenceAndCompactWal`: fences `kind = 1`
     (`Succeeded`) completions in `handoff_fast_fifo`, `handoff_relaxed_shard_batch`, and inline fast completion batches
     against unconfirmed `bifrost_effects.review_case` rows (atomically converting affected rows to `kind = 4`,
     `ReviewRequired`, `outcome_reason = 'UnconfirmedExternalEffectPermit'`), removes the per-job
     `HasUnconfirmedExternalEffectsAsync` round-trip for standalone jobs in `ServerWorkflowRuntime` /
     `HttpStepExecutor`, and compacts standalone completion WAL below `900 B/job` (`G-WAL`).
3. **Stage 3 — `T-03` (`DR-3`, P2, after `T-02`)**:
   - Replaces the `FROM bifrost_server.workflow_run WHERE status = 'Running'` sequential scan in
     `ServerWorkflowRuntime.Recovery.cs` with an allocator-driven carrier lookup (`open_work` / `shard_held_work` joined
     to `intent` and `workflow_run` by primary key, plus an in-memory dirty counter for non-slot unstaged checkpoints)
     preserving `100%` HOT updates on `workflow_run`; replaces steady-state `ServerDeploymentRegistry` fingerprint
     polling with `LISTEN/NOTIFY` invalidation on retained sync connections (`100 ms` monotonic TTL fallback on small
     pools) while preserving immediate sync-on-miss (`zero-dwell-workflow-kernel-unary#D-2@1`); and bypasses
     `WorkflowKernel` quiet-lane waits at low active depth (`< LaneRoundMinimumStarts`) while trimming HTTP/2 per-step
     request framing allocations in `HttpStepExecutor`.
4. **Stage 4 — `T-05` (`DR-5`, after `T-01..T-04`)**:
   - Locks every SQL statement-count, row-scan, HOT-update, and WAL-byte invariant with deterministic tests in
     `Bifrost.Durable.Tests` and `Bifrost.Server.Tests`, adds `64`-depth and `KeyedRelaxed` cells to `ab.py`, verifies
     statement/WAL drops locally on PostgreSQL 16, then runs a disposable T1 screen before T2 re-certification.

### DR-1: Sharded KeyedRelaxed fast transitions and low-depth full-key collapse

Source: [#525](https://github.com/lvlup-sw/bifrost/issues/525) §§1, 7 and
[T2 certification](../architecture/benchmarks/2026-12-14-t2-kernel-certification.md) (`Guard: KeyedRelaxed:20000` and
open-loop `KeyedRelaxed` `4,000/s`).

In `bifrost_allocation.log_admitted_work()`, sharded `fast_claim` transitions (`dispatch_shard IS NOT NULL AND
fast_claim AND supervisor_retry_at IS NULL`) with non-null `fairness_key` currently miss the `fairness_key IS NULL`
fast exit and fall through six `open_work` and `work_history` scans on every batch. Meanwhile,
`PostgresWorkDispatcher.CanCollapseLowDepth` excludes `FairnessKey is not null` because per-shard sessions pass
`shardKeyCap = FairnessKey.Concurrency / shardCount`.

Append-only migration `20261204000043_KeyedShardedFastTransitions` adds a sharded fast exit in `log_admitted_work()`
that maintains only `shard_held_work` and terminal `pool_shard` / `pool_shard_key` decrements when all rows in the
statement are sharded `fast_claim` transitions without `supervisor_retry_at` transitions, and updates
`grant_relaxed_shard_core` to bound per-key grants by `least(p_key_cap, pool_fairness_concurrency -
pool_wide_key_active)` across `pool_shard_key`. `PostgresWorkDispatcher` allows `KeyedRelaxed` pools (`PerTenant >=
Pool`, `MaxGrantBatchSize >= 2`) to collapse to shard 0 at low depth, passing `FairnessKey.Concurrency` while collapsed
and restoring `shardKeyCap` on expansion without ever exceeding `FairnessKey.Concurrency` per key across shards.

**Acceptance criteria:**
- Given a sharded `KeyedRelaxed` pool (`Pool = 128`, `FairnessKey.Concurrency = 32`, 8 keys), when grants and
  completions commit on the fast path, `open_work` and `work_history` receive zero writes and `shard_held_work`,
  `pool_shard`, and `pool_shard_key` return to `0` on drain.
- Given a live two-shard `KeyedRelaxed` dispatcher receiving trickle arrivals (`<= lowDepthYield`) followed by a
  200-job burst, shard 0 drains across all stripes while collapsed up to `FairnessKey.Concurrency`, expands cleanly on
  the burst without exceeding `FairnessKey.Concurrency` per key at any point, and handles every job once.

### DR-2: Batched standalone-job external-effect permit fence and compact completion WAL

Source: [#528](https://github.com/lvlup-sw/bifrost/issues/528) (`G-WAL`) and
[T2 summary](../architecture/benchmarks/postgres-dispatch-2026-12-14-t2-summary.csv) (`bifrost-server` `64` and `20000`
`stmts_per_job = 1.031-1.203`, `wal_b_per_job = 920.4 B`).

`ServerWorkflowRuntime.ExecuteDispatchedGrantAsync` sets `checkSuccessInLane` only for kernel workflow steps, forcing
every standalone HTTP/2 job through an individual `ServerStepStore.HasUnconfirmedExternalEffectsAsync` SQL query before
dispatcher completion. Append-only migration `20261204000044_BatchedStandalonePermitFenceAndCompactWal` folds that
`bifrost_effects.review_case` probe (`kind = 1 AND (observation IS NULL OR observation = 1)`) into batched fast
completions (`handoff_fast_fifo`, `handoff_relaxed_shard_batch`, and `PostgresAllocator.Batch.cs` inline fast
completion SQL), atomically rewriting any `Succeeded` (`kind = 1`) completion with an unconfirmed permit into
`ReviewRequired` (`kind = 4`, `result_reference = NULL`, `outcome_reason = 'UnconfirmedExternalEffectPermit'`).
`ServerWorkflowRuntime` enables `checkSuccessInBatch` for standalone fast-dispatched jobs so `HttpStepExecutor` skips
the per-job `SELECT` on `Succeeded` frames. To bring `srvdrain:20000` WAL from `920.1 B/job` under `900 B/job`, fast
claim/completion skips redundant `receipt_replay_until` writes when retention is zero and stores `NULL` for empty `{}`
void/unit standalone result envelopes (hydrating `{}` on status read when `outcome_kind = 1`, matching
`issue-528-restate-parity#D-4@1`).

**Acceptance criteria:**
- Given 64 standalone HTTP/2 jobs on `Bifrost.Server` with no external-effect permits, execution issues zero per-job
  `review_case` `SELECT` statements (`stmts/job <= 0.25` at `64` and `<= 0.15` at `2,048+`).
- Given a standalone HTTP/2 job that authorizes an external-effect permit and returns `Succeeded` without confirming it,
  the batched dispatcher completion commits `AllocationOutcomeKind.ReviewRequired` with reason
  `UnconfirmedExternalEffectPermit` and never exposes `Succeeded`.
- Steady-state `Bifrost.Server` unkeyed drain WAL per completed job is `< 900 B/job` with `fsync=on` and
  `full_page_writes=on`.

### DR-3: Zero-scan carrier recovery, notify-invalidated deployment fingerprints, and low-depth kernel pacing

Source: [#528](https://github.com/lvlup-sw/bifrost/issues/528) (`G-WFS`),
[T2 certification](../architecture/benchmarks/2026-12-14-t2-kernel-certification.md) §2 & §3, and
[T2 unified rounds](../architecture/benchmarks/postgres-dispatch-2026-12-14-t2-unified.csv) (`bifrost-server-workflow`
`64`, `2048`, `20000`).

Three bottlenecks depress `Bifrost.Server` HTTP/2 workflows at `64`/`2,048` and cause `2.09x` bimodality at `20,000`:
1. `ServerWorkflowRuntime.Recovery.cs` (`ScanRecoverableRunningWorkflowsSql`) scans `FROM bifrost_server.workflow_run
   WHERE status = 'Running'` with no index on `status` (indexing `status` is forbidden because it would break `100%`
   HOT updates on terminal `workflow_run` transitions). Rewrite carrier-lease recovery to drive from
   `bifrost_allocation.open_work` and `bifrost_allocation.shard_held_work` (`0` rows on fused kernel pools) joined by
   primary key to `intent` and `workflow_run`, and run the unstaged-checkpoint fallback scan only on startup recovery or
   when an atomic counter records a non-fused checkpoint write.
2. `ServerDeploymentRegistry` executes `TenantFingerprintSql` (`346` calls in `srv:2048`) on clean tenants. Emit
   `pg_notify('bifrost_deployment_changed', tenant)` on deployment registration and drain, listen on a dedicated
   connection when `canRetainSyncConnection` holds (falling back to a `100 ms` monotonic TTL on small connection pools),
   and keep immediate sync-on-miss (`zero-dwell-workflow-kernel-unary#D-2@1`) on unknown deployment or endpoint miss.
3. `WorkflowKernel` (`PaceLaneAsync` and step-lane `LaneRoundMinimumStarts` wait) adds quiet-period yields even when
   total active kernel leases plus queued transitions are `< LaneRoundMinimumStarts`, penalizing `64`-run tail waves;
   bypass quiet pacing and round coupling below `LaneRoundMinimumStarts`, and trim per-step HTTP/2 request framing
   allocations in `HttpStepExecutor`.

**Acceptance criteria:**
- During a 2,048-run fused `Bifrost.Server` workflow batch with periodic recovery sweeps enabled, `workflow_run`
  `seq_scan` delta is `0`, `workflow_run` `n_tup_hot_upd / n_tup_upd` remains `>= 0.99`, and carrier crash/unstaged
  recovery tests continue to pass.
- Multi-replica deployment registration and drain tests (`ServerDeploymentRegistryTests`) remain green on immediate
  rollout/drain while clean-tenant steady-state fingerprint queries drop by `>= 95%` across a `2,048`-run batch.

### DR-4: Kernel-backed typed IWorkflowRunClient readers and AddAllRoles support

Source: [#533](https://github.com/lvlup-sw/bifrost/issues/533) integration note and settled precedent
`typed-workflow-consumption#DR-4@1`.

`PostgresWorkflowBuilder.AddAllRoles` currently throws `InvalidOperationException` when `UseWorkflowKernel = true`
because `WorkflowRunAccess` (`ResolveAsync`, `ReadAsync`), `WorkflowHistoryReader.ReadUpdatesAsync`,
`WorkflowAdmission` (`StartAudience.Typed`), and `DurableCoordinator.CancelRunAsync` assume Marten
`WorkflowRunDocument` persistence.

Extend `EmbeddedWorkflowKernelStore` and those four components so that when `UseWorkflowKernel = true`:
- `WorkflowAdmission` routes qualifying `StartAudience.Typed` fresh admissions through `EmbeddedWorkflowKernelService`
  (preserving Marten document fallback for non-qualifying workflows in the same service, such as compensation graphs)
  while recording the producer lineage needed to resolve `WorkflowRunId` across restarts and replay conflicts
  (`JobStartFailure.Conflict` on scope/input mismatch).
- `WorkflowRunAccess.ResolveAsync` and `ReadAsync` resolve whichever storage owns the run under a single-generation
  `RepeatableRead` snapshot, enforcing every tenant/actor/schema/activation check from
  `typed-workflow-consumption#DR-4@1` without existence leaks.
- `WorkflowHistoryReader.ReadUpdatesAsync` streams ordered step and terminal updates from `workflow_checkpoint` with
  atomic terminal detection in one snapshot.
- `DurableCoordinator.CancelRunAsync` fences active kernel runs under generation + `workflow_run` row lock, retiring any
  active `workflow_slot` / `workflow_queue` / carrier work and recording terminal `Cancelled`.
- `PostgresWorkflowBuilder.AddAllRoles` accepts `UseWorkflowKernel = true`. `DurableWorkflowOptions.UseWorkflowKernel`
  default remains `false` (`#533 DR-9`), and `PublicAPI.*.txt` is unchanged (`U-9`).

**Acceptance criteria:**
- `TypedWorkflowRunTests` and `WorkflowApplicationHostTests` pass end-to-end with `AddAllRoles(..., o =>
  o.UseWorkflowKernel = true)` for both kernel-qualifying and mixed compensation services: start, idempotent replay,
  cross-scope conflict, `GetRunAsync` across a fresh host, `ReadAsync`, `WatchAsync` / `WaitForCompletionAsync`, and
  `RequestCancellationAsync` (with zero existence leaks on unauthorized/cross-tenant calls).

### DR-5: Deterministic SQL/WAL regression guards and low-depth benchmark harness cells

Source: [#525](https://github.com/lvlup-sw/bifrost/issues/525) §7 and
[Issue #528 gate campaign](../plans/2026-12-11-issue-528-gate-campaign.md).

Lock the `DR-1..DR-3` database invariants into deterministic integration tests so regressions fail in CI without waiting
for cloud VM runs, and add low-depth (`64`) and `KeyedRelaxed` cells (`emb:64`, `srv:64`, `srvdrain:64`,
`drain:hosted:KeyedRelaxed:64`, `drain:hosted:KeyedRelaxed:20000`) to `verification/benchmarks/postgres-dispatch/ab.py`
and `docs/architecture/benchmarks/PERFORMANCE.md` so T1 screening and T2 certification measure low-depth responsiveness
and keyed guard health directly.

**Acceptance criteria:**
- `PostgresAllocatorOptimizationTests` and `BifrostServerTests` deterministically assert `KeyedRelaxed` zero
  `open_work` writes, `Bifrost.Server` standalone batched permit fencing (`0` per-job `review_case` queries on clean
  batches + `< 900 B/job` steady-state WAL), and `0` `workflow_run` sequential scans on fused recovery sweeps.
- `ab.py` accepts `emb:64`, `srv:64`, `srvdrain:64`, `drain:hosted:KeyedRelaxed:64`, and
  `drain:hosted:KeyedRelaxed:20000`.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": ["DR-1", "DR-2", "DR-3", "DR-4", "DR-5"],
  "tasks": [
    {
      "id": "T-01",
      "title": "Add sharded KeyedRelaxed fast trigger exit and low-depth full-key collapse",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Schema/Allocator/Migrations/20261204000043_KeyedShardedFastTransitions.cs",
        "src/Bifrost.Schema/Allocator/Migrations/AllocatorContextModelSnapshot.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.LowDepthCollapse.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.KeyedPriority.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Sharded fast_claim KeyedRelaxed grants and completions execute without inserting or deleting open_work or work_history rows and return shard_held_work, pool_shard, and pool_shard_key active counts to 0.",
        "A live multi-shard KeyedRelaxed dispatcher collapses to shard 0 with full pool FairnessKey.Concurrency at low depth, enforces pool-wide FairnessKey.Concurrency across collapse/expand transitions, and processes every job once."
      ],
      "instructions": "Add append-only allocator migration 0043 (do not edit 0002..0042) and update StoreDefinition.cs digest. Bound grant_relaxed_shard_core key grants by pool-wide pool_shard_key active_count so collapse-to-expand fan-out never exceeds FairnessKey.Concurrency.",
      "parallelizable": true
    },
    {
      "id": "T-02",
      "title": "Fence standalone job external-effect permits in batched completions and cut drain WAL below 900 B/job",
      "implements": ["DR-2"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Schema/Allocator/Migrations/20261204000044_BatchedStandalonePermitFenceAndCompactWal.cs",
        "src/Bifrost.Schema/Allocator/Migrations/AllocatorContextModelSnapshot.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Outcomes.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/BifrostServerTests.cs",
        "tests/Bifrost.Server.Tests/ServerRemediationClustersTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Standalone HTTP/2 jobs on Bifrost.Server skip per-job HasUnconfirmedExternalEffectsAsync queries on Succeeded frames while batched completion SQL atomically downgrades any completion with an unconfirmed review_case permit to ReviewRequired (UnconfirmedExternalEffectPermit).",
        "Steady-state unkeyed Bifrost.Server drain WAL per completed job measures below 900 B/job with identical receipt replay semantics."
      ],
      "instructions": "Add append-only allocator migration 0044 fencing kind=1 completions against bifrost_effects.review_case in handoff_fast_fifo, handoff_relaxed_shard_batch, and fast batch completion SQL, and compacting zero-retention / empty-object result writes.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Eliminate workflow_run recovery heap scans, notify-invalidate deployment fingerprints, and bypass low-depth lane waits",
      "implements": ["DR-3"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerDeploymentRegistry.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs",
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.cs",
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Slots.cs",
        "src/Bifrost.Durable/Workflow/Kernel/WorkflowKernel.Handoffs.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs",
        "tests/Bifrost.Server.Tests/ServerDeploymentRegistryTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Periodic server recovery sweeps perform zero sequential scans on bifrost_server.workflow_run during fused kernel execution, preserve >= 99% HOT updates on workflow_run, and still recover expired carrier intents and interrupted unstaged checkpoints.",
        "Deployment registrations and drains invalidate sibling replicas via LISTEN/NOTIFY (with a 100 ms monotonic TTL fallback on small pools and immediate sync-on-miss), cutting steady-state fingerprint SQL probes by >= 95% while passing ServerDeploymentRegistryTests.",
        "WorkflowKernel skips quiet-period lane waits and start-round coupling when active plus queued transitions are below LaneRoundMinimumStarts."
      ],
      "instructions": "Do not add any index referencing bifrost_server.workflow_run.status (preserves 100% HOT terminal updates). Drive carrier recovery from open_work and shard_held_work joined to intent and workflow_run by PK, and gate unstaged-checkpoint scans on startup + dirty counter.",
      "parallelizable": false
    },
    {
      "id": "T-04",
      "title": "Support typed IWorkflowRunClient readers, cancellation, and AddAllRoles on WorkflowKernel",
      "implements": ["DR-4"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Durable/Workflow/WorkflowRunAccess.cs",
        "src/Bifrost.Durable/Workflow/WorkflowHistory.cs",
        "src/Bifrost.Durable/Workflow/WorkflowRunCancellation.cs",
        "src/Bifrost.Durable/Workflow/WorkflowAdmission.cs",
        "src/Bifrost.Durable/Workflow/WorkflowApplicationRegistration.cs",
        "src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelStore.cs",
        "src/Bifrost.Durable/Workflow/EmbeddedWorkflowKernelService.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/TypedWorkflowRunTests.cs",
        "tests/Bifrost.Durable.Tests/WorkflowApplicationHostTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": false,
      "testLayer": "integration",
      "acceptance": [
        "PostgresWorkflowBuilder.AddAllRoles succeeds when UseWorkflowKernel = true (routing qualifying workflows to WorkflowKernel and non-qualifying workflows to documents) while DurableWorkflowOptions.UseWorkflowKernel default remains false and PublicAPI.*.txt stays unchanged.",
        "IWorkflowRunClient StartAsync, replay/conflict detection, GetRunAsync across fresh hosts, ReadAsync, WatchAsync/WaitForCompletionAsync, and RequestCancellationAsync pass on kernel-backed runs with full tenant/actor authorization and no existence leaks."
      ],
      "instructions": "Preserve typed-workflow-consumption#DR-4@1 single-generation RepeatableRead snapshot semantics and non-disclosure on unauthorized or mismatched handles. Keep non-qualifying workflows (such as compensation graphs) on the existing document path.",
      "parallelizable": true
    },
    {
      "id": "T-05",
      "title": "Add deterministic SQL/WAL regression guards and 64-depth + KeyedRelaxed benchmark cells",
      "implements": ["DR-5"],
      "blockedBy": ["T-01", "T-02", "T-03", "T-04"],
      "files": [
        "verification/benchmarks/postgres-dispatch/ab.py",
        "docs/architecture/benchmarks/PERFORMANCE.md"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorOptimizationTests.cs",
        "tests/Bifrost.Server.Tests/BifrostServerTests.cs"
      ],
      "riskTier": "medium",
      "boundaryTouching": false,
      "testLayer": "integration",
      "acceptance": [
        "Deterministic tests assert zero open_work writes on sharded KeyedRelaxed fast claims, zero per-job review_case queries and < 900 B/job WAL on standalone server drains, and zero workflow_run sequential scans during fused recovery sweeps.",
        "ab.py supports emb:64, srv:64, srvdrain:64, drain:hosted:KeyedRelaxed:64, and drain:hosted:KeyedRelaxed:20000 cells."
      ],
      "instructions": "Measure pg_stat_user_tables, pg_stat_statements, and pg_current_wal_lsn deltas on isolated schemas/databases in tests, and wire the five new ab.py cell selectors without altering existing 2048/20000 cell definitions.",
      "parallelizable": false
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Schema evolution post-v4.1.0-rc.8 (DR-1, DR-2): ship allocator SQL and trigger optimizations as append-only migrations 0043 and 0044 rather than editing 0035..0041 in place?",
      "default": "Append-only migrations 0043 and 0044, leaving shipped v4.1.0-rc.8 migration digests 0002..0042 untouched.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": "Existing database initialized at v4.1.0-rc.8 (migration 0041) upgrading to candidate.",
        "optionA": "Add append-only migrations 0043 and 0044; SchemaMigrator upgrades existing databases cleanly and preserves all shipped StoreDefinition digests.",
        "optionB": "Edit migrations 0035..0041 in place; fresh installs succeed, but v4.1.0-rc.8 databases fail SchemaMigrator digest validation.",
        "frame": "post-rc8-migration-immutability"
      },
      "supersedes": ["zero-dwell-workflow-kernel-unary#D-1@1"],
      "appliesTo": ["DR-1", "DR-2", "T-01", "T-02"],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "KeyedRelaxed collapse-to-expand key cap fence (DR-1): enforce pool-wide FairnessKey.Concurrency across pool_shard_key during grants, or hold expansion until every key on shard 0 drains below shardKeyCap?",
      "default": "Enforce pool-wide FairnessKey.Concurrency across pool_shard_key (least(p_key_cap, pool.fairness_concurrency - pool_wide_key_active)) so bursts fan out immediately without exceeding key concurrency.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": "2-shard KeyedRelaxed pool (FairnessKey.Concurrency = 32, shardKeyCap = 16) expands on a 200-job burst while key k0 holds 32 collapsed leases on shard 0 and keys k1..k7 are idle.",
        "optionA": "Enforce pool-wide key occupancy in grant_relaxed_shard_core; shard 1 immediately grants k1..k7 while k0 stays capped at 32 total active leases.",
        "optionB": "Delay waking shard 1 until k0 drains to <= 16 on shard 0; k1..k7 burst throughput stalls behind slow k0 handlers.",
        "frame": "collapsed-key-cap-conservation"
      },
      "appliesTo": ["DR-1", "T-01"],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Multi-replica deployment fingerprint invalidation (DR-3): combine LISTEN/NOTIFY invalidation on retained sync connections with a 100 ms small-pool TTL fallback and immediate sync-on-miss, or use a blind TTL cache?",
      "default": "Emit pg_notify('bifrost_deployment_changed', tenant) on Register/MarkDraining with a dedicated listener when MaxPoolSize >= 4, fall back to a 100 ms monotonic TTL on smaller pools, and keep immediate sync-on-miss.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": "Replica A marks deployment-v1 draining and registers deployment-v2 while Replica B starts new workflows for the same tenant.",
        "optionA": "LISTEN/NOTIFY invalidates Replica B's tenant fingerprint asynchronously with 0 polling SELECTs on clean runs, falling back to 100 ms TTL only when MaxPoolSize < 4.",
        "optionB": "Blind 100 ms TTL cache without LISTEN/NOTIFY allows up to 100 ms of new starts on Replica B to route to draining deployment-v1.",
        "frame": "multi-replica-deployment-freshness"
      },
      "appliesTo": ["DR-3", "T-03"],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "AddAllRoles mixed-service routing and default flag (DR-4): route qualifying workflows to WorkflowKernel with per-workflow document fallback while keeping UseWorkflowKernel default false?",
      "default": "Keep UseWorkflowKernel default false (#533 DR-9), route qualifying workflows in AddAllRoles hosts to WorkflowKernel, fall back non-qualifying workflows to documents, and resolve either store in IWorkflowRunClient.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": "AddAllRoles host with UseWorkflowKernel = true registers a service containing both a fused 3-step workflow and a compensation workflow.",
        "optionA": "Qualifying workflows run on WorkflowKernel, compensation workflows fall back to Marten documents, IWorkflowRunClient reads/cancels both, and UseWorkflowKernel default stays false.",
        "optionB": "Reject mixed services at startup or flip UseWorkflowKernel default true before a major release boundary.",
        "frame": "mixed-service-kernel-routing"
      },
      "appliesTo": ["DR-4", "T-04"],
      "round": 1
    }
  ]
}
```
