# Restate parity roadmap: 1,000/s p50 latency, WAL bytes/job, and multi-step workflows/s

Date: 2026-12-10. Status: proposed. Decisions D-1..D-6 resolved to optimal Option A choices (2026-12-10). Source: [issue #528](https://github.com/lvlup-sw/bifrost/issues/528), linked [issue #525](https://github.com/lvlup-sw/bifrost/issues/525) (§1, §4, §5), and `docs/architecture/benchmarks/theoretical-performance-bounds.md` on PR #531 (`claude/project-thread-tylt5x` at `aec0c425`, benchmarked at `e9d5dd90f9150188a48677b206b167391c530c72`).

## Design & Rationale

### Problem Statement

On the symmetric Gate G3 HTTP/2 loopback benchmark (`2` PostgreSQL 16 vCPUs with `fsync=on`, `synchronous_commit=on`, `full_page_writes=on` + `2` server/worker vCPUs), `LevelUp.Bifrost.Server` beats Restate `1.8.1` on 20k job drain (`14,347.2` vs. `6,224.7 jobs/s`), 8-key fairness (`17,208.7` vs. `1,934.7 jobs/s`), `100/s` latency (`5.68 / 9.51 ms` vs. `8.84 / 43.14 ms`), and `4,000/s` latency (`15.15 / 24.06 ms` vs. `44.08 / 83.69 ms`), while trailing on three remaining metrics (plus one embedded-vs-server topology inversion from #525):

1. **`1,000/s` HTTP/2 `p50` latency (`11.56 ms` vs. Restate `8.05 ms`):** `ServerWorkflowRuntime.GroupCommit.cs:338` disables `sparseDirect` above `6` jobs per `50 ms` (`> 120/s`), switching from 4 parallel prepared `ClaimLane`/`CompleteLane` sessions with `PostExecuteResult` response-before-dispatch to a single `jobAdmissionActive` lock, a forced `Task.Yield()`, fresh `StartAndClaimAsync` connection checkout, and `1.5 ms` `CoalesceCompletionsAsync` dwell—amplified `1.5×` by `BenchLatency.RunProducerAsync` awaiting `enqueue` before `Task.Delay(5 ms)`.
2. **Raw disk WAL bytes/job (`1,525.4 B` Server / `969.3 B` Embedded `Fifo` vs. Restate `800.9 B`):** Unsharded `fifo:1` pools (`dispatch_shard IS NULL`) still execute `bifrost_allocation.open_work` statement-trigger heap + B-tree inserts and deletes on every 2-phase lease; `bifrost_allocation.intent` uses `fillfactor = 28` (`~4,000` 8 KiB pages for 20k `277 B`-payload server jobs, inflating post-`CHECKPOINT` uncompressed Full-Page Images to `~460 B/job`); `intent` maintains 5 B-tree indexes; and `DispatchedGrantPayload` repeats `96 B` of zero-digest and derivable scope fields.
3. **3-step HTTP/2 workflows (`4,770.6 steps/s` vs. Restate `17,047.7 steps/s`, `2.97×` spread):** `workflow_run_by_workflow_idx` indexes mutable `updated_at DESC` (`ServerWorkflowRuntime.cs:69`), defeating 100% of PostgreSQL HOT updates on `bifrost_server.workflow_run`; workflow start (`2` commits + uncached `bindings:evaluate` RPC) and terminal completion (`2` commits) are unfused (`6` commit phases, `17` heap writes, and `28` B-tree writes per 3-step run); `StateEnvelopeV1` is serialized 3× per step (including an `~850 B` `intent.payload` never read on fused handoffs); and `PostgresWorkDispatcher.cs:596` runs a synchronous `ANALYZE` mid-measurement at run `#129` (`WarmupRuns = 64 < 128`).
4. **Embedded vs. HTTP/2 workflow inversion (`3,011.9` vs. `4,770.6 steps/s`, #525 §4):** `DurableOutcomeWriter.FusedBatch` and `MartenBatchDocumentWriter` re-read `LoadVisitsBatchAsync` / `LoadRunsWithCursorBatchAsync` and write 6 Marten document tables on every intermediate in-process step (`5.798` SQL stmts/run vs. `0.705` on `Bifrost.Server`).

Applicable invariants from `.exarchos/invariants.md`:
- **U-1 (workflow-durability):** All authoritative workflow and lease state remains in PostgreSQL (`bifrost_allocation`, `bifrost_effects`, `bifrost_server`, and Marten tables in `Bifrost.Durable`); in-memory post-commit caches are strictly commit-fenced projections, no Wolverine `Saga` is introduced, and `src/Bifrost` takes no Wolverine/Marten dependency.
- **U-6 (sealed-by-default):** Any new internal or public helper/options records are `sealed`.
- **U-7 (immutable-state):** Resident `IWorkflowState`, `StateEnvelopeV1`, and `WorkflowRunDocument` snapshots handed across fused continuations remain immutable records replaced via functional transitions (`with`), never mutated in place.
- **U-9 (idiomatic-public-api):** Wire `JsonSerializerContext` types stay `internal`; public surface baselines (`PublicAPI.Shipped.txt` / `PublicAPI.Unshipped.txt` for `net10.0` and `net11.0`) remain clean with zero `[Obsolete]` shims or suppressed `RS00*` diagnostics.
- `U-2` through `U-5` and `U-8` are not touched.

### Chosen Approach

Eliminate artificial server batch dwell, redundant relational B-tree/trigger write amplification, and unfused multi-step commits directly on stock PostgreSQL 16+ while preserving every ACID, fencing (`I-1`), shared-database admission (`I-2`), synchronous `pg_promote` / physical PITR (`I-3`), and unconfirmed external-effect quarantine (`I-4`) guarantee.

### DR-1: Work-conserving 4-lane prepared UNNEST claim and completion dispatch

Source: Issue #528 Analysis 1 & Phase A; Issue #525 §1 & §5; `src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs:304-592,1514-2002`, `src/Bifrost.Server/ServerWorkflowRuntime.cs:1069-1081`, `src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs:971-990,1518-2000`.

Replace the binary `<= 6`-job `sparseDirect` cutoff and single-leader `jobAdmissionActive` + `Task.Yield()` path with 4 persistent, pre-prepared `UNNEST` `ClaimLane` connections and 4 persistent, pre-prepared `UNNEST` `CompleteLane` connections (`1..128` rows per execution). Track idle lanes with an atomic 4-bit mask: whenever at least one lane is idle, an arriving job admission or completion claims the lane immediately with `0 ms` artificial linger, drains any concurrently queued items (`1..128`), executes the prepared `UNNEST` statement, and releases HTTP `202` responses via `PostExecuteResult` before pushing grants to workers. Micro-batch coalescing occurs naturally in the lock-free queue only when all 4 lanes are busy in active SQL commits. Empty batch calls (`0` items) return `[]` with `0` SQL executions; submissions exceeding `128` or free `DefaultPoolCapacity` slots direct-lease up to available capacity and spill the remaining tail atomically into `bifrost_allocation.workflow_pending` with `pg_notify` in submission order. On embedded sharded `Relaxed` pools, a `pg_notify` wake arriving when `TotalOutstandingLeases < targetWindow / 4` probes across the full pool stripe range immediately rather than waiting on partial-stripe rotation.

**Acceptance criteria:**
- Given an idle `ServerDirectClaimSession` and 5 concurrent `StartJobDeferredDispatchAsync` requests, when admitted, then they claim directly via prepared `UNNEST` lanes with zero `Task.Yield()` linger, zero `workflow_pending` rows, and settle directly on prepared `CompleteLane` sessions without entering `CoalesceCompletionsAsync`.
- Given `StartJobBatchAsync` with `0`, `128`, and `129` items on a `128`-capacity idle pool, when called, then `0` items executes `0` SQL statements, `128` items direct-leases all `128` items, and `129` items direct-leases `128` items while recording item `129` to `workflow_pending` in FIFO order.
- Given an embedded `Relaxed` pool under low-depth paced arrivals (`TotalOutstandingLeases < targetWindow / 4`), when `pg_notify` fires for any stripe, then the waking pump claims eligible work across stripes immediately without waiting for full stripe turn rotation.

### DR-2: Compact allocator lease storage and resident pool active counters

Source: Issue #528 Analysis 2 & Phase B; `src/Bifrost.Schema/Allocator/Migrations/20261204000032_HotCompletionsAndVirtualOutcomes.cs:53-101,380-498`, `src/Bifrost.Schema/Allocator/AllocatorContext.cs:223-344`, `src/Bifrost.Schema/StoreDefinition.cs:12-49`.

Add allocator migration `20261204000034_CompactHotLeaseAndPoolCounts` (`version = 34` in `bifrost_allocation.migration`, with its `StoreShape.sql` SHA-256 digest registered in `StoreDefinition.cs`). Add `active_count integer NOT NULL DEFAULT 0 CHECK (active_count >= 0)` on `bifrost_allocation.pool` (`fillfactor = 50`) and resident `bifrost_allocation.pool_tenant_active (pool, tenant, active_count)` (`fillfactor = 50`) updated once per batch so unkeyed `fifo:1` and `Bifrost.Server` pools bypass `bifrost_allocation.open_work` triggers completely (`0` `open_work` heap or B-tree writes), retaining `open_work` trigger maintenance only for fairness-keyed or non-fast-claim unsharded rows (`(fairness_key IS NOT NULL OR NOT fast_claim) AND dispatch_shard IS NULL`). Raise `bifrost_allocation.intent` `fillfactor` from `28` to `52`, consolidate duplicate retained-search B-tree indexing on `intent`, omit default all-zero `GraphDigest` and derivable `EffectScope` / `WorkflowScope` properties when serializing `DispatchedGrantPayload` (hydrating defaults backward-compatibly on read), and configure `wal_compression = lz4` symmetrically in PostgreSQL 16 benchmark and operational configs.

**Acceptance criteria:**
- Given an unkeyed `fifo:1` or `Bifrost.Server` pool processing 2-phase leased jobs, when grants, completions, operator supersedes, and expired-lease recoveries commit, then `bifrost_allocation.open_work` receives `0` inserts/deletes while `pool.active_count` and `pool_tenant_active.active_count` remain exact under concurrency and return to `0` when drained.
- Given both legacy full-key `DispatchedGrantPayload` JSON and compact omitted-default `DispatchedGrantPayload` JSON stored in `bifrost_allocation.intent.payload`, when decoded during normal execution or post-failover recovery, then both yield identical `GraphDigest`, `EffectScope`, `WorkflowScope`, and explicit fields.
- Given `SchemaMigrator.PlanAsync` and `ApplyAsync` on fresh, `v4.0.0`, and `v4.1.0` fixture databases, when migrated to target `20261204000034_CompactHotLeaseAndPoolCounts`, then shape digest verification passes with zero drift.

### DR-3: True-HOT server workflow cursor and 3-commit fused continuation kernel

Source: Issue #528 Analysis 3 & Phase C; Issue #525 §4; `src/Bifrost.Server/ServerWorkflowRuntime.cs:48-94,555-617,893-1088`, `src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs:34-262,710-1402`, `src/Bifrost.Server/HttpStepExecutor.cs`.

Change `workflow_run_by_workflow_idx` from `(workflow_name, workflow_version, updated_at DESC)` to `(workflow_name, workflow_version, started_at DESC)` and store active step recovery metadata (`current_effect_scope`, `staged_dispatch`, `active_work_id`) as non-indexed columns on `bifrost_server.workflow_run` (`fillfactor = 45`) so intermediate step transitions touch zero indexed columns and execute as PostgreSQL HOT updates. Fuse workflow start + step-1 direct lease into a single `UNNEST` SQL commit (`BatchStartAndLeaseWorkflowRunsUnnestSql`), rotate the run's active `bifrost_allocation.intent` carrier row in place via HOT `UPDATE` (`lease_id`, `fast_lease_id`, `lease_expires_at`) on sequential non-terminal step transitions (`0` B-tree writes on intermediate steps, synthesizing per-step work history from `workflow_checkpoint`), fuse terminal step completion + `workflow_run` settlement into a single `UNNEST` SQL commit (`BatchFusedTerminalStepUnnestSql`), and remove synchronous inline `ANALYZE` execution from `PostgresWorkDispatcher.StartAndClaimAsync`. Pass post-commit resident `StateEnvelopeV1` and `DispatchedGrantPayload` objects directly into pooled UTF-8 `HttpStepExecutor` request buffers (using internal source-generated `System.Text.Json` metadata per `U-9`) without re-reading or re-parsing JSON from PostgreSQL, while preserving `I-1` lease-token fencing (`409 StaleLease` on superseded/prior-step tokens), `I-4` `ReviewRequired` quarantine on unconfirmed external effects, operator `:pause`/`:resume`/`:rewind`, and `pg_promote` / PITR recovery (`I-3`).

**Acceptance criteria:**
- Given a 3-step sequential workflow on `Bifrost.Server`, when executed to `Succeeded`, then start+step1 lease, step1->step2 handoff, step2->step3 handoff, and step3+run terminal settlement each commit in 1 fused `UNNEST` SQL statement (`4` total commit phases including start, `1` per step transition) and intermediate updates on `bifrost_server.workflow_run` increment `pg_stat_user_tables.n_tup_hot_upd`.
- Given a delayed step-1 memo or effect callback arriving after fused handoff rotated to step 2, when `ServerStepStore` verifies the lease token, then it rejects the stale token with `LeaseFenceStatus.StaleLease` (`409 Conflict`).
- Given an unconfirmed external effect permit opened during step 1 when the worker stream drops, when recovery or completion runs, then the run transitions to `ReviewRequired` (`I-4`) rather than advancing to step 2.

### DR-4: Embedded Bifrost.Durable fenced resident continuation and deferred visit projection

Source: Issue #528 Phase C; Issue #525 §4; `src/Bifrost.Durable/Workflow/DurableOutcomeWriter.FusedBatch.cs`, `src/Bifrost.Durable/Workflow/DurableCoordinator.FusedContinuation.cs`, `src/Bifrost.Durable/Workflow/MartenBatchDocumentWriter.cs`, `src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs`.

Unify embedded in-process `DirectStepExecution` workflows onto a commit-fenced resident continuation fast path: carry the immutable (`U-7`) `WorkflowRunDocument` and active `WorkflowVisitDocument` snapshot across co-located step executions, fence every intermediate transition with `workflow_run_cursor` `(generation, revision)` CAS in PostgreSQL (falling back to `LoadRunsWithCursorBatchAsync` on any cache miss or concurrent signal/operator revision advance), and defer intermediate Marten `mt_doc_workflowvisitdocument` / `mt_doc_workflowdeliverydocument` writes on pure sequential steps until the run reaches a terminal, waiting (signal/sleep/approval), fork/child, compensation, or error boundary (synthesizing mid-run crash state from `workflow_run_cursor` + `mt_doc_workflowrundocument` so `U-1` durability is preserved).

**Acceptance criteria:**
- Given a 3-step in-process workflow on `Bifrost.Durable` (`AddBifrostInProcessWorker`), when executed without external signals or restarts, then intermediate step transitions execute `0` `LoadVisitsBatchAsync` or `LoadRunsWithCursorBatchAsync` `SELECT` queries and flush terminal Marten run/visit/result documents consistently on settlement.
- Given a concurrent signal or generation bump that advances `workflow_run_cursor.revision` while a cached step is in flight, when the step outcome commits, then the revision fence detects the mismatch, falls back to authoritative PostgreSQL reload, and preserves exact workflow state without losing the step outcome.
- Given a simulated host restart mid-run after step 1 commits on the fast path, when a new host recovers the run, then execution resumes cleanly from step 2 without re-running step 1.

### Technical Design & Integration Points

- **Prepared multi-lane admission & settlement (`Bifrost.Server` + `Bifrost.Durable`):** `ServerDirectClaimSession` owns 4 `ClaimLane` and 4 `CompleteLane` persistent connections with prepared `UNNEST` statements and `DirectSlotReservation` batch slot accounting on `PostgresWorkDispatcher`.
- **Allocator schema migration `0034` (`Bifrost.Schema` + `Bifrost.Durable`):** `AllocatorContext`, `20261204000034_CompactHotLeaseAndPoolCounts`, and `StoreDefinition` evolve `bifrost_allocation` atomically; all SQL routines (`grant_workflow_batch`, `handoff_workflow_batch`, `admit_remote_v1`, `read_work_outcomes`, `read_work_history`) stay backward-compatible.
- **Fused workflow continuation (`Bifrost.Server` + `Bifrost.Durable`):** `ServerWorkflowRuntime.GroupCommit` and `DurableOutcomeWriter.FusedBatch` keep PostgreSQL `UNNEST` CAS commits as the sole durability fence before any outbound HTTP/2 or in-process step invocation.

### Alternatives Considered

- **Asynchronous / `synchronous_commit = off` commits:** Excluded for default benchmarks and settlement because Issue #528 requires full `fsync=on`, `synchronous_commit=on`, `full_page_writes=on` crash durability symmetric with Restate `fsync=on`.
- **External non-PostgreSQL embedded LSM sidecar:** Excluded because splitting workflow state from PostgreSQL breaks `U-1`, single-LSN physical PITR, `pg_promote` atomic failover, and shared-transaction `admit_remote_v1`.

### Verification and Measurement

Deterministic structural and invariant gates run as `TUnit` suites under `dotnet test --solution bifrost.slnx` and `bash scripts/ci/fast-gates.sh`. Quantitative 5-round interleaved performance targets (`1,000/s` HTTP/2 `p50 <= 7.5 ms`, 20k drain WAL `<= 900 B/job`, 3-step HTTP/2 workflows `>= 10,000 steps/s`, and embedded workflows exceeding HTTP/2 server workflows) are measured with `verification/benchmarks/postgres-dispatch/compare.py` (`BifrostServerBench`, `BifrostBench`, `BifrostWorkflowBench`) and recorded with `pg_walinspect` / `pg_stat_statements` telemetry.

## Decomposition

```remit-plan-v1
{
  "version": 1,
  "requirements": [
    "DR-1",
    "DR-2",
    "DR-3",
    "DR-4"
  ],
  "tasks": [
    {
      "id": "T-01",
      "title": "Implement work-conserving 4-lane prepared UNNEST claim/complete dispatch and low-depth Relaxed wake drain",
      "implements": ["DR-1"],
      "blockedBy": [],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/BifrostServerTests.cs",
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.BatchDispatch.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Idle claim and complete lanes execute prepared 1..128-row UNNEST statements immediately with zero Task.Yield linger and release HTTP 202 responses before worker push.",
        "StartJobBatchAsync handles 0 items with 0 SQL calls, direct-leases 1..128 items up to free pool capacity, and spills item 129+ into workflow_pending with pg_notify in FIFO order.",
        "Low-depth pg_notify wakes on sharded Relaxed pools (TotalOutstandingLeases < targetWindow / 4) claim across the full stripe range immediately."
      ],
      "instructions": "Generalize ServerDirectClaimSession's 4 ClaimLanes and 4 CompleteLanes to prepared UNNEST array commands with atomic idle-lane bitmask acquisition (0 dwell when any lane is free, natural queue coalescing only when all 4 lanes are busy). Add batch direct-slot reservation on PostgresWorkDispatcher and low-depth cross-stripe wake probing in RunShardedRelaxedCoreAsync. Verify monotonic direct-leased boundary table on a 128-capacity idle pool: 0->0 (0 SQL calls), 1->1, 5->5, 127->127, 128->128, 129->128 (+1 pending), 255->128 (+127 pending), 256->128 (+128 pending).",
      "parallelizable": false
    },
    {
      "id": "T-02",
      "title": "Add allocator migration 0034 for resident pool active counters, intent fillfactor 52, compact grant payloads, and LZ4 WAL baseline",
      "implements": ["DR-2"],
      "blockedBy": ["T-01"],
      "files": [
        "src/Bifrost.Schema/Allocator/AllocatorContext.cs",
        "src/Bifrost.Schema/Allocator/Pool.cs",
        "src/Bifrost.Schema/Allocator/PoolTenantActive.cs",
        "src/Bifrost.Schema/Allocator/Migrations/20261204000034_CompactHotLeaseAndPoolCounts.cs",
        "src/Bifrost.Schema/Allocator/Migrations/AllocatorContextModelSnapshot.cs",
        "src/Bifrost.Schema/StoreDefinition.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.FusedWorkflow.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.Supervision.cs",
        "src/Bifrost.Durable/Allocation/PostgresAllocator.WorkflowPending.cs",
        "src/Bifrost.Durable/Scaling/PostgresWorkerDemandSource.cs",
        "src/Bifrost.Durable/Workflow/PostgresWorkflowInspectionSource.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "verification/benchmarks/postgres-dispatch/compare.py"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/PostgresAllocatorTests.HotCompletionsAndVirtualOutcomes.cs",
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "Unkeyed fifo:1 and Bifrost.Server 2-phase leased jobs perform 0 inserts or deletes on bifrost_allocation.open_work while pool.active_count and pool_tenant_active.active_count remain exact across grants, completions, operator supersedes, and lease-expiry recovery.",
        "SchemaMigrator migrates fresh and historical v4.0.0/v4.1.0 allocator fixtures to 20261204000034_CompactHotLeaseAndPoolCounts with matching StoreShape.sql SHA-256 digest.",
        "Compact DispatchedGrantPayload omits default zero GraphDigest and derivable scope fields on write and round-trips both legacy and compact payloads identically on read."
      ],
      "instructions": "Author EF Core / SQL migration 20261204000034_CompactHotLeaseAndPoolCounts adding pool.active_count and pool_tenant_active, gating open_work triggers to (fairness_key IS NOT NULL OR NOT fast_claim) AND dispatch_shard IS NULL, setting intent fillfactor = 52, consolidating retained-search indexing, and recording the new StoreShape.sql digest in StoreDefinition.cs. Compact DispatchedGrantPayload JSON serialization with backward-compatible fallback hydration.",
      "parallelizable": false
    },
    {
      "id": "T-03",
      "title": "Enable true-HOT workflow_run updates, 3-commit start/step/terminal fusion, and fenced resident state handoff in Bifrost.Server",
      "implements": ["DR-3"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Server/ServerWorkflowRuntime.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.GroupCommit.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Recovery.cs",
        "src/Bifrost.Server/ServerWorkflowRuntime.Operators.cs",
        "src/Bifrost.Server/HttpStepExecutor.cs",
        "src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs",
        "scripts/ci/schema-ownership.expected"
      ],
      "testFiles": [
        "tests/Bifrost.Server.Tests/BifrostServerTests.cs",
        "tests/Bifrost.Server.Tests/ServerTransportAuthAndFencingTests.cs",
        "tests/Bifrost.Server.Tests/ServerRecoveryAndSoakTests.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "workflow_run_by_workflow_idx indexes immutable started_at DESC and intermediate workflow step transitions execute as PostgreSQL HOT updates on bifrost_server.workflow_run.",
        "Workflow start + step-1 lease and terminal step + run settlement each execute in 1 fused UNNEST SQL commit, with zero inline mid-drain ANALYZE stalls.",
        "Post-commit resident StateEnvelopeV1 and DispatchedGrantPayload hand off without SQL JSON re-read/re-parse while enforcing 409 StaleLease (I-1) and ReviewRequired quarantine on unconfirmed external effects (I-4)."
      ],
      "instructions": "Switch workflow_run_by_workflow_idx to started_at DESC, inline active step recovery columns on workflow_run (fillfactor = 45), add BatchStartAndLeaseWorkflowRunsUnnestSql and BatchFusedTerminalStepUnnestSql, rotate the run's active bifrost_allocation.intent row via HOT UPDATE on sequential non-terminal steps (synthesizing step-level work history from workflow_checkpoint), remove synchronous mid-run ANALYZE from StartAndClaimAsync, and write pooled UTF-8 StepExecuteRequestV1 frames via an internal JsonSerializerContext.",
      "parallelizable": true
    },
    {
      "id": "T-04",
      "title": "Unify embedded Bifrost.Durable in-process workflows onto commit-fenced resident continuations and deferred visit projection",
      "implements": ["DR-4"],
      "blockedBy": ["T-02"],
      "files": [
        "src/Bifrost.Durable/Workflow/DurableOutcomeWriter.FusedBatch.cs",
        "src/Bifrost.Durable/Workflow/DurableCoordinator.FusedContinuation.cs",
        "src/Bifrost.Durable/Workflow/MartenBatchDocumentWriter.cs",
        "src/Bifrost.Durable/Workflow/DirectStepExecutionService.cs",
        "src/Bifrost.Durable/Workflow/WorkflowActivationStore.cs"
      ],
      "testFiles": [
        "tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.StaticDataCompaction.cs"
      ],
      "riskTier": "high",
      "boundaryTouching": true,
      "testLayer": "integration",
      "acceptance": [
        "A 3-step in-process DirectStepExecution workflow executes 0 intermediate LoadVisitsBatchAsync or LoadRunsWithCursorBatchAsync SELECT queries on the uncontended path.",
        "Concurrent signal or operator revision advances invalidate the resident snapshot via workflow_run_cursor (generation, revision) CAS and fall back cleanly to authoritative PostgreSQL reload.",
        "Mid-run host crash recovery and terminal settlement leave exact Marten run, visit, and result documents matching U-1."
      ],
      "instructions": "Thread an internal immutable (WorkflowRunDocument, WorkflowVisitDocument) resident cache token through DirectStepExecutionService and DurableOutcomeWriter.FusedBatch, fenced by workflow_run_cursor (generation, revision) CAS. Defer intermediate Marten visit/delivery document flushes on pure sequential steps to terminal/wait/failure boundaries and hydrate from workflow_run_cursor on recovery.",
      "parallelizable": true
    }
  ],
  "decisions": [
    {
      "id": "D-1",
      "question": "Bifrost.Server step-lease storage (DR-3): for sequential non-terminal workflow steps, rotate one run-scoped bifrost_allocation.intent row via HOT UPDATE, or insert a new compact-stub intent row per step?",
      "default": "Option A: rotate the run's active bifrost_allocation.intent row in place via HOT UPDATE (new lease_id and effect_scope per step; 0 B-tree writes on intermediate steps), synthesizing step-level work history from workflow_checkpoint.",
      "status": "answered",
      "answer": "Option A: rotate the run's active bifrost_allocation.intent row in place via HOT UPDATE (issuing a fresh lease_id and effect_scope per step with 0 intermediate B-tree writes and net-zero pool.active_count delta), synthesizing step-level work history from workflow_checkpoint.",
      "tier": "fork",
      "contrast": {
        "input": {
          "workflow": "three-steps@1",
          "scope": "run-42",
          "transition": "step1 -> step2",
          "unconfirmedExternalEffects": false
        },
        "optionA": "Rotate the run's active bifrost_allocation.intent row in place via HOT UPDATE (updating lease_id, fast_lease_id, lease_expires_at), touching 0 B-trees on intermediate steps and synthesizing per-step work history from workflow_checkpoint.",
        "optionB": "Complete step 1's intent row and INSERT a distinct intent row per step with a ~48 B compact stub payload (omitting duplicate StateEnvelopeV1), paying 4 B-tree inserts/step while keeping 1 physical intent row per step.",
        "frame": "Both options mint a fresh signed (LeaseId, EffectScope) token per step (I-1), quarantine unconfirmed external effects (I-4), and advance dispatcher.CompletedCount per step."
      },
      "appliesTo": ["DR-3", "T-03"],
      "round": 1
    },
    {
      "id": "D-2",
      "question": "PostgreSQL 16 wal_compression benchmark & server policy (DR-2): enable wal_compression = lz4 symmetrically across all PostgreSQL engines in compare.py (with an off ablation), or keep compare.py default off behind an opt-in flag?",
      "default": "Option A: enable wal_compression = lz4 symmetrically on the shared PostgreSQL 16 store for all Postgres-backed engines in compare.py (preserving strict store symmetry) and record an off ablation row.",
      "status": "answered",
      "answer": "Option A: enable wal_compression = lz4 symmetrically on the shared PostgreSQL 16 instance for all Postgres-backed engines in compare.py (preserving strict store symmetry per #526) and record an explicit wal_compression = off ablation row.",
      "tier": "fork",
      "contrast": {
        "input": {
          "benchmarkSession": "Gate G3 & Phase 1 (20,000-job drain post-CHECKPOINT)",
          "postgresVersion": 16,
          "fsync": "on",
          "fullPageWrites": "on"
        },
        "optionA": "Enable wal_compression = lz4 symmetrically on the shared PostgreSQL 16 instance for every Postgres engine (Bifrost, DBOS, Warp, TickerQ, Hangfire) and report an explicit wal_compression = off ablation row.",
        "optionB": "Keep compare.py's default PostgreSQL 16 config at wal_compression = off and expose wal_compression = lz4 only via an opt-in --wal-compression lz4 flag.",
        "frame": "fsync = on, synchronous_commit = on, and full_page_writes = on remain enforced in all runs."
      },
      "appliesTo": ["DR-2", "T-02"],
      "round": 1
    },
    {
      "id": "D-3",
      "question": "Prepared 4-lane batch claim boundaries (DR-1): for submitted job batch sizes 0, 1..128, and > 128 on an idle 128-capacity pool, how many items direct-lease immediately versus spill to workflow_pending?",
      "default": "0->0 (returns [] with 0 SQL calls), 1->1, 5->5, 127->127, 128->128 direct-leased; 129->128 (+1 pending), 255->128 (+127 pending), 256->128 (+128 pending) spilled to workflow_pending + pg_notify in FIFO submission order (monotonic).",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "poolCapacity": 128,
          "inFlightLeases": 0,
          "submittedCount": 129
        },
        "optionA": "0 returns [] (0 SQL calls); 1..128 direct-lease all items; 129 direct-leases 128 and queues item 129 in workflow_pending + pg_notify in FIFO order.",
        "optionB": "Reject submittedCount == 0 or > 128 with an INVALID_INPUT error, or block the HTTP caller waiting for slot 129 to drain.",
        "frame": "Batches of 1..128 within available pool capacity direct-lease identically."
      },
      "appliesTo": ["DR-1", "T-01"],
      "round": 1
    },
    {
      "id": "D-4",
      "question": "Compact DispatchedGrantPayload wire compatibility (DR-2): when default zero GraphDigest and derivable scope fields are omitted on write, how are legacy in-flight rows and explicit non-default fields handled on read?",
      "default": "Preserve all explicit fields verbatim and hydrate omitted GraphDigest to 64 zeros, omitted EffectScope to invocation_id.ToString(\"N\"), and omitted WorkflowScope to intent.scope so pre-upgrade and post-upgrade rows decode identically.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "storedPayload": "{\"kind\":\"job\",\"deploymentId\":\"v1\",\"jobName\":\"echo\",\"jobVersion\":1,\"operationKey\":\"op-1\",\"input\":{\"x\":1}}",
          "intentScope": "jobs:default"
        },
        "optionA": "Preserve explicit fields and hydrate omitted defaults from (intent.scope, intent.invocation_id, 64 zeros) while decoding legacy full-key payloads unchanged.",
        "optionB": "Rewrite existing intent.payload rows during SQL migration 0034 and reject legacy full-key payloads.",
        "frame": "Newly admitted jobs write the ~74 B compact payload."
      },
      "appliesTo": ["DR-2", "T-02"],
      "round": 1
    },
    {
      "id": "D-5",
      "question": "Embedded Bifrost.Durable intermediate Marten documents (DR-4): on co-located DirectStepExecution runs, defer intermediate WorkflowVisitDocument and WorkflowDeliveryDocument writes to terminal/wait/failure boundaries, or keep writing all 6 Marten tables per step?",
      "default": "Advance workflow_run_cursor + mt_doc_workflowrundocument on intermediate steps and batch-materialize visit/delivery history at terminal, wait, compensation, or failure boundaries (hydrating from cursor on crash recovery).",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "workflow": "ThreeStepsV1",
          "mode": "AddBifrostInProcessWorker",
          "transition": "step1 -> step2 (non-terminal)"
        },
        "optionA": "Update workflow_run_cursor + mt_doc_workflowrundocument on intermediate steps and materialize visit/delivery audit documents at terminal/wait/failure boundaries or recovery.",
        "optionB": "Continue writing all 6 Marten document tables on every intermediate step and use the fenced resident cache only to skip SELECT loads.",
        "frame": "Settled and recovered runs expose the full Marten document state under U-1."
      },
      "appliesTo": ["DR-4", "T-04"],
      "round": 1
    },
    {
      "id": "D-6",
      "question": "Integration base branch: base this checkout on PR #531's branch (claude/project-thread-tylt5x, aec0c425) and prepare the Remit workflow against integrationBase = origin/claude/project-thread-tylt5x, or wait for PR #531 to merge into main first?",
      "default": "Base issue528_comprehensive_approach on PR #531 (origin/claude/project-thread-tylt5x at aec0c425) and run remit prepare against integrationBase = origin/claude/project-thread-tylt5x.",
      "status": "approved",
      "tier": "recommended",
      "contrast": {
        "input": {
          "previousHead": "be26818e (epic461_e2e_implementation)",
          "pr531Head": "aec0c425 (claude/project-thread-tylt5x)"
        },
        "optionA": "Base checkout on PR #531 (origin/claude/project-thread-tylt5x at aec0c425) and run remit prepare with integrationBase = origin/claude/project-thread-tylt5x.",
        "optionB": "Pause remit prepare until PR #531 merges to main, then rebase onto main with integrationBase = main.",
        "frame": "Requirements DR-1..DR-4 and tasks T-01..T-04 remain identical."
      },
      "appliesTo": ["T-01", "T-02", "T-03", "T-04"],
      "round": 1
    }
  ]
}
```
