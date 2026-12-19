# Who Owns the State: Bifrost Server over PostgreSQL vs. a Vertically Integrated Store

- **Date:** 2026-12-09 (five-dimension PostgreSQL programme and stateless `Bifrost.Server`; reviewed against the code and #459 the same day, see [Review notes](#review-notes-2026-12-09))
- **Tracked by:** #461 (4.2.0 epic) · #395 (Bifrost Server epic) · #396 (phase 1 spike) · #397 (Bifrost Server design record, draft) · supersedes the record in #458
- **Status:** Proposed. Defines the scope of the 4.2.0 milestone. Design record only; no runtime code changes in this PR.
- **Grounded on:** `main` at `6abf46f` (runtime code unchanged since `7c71715`, which follows the `v4.1.0-rc.6` tag) and `v4.1.0-rc.1` (`96d945af`, PR #415 batch dispatch); direct code audit of `src/Bifrost`, `src/Bifrost.Durable`, `src/Bifrost.Schema`, `src/Bifrost.Inspector`, and `src/Bifrost.Agents.AgentFramework`; Restate 1.8.1, Temporal `.NET` 1.22, and DBOS primary sources as read on 2026-12-09; the 2026-12-09 benchmark session in #459
- **Builds on:** `docs/designs/2026-12-08-bifrost-server-deployment.md` in #397 and [`docs/designs/2026-12-08-durable-batch-dispatch.md`](2026-12-08-durable-batch-dispatch.md) (#415). Read those records first; this one extends and refines them.

## Recommendation

**Keep PostgreSQL as the sole system of record. Do not build a Bifrost-owned replicated log and state store. Fix the workflow step path first (the supervisor budget lock and per-step round trips that #459 ranks first, then a supervisor-free in-process path and a continuation committed with its outcome), cut low-rate latency and WAL per job, and then build the stateless Bifrost Server from #397 with refinements `R1`–`R6` below, on its paved path.** Document the integrated-store counterfactual ([Part 2](#part-2-the-counterfactual-a-vertically-integrated-bifrost)) behind a storage-neutral wire contract (`S3`), and revisit it only if an empirical tripwire in [When to revisit](#when-to-revisit) fires.

The reasons, in order of weight:

1. **PostgreSQL is not the bottleneck; Bifrost's supervision topology and duplicate outbox hops are.** On dispatched jobs, Bifrost on a 2-vCPU PostgreSQL 16 already beats Restate 1.8.1 on throughput (`12,576` vs. `4,785` jobs/s), total CPU per job (`0.152` vs. `0.316` ms), WAL syncs per job (`0.0319` vs. `0.0906`), and load-test tail latency (`p99 66.5 ms` vs. `408.8 ms` at `4,000/s`, #459). On three-step durable workflows, Bifrost trails Restate (`68` vs. `11,249` steps/s) while DBOS—on the same PostgreSQL 16 image, settings and CPU pins—achieves `2,474` steps/s (36× Bifrost). The code audit puts the gap in Bifrost's transaction orchestration, not in PostgreSQL: 6 to 10+ serial transactions per step in `AttemptSupervisor`, a pool-wide budget advisory lock, ~360 Npgsql connection-reset statements per run, and a continuation that is committed twice (once by an eager resume, once by the Wolverine outbox handler). The #415 test harness, which skips the supervisor, still spends `7.0` commits per step. Committing the continuation with its outcome and batching across runs should take the same 2-vCPU store past DBOS; the gate is `≥ 2,500` steps/s and the design target `6,000+`. See [Synthesis](#synthesis-with-the-2026-12-09-benchmarks) and [Part 1B](#part-1b-five-dimension-optimization-architecture-to-compete-with-restate).
2. **Restate's remaining structural leads—low-rate latency, write amplification, and keyed entity reads—close cleanly on PostgreSQL without owning consensus or storage.**
   - *Low-rate latency (`5.7 ms` vs. `8.8 ms` p50 at `100/s`):* `7.5 ms` of Bifrost's `8.8 ms` is spent before handler entry. The harness already sends `pg_notify` inside each arrival commit and its producer wakes every 5 ms, so roughly 2.5 ms of every engine's p50 is pacing; the rest is the listener-to-claim hop, which `W4` measures before fixing (gate `p50 ≤ 5.7 ms`).
   - *Write volume (`805 B` vs. `2,646 B/job`; `28.6 KB` per supervised workflow step):* driven by non-HOT completion updates on `intent` (`WHERE outcome_kind IS NULL` partial indexes force 5 B-tree inserts into retained indexes), physical `revision = 1` `outcome` rows, and Marten re-logging `ActivationManifest` canonical JSON inside `WorkflowRunDocument` on every step. HOT completions through an open-work table, virtual first-attempt outcomes (extending Migrations 22–23), and moving static data out of the run document target `≤ 1,700 B` per job (design target `~1,050 B`) and `≤ 2.8 KB` per workflow step.
   - *Keyed entity locality (Virtual Objects):* resident key turns (`D4`), a `Query` that reads committed state without waiting on the key's turn (`B1`) and a PostgreSQL agent session store (`M2`) cover 4.2.0; a consistent-hashed affinity cache in `Bifrost.Server` is [deferred](#deferred-past-420) until a workload needs sub-millisecond reads.
3. **Agent steps hide commit latency, not store CPU or lock serialization.** A 500 ms–5 min model turn hides a 1 ms `fsync`. It cannot hide `16.0 ms` of store CPU per step or an exclusive pool budget lock. Cutting per-step store CPU from `16.0 ms` to `≤ 0.5 ms` (DBOS spends `0.53 ms`) raises a 2-vCPU PostgreSQL ceiling from ~125 steps/s to ~4,000 steps/s, and `~0.3 ms` would allow ~6,000; larger primaries scale this roughly with cores, which no #459 run has measured.
4. **An integrated store transfers the hardest distributed-systems operations problem onto us and every customer.** Multi-node Restate requires persistent volumes, a Raft metadata quorum, S3-consistent snapshot storage, and an immutable provisioning-time partition count, and still lacks automated multi-node cluster restore ([data backup](https://docs.restate.dev/operate/data-backup)). Every cloud runs managed HA PostgreSQL with continuous PITR, and every platform team already knows how to operate it.
5. **Owning the store forfeits the two capabilities neither Restate nor Temporal can match.** Admitting a workflow or job inside the caller's own business SQL transaction (`IPostgresRemoteJobAdmission.SubmitAsync` today, generalized for server mode by a new versioned `bifrost_allocation.admit_remote_v1`, `B5`) gives atomic business-to-workflow handoff with zero outbox, and plain SQL joins live workflow receipts with domain tables.
6. **An integrated store violates U-1.** U-1 mandates one canonical durable runtime over PostgreSQL, Marten, and Wolverine (`Bifrost.Durable`). Replacing or duplicating it forces either a breaking 5.0 storage migration or a forbidden dual-runtime split.

The [Recommendation set](#recommendation-set-the-full-scope) sequences every deliverable with dependencies, measurable gates, Remit scope, and sizing. [Part 1](#part-1-refinements-to-the-bifrost-server-design-397) refines the #397 Server design, [Part 1B](#part-1b-five-dimension-optimization-architecture-to-compete-with-restate) details the five-dimension architecture, queueing physics, and mechanical invariants (`I-1`–`I-5`); where Part 1B describes something the recommendation set defers, the recommendation set governs, and [Appendix A](#appendix-a-restate-in-depth) benchmarks the stack against Restate 1.8.1, Temporal `.NET` 1.22, and DBOS.

## Review notes (2026-12-09)

This revision was checked against `main` at `6abf46f` and the #459 results before it became the 4.2.0 scope. These claims changed:

| Claim in the draft | What the code or #459 shows | Change |
| --- | --- | --- |
| PR #415's batch path runs at ~507 steps/s with 3.6 ms of store CPU per step | The figure comes from `MeasureHostedDurableDrain`, a test whose executor stands in for the supervisor with an immediate handler, on two-step workflows and another host. 3.6 ms is PostgreSQL statement time, not cgroup CPU. No shipped host runs this path. | `W5` productizes it as new work; its figures are indicative only. |
| `IStepExecutor` exists and only needs decoupling | No such type exists. | `W5` introduces the seam; `B1` reuses it. |
| Supervised steps write ~16–25 KB of WAL | #459 records 85,679 B per run, 28.6 KB per step (DBOS 1.1 KB, Restate 0.94 KB). | Baselines and `W6` corrected. |
| Bifrost writes 2,180 B of physical WAL per job | #459 has no such figure; it reports 2,646 B per job. | `D5` gate restated against 2,646 B: ≤ 1,700 B, target ~1,050 B. |
| Total CPU 0.152 ms is below Warp's 0.152 ms; 2.2× less store CPU than Restate | Bifrost's *store* CPU (0.140 ms) is below Warp's store (0.152 ms). Store CPU is 1.6× lower than Restate's (0.226 ms); total CPU is 2.1× lower. | Corrected. |
| Low-rate latency comes from `ScheduleNotify`'s post-commit checkout | The latency harness already commits `pg_notify` in each arrival transaction (`NotifyInTransactionAsync`) and paces arrivals on a 5 ms tick, so ~2.5 ms of every engine's p50 is pacing. #459 asks to measure the listener-to-claim hop first. | `W4` measures before fixing; gate `p50 ≤ 5.7 ms`, target ≤ 5.0 ms; the "handler entry ≤ 2.5 ms" target is dropped. |
| Migration 27 must make `bifrost.turn_lock_high` transaction-local before `NoResetOnClose` is safe | The setting is tagged with `pg_current_xact_id()` and ignored by any other transaction, so it is already safe. It is session-scoped on purpose: a transaction-local setting made inside a PL/pgSQL `EXCEPTION` block rolls back with the subtransaction. | `W2` drops the migration and adds the `LISTEN` connection, which is the real reset hazard. |
| `LookupAsync` on a fresh GUID always returns `Missing`; delete it | It looks up the reserved launch, which guards against a double start after a crash. In-process it costs one restore read. | `W1` skips only the read, for launches this process reserved. |
| The supervisor's 10 ms tick leaves new claims idle | #459 measured 26.3 runs/s at a 50 ms poll against 23 at 10 ms: the tick is not the limit. | `W1` drops the wake subscription and targets the budget lock, the per-tick read-write sweep and per-step round trips, as #459's top lead asks. |
| `W5` first, then `W1` only for external-work routes | The supervisor is the documented trusted-host topology (`AddBifrostInProcessWorker` plus `UseBifrostWorkflowSupervisor`), and #459 says to start with its budget lock. | `W1` and `W2` land first; `W5` follows. |
| The run document has no revision fencing | Marten's `Store` is unconditional, but `WorkflowHistoryRecorder` serializes each run with a per-run advisory lock. | `W3` keeps that lock and adopts a set-based compare-and-swap only if the gate needs it. |
| `DurableCompletionBatch` token splitting degrades completions to batch size 1 | True for callers that pass distinct tokens (server requests). In-process the dispatcher passes one shared token. | Kept in `W3` for server mode. |
| `D5` needs a two-tier tracker with a 5 s UUIDv7 horizon | The [write-volume record](../architecture/benchmarks/postgres-dispatch-write-volume.md) names the simpler fix: an open-work table and moving the readers. | `D5` starts there; the horizon is the fallback if the gate misses. |
| A PostgreSQL agent session store exists | Only `InMemoryDurableAgentSessionStore` ships. | New item `M2`. |
| Streaming agent memoization needs the server | The gap is in-process today (`MemoizingAgentChatClient` memoizes only `GetResponseAsync`). | Moved out of `B2` into `M1`. |
| `admit_remote_v1` generalizes an existing procedure; `Bifrost.Recovery.Rehearsal` is a package | Neither: the procedure is new, and the rehearsal is a test project under `tests/`. | Worded as new work in `B5` and `B8`. |
| #459 ran on `ac3c5f2` (rc.5 surface) | `ac3c5f2` does not resolve on `main`; `host.json` records no SHA; `v4.1.0` is not tagged yet. | `E1` stands. #397's `469 commits/s` correction (old `E2`) moves into `S1`. |
| The gate is ≥ 1,500 runs/s (4,500 steps/s) | That rests on the projected single-statement batching, which nothing has measured. | `G1` gates at ≥ 2,500 steps/s (above DBOS) with 4,500 as the target, pending Reed's sign-off. |
| Server v1 includes reverse worker streams, Unix sockets, payload encryption, blob tiering, a digest cache and an affinity cache (`B9`) | None is needed to pass `G3` or to ship the paved server path. | Moved to [Deferred past 4.2.0](#deferred-past-420), pending Reed's sign-off. |
| Workloads named W1–W3 alongside items named W1–W6 | The two schemes collide. | Workloads are now named by what they measure. |

## Synthesis with the 2026-12-09 benchmarks

This section synthesizes four inputs: the #397 Server draft, the 2026-12-09 benchmark session in #459, the benchmark plan #459 executed ("Bifrost competitive benchmark plan (post stack 437)"), and a line-by-line audit of `src/Bifrost.Durable` and `src/Bifrost.Schema`. All #459 numbers are medians of five interleaved rounds on one 4-vCPU host (2 vCPUs pinned to the store, 2 vCPUs pinned to workers), each engine block on a fresh PostgreSQL container with the same settings.

### Where the sources agree

- **PostgreSQL dispatch is faster and more CPU-efficient than Restate's custom Rust/RocksDB engine.** At 20,000 jobs, Bifrost `Relaxed` drains `12,576 jobs/s`: `2.63×` Restate `default` (`4,785/s`) and `3.06×` DBOS (`4,112/s`). Total CPU is `0.152 ms/job` (`0.140 ms` store, `0.012 ms` worker), less than half Restate's `0.316 ms/job`, and the store alone is below Warp's store (`0.152 ms`), at `0.0319` WAL syncs/job vs. Restate's `0.0906`.
- **Tail latency under sustained load strongly favours Bifrost.** At `4,000 jobs/s` offered, Bifrost `Relaxed` is the only engine that keeps up in all 5 rounds (`p50 21.8 ms`, `p99 66.5 ms`). Restate hits `p99 408.8 ms` and falls behind in 2 of 5 rounds; DBOS saturates in all 5.
- **Write volume is Restate's genuine dispatch advantage today, and its root causes in Bifrost are localized and removable.** Restate writes `805 B/job` against Bifrost's `2,646 B`. Five of Bifrost's 12.3 index entries per job come from the non-HOT completion update on `intent`, and first-attempt `outcome` rows are physical ([Dimension 3](#dimension-3-wal-and-document-compaction-closing-the-write-volume-gap)).
- **The multi-step workflow path is the critical gap, and both the supervised path and PR #415's batch path require structural surgery.**

### Where earlier assumptions conflict with #459 and the code audit

| Earlier assumption                                           | What #459 and the `src/` code audit prove                    | Architectural correction                                     |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| A durable step costs "2 to 4 ms", one commit (R3)            | The supervised path (`UseBifrostWorkflowSupervisor`) executes `225` SQL statements, `36.1` commits, `16.0 ms` store CPU, `11.3 ms` worker CPU and `28.6 KB` of WAL per step (`23 runs/s` = `68 steps/s`). | `1.0` commit/step is the *single-flight latency floor* (`G1-L`). Cross-run batched continuation handoff (`≤ 0.05` commits/step) is the throughput design point; the `G1-T` gate is `≥ 2,500` steps/s. |
| PR #415's batch path (`~507 steps/s`) is ready to back `Bifrost.Server` as-is | No shipped host runs it: the figure comes from `MeasureHostedDurableDrain`, a test whose executor stands in for the supervisor with an immediate handler, on two-step workflows and another host, so it does not compare directly with #459. It still spends **`7.0` commits/step, `57` statements/step, and `15.7 KB` WAL/step** because `DurableOutcomeWriter.cs:322-332` enqueues to Wolverine's Postgres outbox *and* runs `DurableEagerCoordinatorBridge.cs:65` unbatched (committing every continuation twice), and `workflow_pending.dispatch_deadline` (`AllocatorContext.cs:375`) is only an `INCLUDE` payload column rather than a searchable key, so the admission deadline rides on a scheduled outbox envelope per visit. `DurableCompletionBatch.cs:33,65` also splits batches on distinct caller `CancellationToken`s, which is harmless in-process (the dispatcher shares one token) but would defeat batching for per-request server completions. | Productize a supervisor-free in-process step path with an `IStepExecutor` seam (`W5`, after `W1`/`W2`), detach caller `CancellationToken`s from batch formation, index `dispatch_deadline` partially, and fuse outcomes, cursor CAS, and next-step leases into a single-RTT SQL CTE (`W3`). |
| Server-mode latency can be modelled from `fsync` time (`3.3–3.9 ms/step`) | At `100 jobs/s`, Bifrost's `Fifo` p50 is `8.8 ms`, with `7.5 ms` spent reaching handler entry; Restate's p50 is `5.7 ms`. The harness already commits `pg_notify` with each arrival batch and paces arrivals on a 5 ms tick, so the unexplained part is the listener-to-claim hop, which #459 asks to measure first. | Replace the spreadsheet model with `compare.py` server arms (`S4`); measure the wake hop, then cut it (`W4`, `p50 ≤ 5.7 ms`, target `≤ 5.0 ms`). |
| `B1` (handler returns routing) covers all bindings except fork merges (`R2`) | `IJobHandler<TRequest, TResult>` never sees `TState`, **8 non-step workflow transitions** (`Start`, `Signal`, `Approval`, `Sleep`, `Subworkflow`, `Fork` join merge, server-synthesized timeouts/failures/compensations, standalone submission policy) have no preceding step response, and concurrent buffered signals or fork arms can advance `run.Revision` mid-step. | Host `WorkerManifest` + `CoordinatorManifest` in the Handler SDK (`B1` speculative continuation tagged with `ExpectedRunRevision`, decoupled from unconditional step-outcome durability), backed by batched `bindings:evaluate` (`B2`) for all 8 non-step transitions and revision misses, plus compiler-emitted RFC 6901 JSON Pointer hints (`B3-lite`). |
| Step memoization (`B2`/`R5`) is keyed by `lease_fingerprint`, with mid-stream effect permits and automatic `AIAgent` streaming coverage | Retries mint a *new* `LeaseId` (`lease_fingerprint` changes), causing 100% cache misses on retry; awaiting mid-request replies on half-duplex push targets (AWS Lambda, buffered L7 proxies) deadlocks; `MemoizingAgentChatClient` (`MemoizingAgentMiddleware.cs:96`) only overrides non-streaming `GetResponseAsync`; and `PostgresAttemptStepMemoizer.cs:57` is first-writer-wins (`ON CONFLICT DO NOTHING`), which is right in-process but unfenced for remote writers. | Key memos by `AttemptStepKey(Tenant, EffectScope, StepKey)`; memoize streaming responses now, without a server (`M1`); fence remote memo writes by lease token (`B2`); send `effects:authorize`/`effects:observe` as unary calls beside the step stream (`S3`). |
| Marten `session.Store(advanced)` (`B9`) provides `(Generation, Revision)` CAS fencing and per-row batch conflict isolation | `DurableWorkflowDocuments.cs:221` registers `WorkflowRunDocument` without numeric revisions, so `Store` upserts unconditionally; runs are serialized instead by a per-run advisory lock in `WorkflowHistoryRecorder` (`WorkflowHistory.cs:69`). Marten's `SaveChangesAsync()` aborts the *entire* batch on any single `ConcurrencyException`, and `Bifrost.Caching.Fusion` enables `FailSafe` by default. | Keep the per-run lock through `W3`; move to a set-based revision compare-and-swap only if the `G1` gate needs it. The affinity cache that would need `FailSafe` off is [deferred](#deferred-past-420). |

### Does the workflow gap argue for owning the state?

No. Both #459's DBOS control arm (`2,474 steps/s`, `1.5` commits/step, `0.53 ms` store CPU/step on the exact same 2-vCPU PostgreSQL 16) and our code audit prove the gap lies entirely in Bifrost's transaction orchestration:

- **Anatomy of the `36.1` commits/step and `225` statements/step on the supervised path (`UseBifrostWorkflowSupervisor`):**
  1. `AttemptSupervisor.AdvanceAsync` executes **6 to 10+ serial transactions per step**: `ClaimAsync` → `BeginOnceAsync` (acquires the pool's single exclusive advisory lock `pg_advisory_xact_lock(hashtextextended($1, 76331))` in `SupervisorStore.LockBudgetAsync`, calls `record_work_history` defeating Migration 22's virtual history, and inserts `WorkflowDependencyTransition` + `WorkflowSupervisorLaunch`) → a separate `ClockAsync` transaction → `runner.LookupAsync` on the reserved launch (the crash-recovery check against a double start; for the in-process launcher it costs one restore read) → a separate `VerifyLaunchAuthorityAsync` transaction → runner `StartAsync` (plus `#435`'s `InProcessLaunchOutputDocument` Marten commit) → `CloseAsync` (renews the lease *twice*, acquires the pool-global `LockBudgetAsync` advisory lock a *second* time, writes another `record_work_history` and `WorkflowDependencyTransition`) → `DurableOutcomeWriter.CompleteAsync`.
  2. `SupervisorPollingService.TickAsync` calls `SweepRetiredAsync` **on every 10 ms timer tick**, opening a read-write `ExecuteScopedAsync` transaction + Wolverine outbox enlistment + `COMMIT` (`SupervisorStore.IsRetiredAsync`) *for every active in-flight launch* even when zero work has been stopped.
  3. `SupervisorPollingService` calls `GrantBatchAndClaimAsync` at the *end* of `TickAsync` and advances claims in barriers of `AdvanceBatchSize = Math.Clamp(ProcessorCount, 4, 16)`. #459 found the tick is not what limits the rate (26.3 runs/s at a 50 ms poll against 23 at 10 ms), so `W1` leaves the tick alone.
  4. Because `DefaultMaxAutoPrepare = 64` prevents Npgsql from using `DISCARD ALL` while `DurableWorkflowRegistration.ApplyDefaultDataSourceSettings` (`line 497`) leaves `NoResetOnClose = false` (and returns early *before* setting `MaxAutoPrepare` whenever `NoResetOnClose = true` is passed), every pooled checkout emits Npgsql's **7-statement session reset** (~360 of the 676 statements/run).
- **Anatomy of the `7.0` commits/step and `57` statements/step on PR #415's batch path (`MeasureHostedDurableDrain`, a test harness without the supervisor):**
  1. `DurableOutcomeWriter.WriteInTransactionAsync` (`lines 322–332`) inserts `DurableOutcomeMessage` into `wolverine_outgoing_envelopes` (flushed post-commit to `bifrost_workflow_outcome`) **and** stages `StageEagerOutcomeResume`. `DurableEagerCoordinatorBridge.ResumeOutcomesAsync` (`line 65`) then invokes `DurableCoordinator.ResumeAsync` **serially, one unbatched `fsync` transaction per step**, after which Wolverine's queue listener *still* dequeues every `DurableOutcomeMessage` into `wolverine_incoming_envelopes` and runs a duplicate `DurableOutcomeHandler` transaction that loads `WorkflowVisitDocument` + `WorkflowRunDocument`, sees `Phase == Completed`, returns `Ignored`, and commits.
  2. `DurableCompletionBatch.SubmitAsync` (`lines 33, 65, 102, 116`) splits batches whenever `group[0].Cancellation != cancellationToken`, yields once via `ConfigureAwaitOptions.ForceYielding` with zero adaptive window, and seals only *after* opening a database connection and transaction.
  3. `DurableCoordinator.StageWorkflowVisitAsync` (`line 546`) schedules a per-visit `DurableAdmissionMessage` into Wolverine's outbox on batch pools solely to enforce `AdmissionDeadline`, adding 2 outbox commits per step.
  4. `WorkflowRunDocument` (`DurableWorkflowDocuments.cs:22`) embeds `string ActivationManifest` (the entire canonical service graph JSON) and `InitialState` inside the mutable Marten document, re-serializing and WAL-logging kilobytes of static JSON on every step cursor advance.
- **How PostgreSQL matches Restate's invocation pipelining:** Restate executes 3-step workflows at `11,249 steps/s` because consecutive actions append to one partition log over an open HTTP/2 stream without re-queuing. Bifrost achieves the relational dual via **Single-RTT Batched Continuation Handoff + Persistent HTTP/2 / UDS Worker Streams**: completing $B \le 128$ steps, advancing their `WorkflowRunCursor` rows via HOT compare-and-swap, and inserting their successor `intent`s directly in `leased` state (`fast_claim = true`, skipping `workflow_pending` and turn triggers whenever capacity is open) in **one set-based statement and one WAL `fsync` (`0.01–0.05` commits/step)**, then pushing step $k+1$ immediately to the handler. This is the design point; `W3` reaches for it only as far as the `G1` gate requires.

### Consolidated recommendation

1. **Keep PostgreSQL. Do not build a Bifrost-owned log.** Nothing in #459 triggers a [When to revisit](#when-to-revisit) condition.
2. **Fix the workflow loop before building `Bifrost.Server`.** Cut the supervised step cost (`W1`), skip the per-checkout session reset (`W2`), add a supervisor-free in-process step path behind an `IStepExecutor` seam (`W5`), and commit each continuation with its outcome, without internal outbox hops (`W3`).
3. **Compete with Restate 1.8.1 and Temporal `.NET` 1.22 across all five dimensions:**
   - **Workflow throughput (`G1-T`):** Beat DBOS (`≥ 2,500 steps/s` gate; `≥ 4,500 steps/s` target, `6,000+` design point) at `≤ 1.5` commits/step, `≤ 0.05` batched as the target.
   - **Low-rate & tail latency (`W4`, `D1`, `D2`):** Match or beat Restate's `5.7 ms` low-rate p50 after measuring the wake hop, eliminate `hosted` bimodality (`D2`), and sustain `4,000/s` `Fifo` without saturation (`D1`).
   - **WAL efficiency (`W6`, `D5`):** Cut WAL per job from `2,646 B` to `≤ 1,700 B` (HOT completions + virtual `revision = 1` outcomes) and per workflow step from `28.6 KB` to `≤ 2.8 KB` (activation data written once + single-write visits).
   - **Keyed entities (`D4`, `D3`, `B1`, `M2`):** Resident key turns (`≥ 10,500` keyed jobs/s), a `Query` over committed state, `SignalWithStart`, and a PostgreSQL agent session store. Replica affinity caching is deferred.
   - **Streaming protocol, state evolution & agentic DX (`S2`, `S3`, `M1`, `B1`–`B6`):** HTTP/2 NDJSON streaming (`heartbeat`, `memo`, `yield`, `completed`) with unary effect permits, memoized streaming agent turns (`M1`), pre-authorized external effects (`ReviewRequired`), `IWorkflowStateUpcaster` evolution, and snapshot restarts without code replay (`restart --from-step`). Reverse worker streams, Unix-socket sidecars and payload encryption are deferred.
4. **Gate Bifrost Server (#395 phase 2) on `G1`, `D2`, `D1`, and `G2`, and require `G3` to beat Restate `default` on drain throughput and match it on `100/s` p50 latency.**
5. **Stage public claims strictly behind reproducible tagged gates (`P1`).**

### Benchmark provenance and rc.5, rc.6 and GA

#459 reports running against `main` "after the allocator stack in #437", citing Bifrost SHA `ac3c5f2`, which no longer resolves on `main` (the branch was rebased), and `host.json` records no SHA. Changes between `rc.5` and `main` (`7c71715`, `4.1.0-rc.6`+) affecting measured paths:

| Change                                                       | In                                    | Effect on #459 figures                                       |
| ------------------------------------------------------------ | ------------------------------------- | ------------------------------------------------------------ |
| #435: in-process worker persists each completed launch output to `InProcessLaunchOutputDocument` in Marten when a document store is registered | rc.6                                  | **Supervised workflow workload only.** Adds a fourth JSONB write of the step output (alongside `WorkflowSupervisorLaunch`, `WorkflowResultDocument`, and `WorkflowRunDocument`) and an extra commit per step. `W5`'s supervisor-free path writes no `InProcessLaunchOutputDocument`. |
| #433, #435, #436: U-9 API conventions (`init` → `set`, `Action<TOptions>` builders, renames) | rc.6                                  | None on runtime behaviour (`CompletionBatchSize = 128`, `CompletionFlushInterval = 2 ms`, `PrefetchPerWorker = 31` unchanged). |
| #451: getting-started API audit & single-runtime cleanup (`SagaWorkflow` retired; `Sleep`, `Signal`, multi-visit `WorkflowRollbackState`, and `DurableInspectorStateProvider` live on `main`) | `main` (`7c71715`)                    | Bench harnesses compile cleanly against `main`; `U-1` is already converged on `ServiceDefinition` + `DurableCoordinator`. |
| Allocator Migrations 25 (ordered key-turn locks) and 26 (shared seed locks + `FOR NO KEY UPDATE` batch grants) | pre-rc.5 (also in `v4.1.0-rc.1` #415) | Included in #459. Their session-scoped `bifrost.turn_lock_high` setting is tagged with the transaction ID, so it stays correct when `W2` turns the session reset off. |

Before publishing #459 figures in `README.md` or release notes (`E1`):

- Re-run the workflow workload and the drain and paced-latency `Relaxed` headline arms on the immutable `v4.1.0` GA tag and record the full 40-char commit SHA in `host.json` (`E1`).
- Restore the `pg_test_fsync` calibration probe in `host.json` (`2026-12-07` container runs drifted from `0.73 ms` early in a session to `2–5 ms` under sustained I/O, `postgres-dispatch-comparison.md:185`; pinning per-session `fdatasync` latency anchors `G1-L` and `W4`).

## Recommendation set: the full scope

This section is the complete, ordered scope of the 4.2.0 milestone: the six #397 refinements (`R1`–`R6`), the PostgreSQL work on the workflow path (`W1`–`W6`), dispatch (`D1`–`D6`) and agent runtime gaps (`M1`, `M2`), the #396 spike (`S1`–`S5`), the Bifrost Server deliverables (`B1`–`B8`), the evidence baseline (`E1`), positioning (`P1`), what is deferred, and the non-goals. Each row with an ID is one feature and one pull request, tracked in the [v4.2.0 milestone](https://github.com/lvlup-sw/bifrost/milestone/14) under epic #461: E1 #462; W1 #463, W2 #464, W5 #465, W3 #466, W6 #467, W4 #468; D2 #469, D1 #470, D4 #471, D3 #472, D5 #473, D6 #474; M1 #475, M2 #476; S1 #477, S2 #478, S3 #479, S4 #480, S5 #481; B1 #482, B2 #483, B3 #484, B4 #485, B5 #486, B6 #487, B7 #488, B8 #489; P1 #490.

**Citations & conventions.** Bracketed keys such as [459-wf] resolve in [Sources for the recommendation set](#sources-for-the-recommendation-set). Benchmark figures are medians of 5 interleaved rounds from #459 on a 4-vCPU host (PostgreSQL 16 or `restate-server` on CPUs 0–1; workers on CPUs 2–3) [459-host]. This record names #459's three workloads by what they measure (the drain, workflow and paced-latency workloads) so they do not collide with item IDs. Brackets show min–max across 5 runs; `‡` denotes a bimodal cell. Changes to observable behaviour of a shipped package are Remit-gated. **Size:** XS `< 2 days`, S `< 1 week`, M `1–3 weeks`, L `1–2 months`, XL `> 1 quarter`.

### Empirical baseline and target matrix

| Scenario (#459)                                    |                                           Bifrost (measured) |                     Restate 1.8.1 |                                      DBOS |                                     4.2.0 gate (target) | Driving items              |
| -------------------------------------------------- | -----------------------------------------------------------: | --------------------------------: | ----------------------------------------: | -----------------------------------------------------------: | -------------------------- |
| Drain 20,000 jobs, `Relaxed` `default` [459-drain] |                            **12,576 jobs/s** (11,125–12,834) |                 4,785 (`default`) |                         4,112 (`default`) |                                  no regression (≥ 14,500)  | D5, P1                     |
| Total CPU / job at 20,000 [459-cpu]                |                     **0.152 ms** (store 0.140, worker 0.012) |                          0.316 ms |                                  0.569 ms |                                  no regression (≤ 0.115 ms) | D5, P1                     |
| WAL syncs / job at 20,000 [459-cpu]                |                                                   **0.0319** |                            0.0906 |                                    0.1261 |                           ≤ 0.035 on `hosted` arms (≤ 0.032) | D2                         |
| WAL bytes / job at 20,000 [459-cpu]                |                                                        2,646 |                           **805** |                                     1,660 |                                       ≤ 1,700 B (≤ 1,050 B) | D5                         |
| Paced 4,000 jobs/s, `Relaxed` `hosted` [459-lat]   |                          **p50 21.8, p99 66.5 ms, 0/5 sat.** | p50 191.0, p99 408.8 ms, 2/5 sat. |                                  5/5 sat. |                       no regression (p50 ≤ 14, p99 ≤ 45 ms) | D2, P1                     |
| Paced 100 jobs/s [459-lat]                         |                            p50 8.8 ms (`Fifo`), entry 7.5 ms |                    **p50 5.7 ms** |                              p50 515.0 ms |                                       p50 ≤ 5.7 ms (≤ 5.0 ms) | W4, S4                     |
| Paced 4,000 jobs/s, `Fifo` `hosted` [459-lat]      |                             1,822/s, p50 27,180 ms, 5/5 sat. |                                 — |                                         — |                               4,000/s, 0/5 sat., p99 < 60 ms | D1                         |
| Three-step workflow, 2,048 runs [459-wf]           |                                       23 runs/s (68 steps/s) | **3,750 runs/s** (11,249 steps/s) |                825 runs/s (2,474 steps/s) | ≥ 2,500 steps/s, above DBOS (≥ 4,500 steps/s) | W1, W2, W5, W3, Gate G1    |
| Cost / workflow step [459-wf]                      | 225 stmts, 36.1 commits, 16.0 ms store CPU, 28.6 KB WAL      | 3.0 stmts, 0.14 ms store CPU, 0.94 KB WAL | 9.3 stmts, 1.5 commits, 0.53 ms store CPU, 1.1 KB WAL | ≤ 1.5 commits, ≤ 0.5 ms store CPU, ≤ 2.8 KB WAL (≤ 0.05 commits batched, ≤ 0.30 ms) | W1, W2, W5, W3, W6 |
| `hosted` loop stability at 20,000 [459-drain]      | `Relaxed` 12,427 (6,047–12,732) ‡; `KeyedRelaxed` 4,697 (3,971–7,966) ‡ |                                 — |                                         — |                     zero ‡ cells; within 5% of `default` | D2                         |
| Keyed fairness, 8 capped keys, 20,000 [459-drain]  |                          `KeyedRelaxed` 7,362 (0.250 ms CPU) |               `keyed-rules` 2,297 |                      `keyed-poll10` 2,849 |                         ≥ 10,500 jobs/s, ≤ 0.155 ms store CPU | D4                         |
| `strict4`, 20,000 [459-drain]                      |              `Fifo` 667, `KeyedRelaxed` 590, `Relaxed` 2,226 |                               464 |                          304 (`local-w4`) |                                          `Fifo` ≥ 1,500/s | D3                         |
| Cold start, 64 jobs [459-head]                     |         1,228 jobs/s cold vs. 3,184 warm (first 38 vs. 6 ms) |                      1,888 (warm) |                                         — |                       within 15% of warm (first ≤ 8 ms) | D6                         |

The workflow WAL figures come from `wal_b_per_job_median` in [postgres-dispatch-2026-12-09-summary.csv](https://github.com/lvlup-sw/bifrost/blob/6abf46f/docs/architecture/benchmarks/postgres-dispatch-2026-12-09-summary.csv) divided by three steps (Bifrost 85,679 B/run, DBOS 3,280, Restate 2,814).

### Execution sequence

```mermaid
flowchart LR
    E["Phase 0<br/>Tagged baseline<br/>E1"]
    W["Phase 1a<br/>Workflow step cost<br/>W1 -> W2 -> W5 -> W3 -> W6, W4"]
    M["Phase 1c<br/>Agent runtime gaps<br/>M1, M2"]
    D["Phase 1b<br/>Dispatch stability and WAL<br/>D2 -> D1 -> D4 -> D3, D5, D6"]
    S["Phase 2<br/>Spike #396<br/>S1 to S5"]
    B["Phase 3<br/>Bifrost Server<br/>B1 to B8"]
    P["P1<br/>Published claims"]
    E --> W
    E --> D
    E --> S
    W -->|"Gate G1: workflow above DBOS"| B
    D -->|"D2 and D1 done"| B
    S -->|"Gate G2: ADR, Contracts v1, license"| B
    M --> B
    B -->|"Gate G3"| P
```

Phases 1a, 1b, 1c and 2 run concurrently. Inside Phase 1a, `W1` and `W2` land first because they fix the shipped trusted-host topology (`AddBifrostInProcessWorker` plus `UseBifrostWorkflowSupervisor`, the Durable README's in-process worker), which #459 measured, and they keep paying off for routes that stay supervised. `W5` then adds the supervisor-free path, and `W3` and `W6` build on it. Phase 3 begins only after `G1`, `D2`, `D1` and `G2` close.

### Phase 0: evidence and calibration

| ID   | Item and scope                                               | Why (evidence)                                               | Depends on | Done when                                                    | Remit          | Size |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | ---------- | ------------------------------------------------------------ | -------------- | ---- |
| E1   | **Re-run #459 on the `v4.1.0` tag.** Run the drain, workflow and paced-latency workloads on the immutable `v4.1.0` GA tag. Record the 40-char commit SHA and a `pg_test_fsync` run in `host.json`, and document the workflow-workload delta from #435's `InProcessLaunchOutputDocument`. | #459 cites `ac3c5f2`, which no longer resolves on `main`, and its `host.json` records no SHA [459-host]; `pg_test_fsync` was omitted [plan]; #435 (rc.6) added a document write per supervised step. | `v4.1.0` tag | Every published row cites a resolvable tag or SHA; `fdatasync` latency is recorded per session; the #435 delta is documented. This run is the baseline every gate below compares against. | No (benchmark) | S    |

### Phase 1a: the workflow step path

| ID   | Item and scope                                               | Why (evidence)                                               | Depends on | Done when                                                    | Remit | Size   |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | ---------- | ------------------------------------------------------------ | ----- | ------ |
| W1   | **Cut the supervised step cost.** (1) Take the pool budget advisory lock (`SupervisorStore.LockBudgetAsync`, `pg_advisory_xact_lock(hashtextextended(budget, 76331))`, `SupervisorStore.cs:804`) only when the launch can reach a bounded limit of that budget, and read the budget without the lock otherwise. (2) Replace `SweepRetiredAsync`'s per-launch read-write `IsRetiredAsync` transaction on every tick (`AttemptSupervisor.cs:145`, `SupervisorStore.cs:445`) with one read-only query that returns only retired launches. (3) Skip `InProcessWorkerLauncher`'s restore read on lookup when this process reserved the launch; keep the lookup itself, which guards against a double start after a crash. (4) Fold `ClockAsync` and `VerifyLaunchAuthorityAsync` into the transaction that follows them where the lease check allows. | #459 lead 1: each run takes seven transaction-scoped advisory locks; in a 512-run cell they took 11 s of 19 s of statement time, and #459 ranks the budget lock first [459-head]. A 50 ms poll ran at 26.3 runs/s against 23 at 10 ms, so the tick is not the limit [459-wf]. The supervisor remains the path for external work, spend budgets and dependency quotas after `W5`. | E1         | On the workflow workload: ≥ 3× runs/s (≥ 70 runs/s at 2,048 runs), advisory-lock wait < 5% of statement time, and no read-write commits from an idle sweep. Supervisor budget, spend and quota suites pass unchanged. | Yes   | S to M |
| W2   | **Skip Npgsql's session reset on Bifrost data sources.** Set `NoResetOnClose = true` by default on the data sources Bifrost builds, and fix `ApplyDefaultDataSourceSettings` (`DurableWorkflowRegistration.cs:497`), which returns before applying `MaxAutoPrepare = 64` and `AutoPrepareMinUsages = 2` whenever the caller already set `NoResetOnClose`. Give the `LISTEN bifrost_pool_wake` listener (`PostgresWakeNotifier`) a connection that never returns to the pool with a live `LISTEN`. Add an architecture test that bans session-scoped state on pooled connections: session `SET`, `LISTEN` outside the listener, temp tables and session advisory locks. The `bifrost.turn_lock_high` setting from Migrations 25–26 stays: it is tagged with `pg_current_xact_id()` and ignored in any other transaction, so it is already safe without a reset, and it is session-scoped on purpose because a transaction-local setting made inside a PL/pgSQL `EXCEPTION` block rolls back with the subtransaction. | With auto-prepare on, Npgsql cannot use `DISCARD ALL` and sends a seven-statement reset on every checkout: about 50 checkouts and ~360 of 676 statements per workflow run [459-head]. | E1         | `NoResetOnClose` and auto-prepare are both active by default; the architecture test passes; statements per run on the workflow workload drop by ≥ 40% with no regression on the drain workload. | Yes   | XS     |
| W5   | **Run in-process steps without the supervisor.** Productize the path that `MeasureHostedDurableDrain` exercises (#415): an in-process worker host claims grants from `PostgresWorkDispatcher`, runs the bound `IJobHandler`, and completes through `DurableOutcomeWriter`'s batched completion. Routes that declare external work, a spend budget or a dependency quota keep the supervisor. The path writes no `WorkflowSupervisorLaunch`, `WorkflowSupervisorBudget`, `WorkflowDependencyTransition` or `InProcessLaunchOutputDocument` documents, takes concurrency from the allocator's pool, tenant and key limits, and renews active leases in one batched statement per interval. Introduce the step-executor seam (`IStepExecutor`) here, so `Bifrost.Server` (`B1`) reuses it for remote handlers. | No shipped host runs steps without the supervisor today. The #415 harness, whose executor stands in for the supervisor with an immediate handler, ran two-step workflows at ~507 steps/s with 7.0 commits, 57 statements and 15.7 KB WAL per step on another host [415]. | W1, W2     | Routes without external work, spend budget or dependency quota run with zero supervisor documents; the workflow workload reaches ≥ 200 runs/s (600 steps/s) at 2,048 runs. | Yes   | M      |
| W3   | **Commit the continuation in the outcome transaction.** (1) When one host holds the coordinator and dispatcher roles, advance `DurableCoordinator` inside `DurableOutcomeWriter`'s transaction with the typed result in memory, and send no `DurableOutcomeMessage` in that case. Today the writer sends the message and also stages an eager resume (`DurableOutcomeWriter.cs:322-332`), and `DurableEagerCoordinatorBridge.ResumeOutcomesAsync` resumes one notice per transaction after commit (line 65), so each continuation commits twice. Split-role hosts keep the outbox. (2) Replace the per-visit scheduled `DurableAdmissionMessage` that enforces the admission deadline (`DurableCoordinator.cs:546`) with an index on `workflow_pending (dispatch_deadline)` and one sweeper. (3) In `DurableCompletionBatch`, seal the batch before opening the connection, and stop splitting batches on distinct caller cancellation tokens (lines 33, 65) so completions from separate requests batch in server mode. (4) Insert the successor intent already leased when the target pool has capacity, extending eager admission. Replace the run document's per-run history lock with a set-based revision compare-and-swap only if the gate is missed with Marten's batched writes. | Each supervised step costs 36.1 commits and 225 statements; DBOS runs a step on the same PostgreSQL settings in 1.5 commits and 9.3 statements [459-wf]. | W5         | **Gate G1** on the `E1` host. `G1-T`: the workflow workload reaches ≥ 2,500 steps/s at 2,048 runs (above DBOS's 2,474) at ≤ 1.5 commits and ≤ 0.5 ms store CPU per step; target ≥ 4,500 steps/s at ≤ 0.05 commits per step batched. `G1-L`: ≤ 1 commit per step unbatched. Kill tests at every commit point show no lost, duplicated or orphaned step. | Yes   | L      |
| W6   | **Stop rewriting static workflow data every step.** Move `ActivationManifest` and `InitialState` out of `WorkflowRunDocument` (`DurableWorkflowDocuments.cs:18-23`) into an immutable activation document keyed by `ActivationId` and written once. On the `W3` path, write `WorkflowVisitDocument` once per transition instead of once per phase. Store `WorkflowResultDocument.Json` as JSONB instead of an escaped JSON string. Split the cursor into its own table with HOT updates only if the target is missed. | 28.6 KB of WAL per supervised step (85,679 B per run) against 1.1 KB for DBOS and 0.94 KB for Restate [459-wf]; Marten rewrites the whole run document, manifest included, on every cursor advance. | W3         | WAL per step on the workflow workload ≤ 2.8 KB; Inspector, history and audit suites pass. | Yes   | M      |
| W4   | **Cut low-rate latency.** Measure the listener-to-claim hop first, as #459 asks, then fix what it shows. Candidates: claim on wake without a separate grant transaction, and start-and-claim for co-located admission, which commits new work already leased when a slot is free. | At 100/s, Bifrost `Fifo` p50 is 8.8 ms against Restate's 5.7 ms, and 7.5 ms of it is handler entry [459-lat]. The harness already commits `pg_notify` inside each arrival transaction (`NotifyInTransactionAsync`), and its producer wakes every 5 ms, so about 2.5 ms of every engine's p50 is pacing [459-head] item 4. | E1, W2     | p50 at 100/s ≤ 5.7 ms on `Fifo` `hosted` (target ≤ 5.0 ms), with no regression in the 4,000/s `Relaxed` p99. | Yes   | S to M |

### Phase 1b: dispatch stability, fairness and WAL

| ID   | Item and scope                                               | Why (evidence)                                               | Depends on | Done when                                                    | Remit | Size   |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | ---------- | ------------------------------------------------------------ | ----- | ------ |
| D2   | **Remove `hosted` loop bimodality and empty grant commits.** In `PostgresWorkDispatcher`'s shard pump, the short-probe parking (`shortProbeEpoch`, `PostgresWorkDispatcher.cs:1017,1088`) only applies when `stopWhenDrained` is set, so the continuous `RunUntilCompletedAsync`/`RunAsync` loop keeps issuing empty grant transactions on idle shards. Park an empty shard until an arrival wake or a peer shard's completion advances its epoch. | `Relaxed` `hosted` at 20,000 is bimodal (6,047–12,732/s ‡) and `KeyedRelaxed` `hosted` drops to 4,697/s ‡ against 7,362 for `default`; `hosted` spends 0.061 commits per job (`Relaxed`) and 0.056 (`KeyedRelaxed`) against 0.032 [459-drain], [459-cpu]. `Bifrost.Server` runs this loop permanently. | E1         | No ‡ cell in 5 interleaved rounds on any `hosted` arm; `hosted` commits per job ≤ 0.035. | Yes   | S      |
| D1   | **Keep `Fifo` up under live arrivals.** Profile the hosted `Fifo` loop at 4,000/s first, as #459 asks. The leading hypothesis is that `ShouldCoalesceMore` (`PostgresWorkDispatcher.cs:529`) flushes as soon as nothing is uncompleted, so each wake claims and commits two or three jobs; if the profile confirms it, keep coalescing for up to `min(1.5 ms, CompletionFlushInterval)` while arrivals are live. | At 4,000/s offered, `Fifo` `hosted` falls to 1,822/s (p50 27,180 ms, 5/5 saturated) although the same arm drains a parked backlog at 7,287/s [459-lat], [459-head] item 2. | D2         | `Fifo` `hosted` sustains 4,000/s in 5/5 rounds with p99 < 60 ms. | Yes   | S      |
| D4   | **Keep hot key turns resident.** Stop deleting and re-seeding `workflow_key_turn` rows under ordered advisory locks on every batch (`retire_workflow_turn`, Migrations 20 and 25): keep a key's turn row while the key is active, retire idle keys lazily in bounded `pg_try_advisory_xact_lock` batches, and skip `claim_turn_locks` in `seed_workflow_turn` when the row is already resident. | `KeyedRelaxed` costs 0.250 ms of store CPU per job against 0.140 for `Relaxed` (7,362 against 12,576 jobs/s); #459 points at the key-turn locks [459-cpu], [459-head] item 6. | E1         | `KeyedRelaxed` store CPU ≤ 0.155 ms per job and 20,000-job drain ≥ 10,500 jobs/s. | Yes   | S to M |
| D3   | **Speed up strict small-cap pools.** With four in flight and no prefetch, every job pays its own grant and completion. Coalesce the completion handoffs of a small pool into one commit when several slots finish together, on top of `D4` and `D1`, which remove the key-turn and ordered-head costs that separate `Fifo` and `KeyedRelaxed` from `Relaxed` (`Relaxed` `strict4` already runs at 2,226/s). | `Fifo` `strict4` runs at 667/s and `KeyedRelaxed` `strict4` at 590/s, at 1.35–1.56 ms store CPU per job; TickerQ `strict4` runs at 948/s [459-drain], [459-cpu], [459-head] item 3. Per-tenant limits in `Bifrost.Server` exercise this path. | D4, D1     | `Fifo` `strict4` ≥ 1,500 jobs/s at 20,000 jobs. | Yes   | S to M |
| D5   | **Make completions HOT and the first outcome virtual.** (1) Move open-work tracking out of the partial indexes `intent_open_pool` and `intent_open_fairness` (`AllocatorContext.cs:160-166`) into a small `bifrost_allocation.open_work` table written at grant and deleted at completion, and move the dozen readers that count open work per pool to it (grant, supervision counts, worker demand, tenant counts, inspection, scheduled visits). The completion update of `intent` then touches no indexed column and becomes HOT. (2) Keep the first-attempt `revision = 1` outcome on the `intent` row, as Migrations 22 and 23 did for history and the attempt journal, and materialize the physical `outcome` row only before a later revision, an operator decision or a physical `attempt_event` insert that references it (`attempt_event_outcome`, `AllocatorContext.cs:91-93`). If the side table's own writes eat the gain, add a short fast-claim horizon so jobs that finish within seconds skip it. | 2,646 WAL bytes per job against Restate's 805 and DBOS's 1,660 [459-cpu]. Of 12.3 index entries per job, 5 come from the completion update, which cannot be HOT while `outcome_kind` sits in those index predicates ([write volume](../architecture/benchmarks/postgres-dispatch-write-volume.md), "What is left"). | W2         | WAL per `Relaxed` job at 20,000 ≤ 1,700 B (target ≤ 1,050 B); `intent` HOT update ratio ≥ 0.9; no sequential scans of `intent` with a long-running open item among many retained rows; receipt and foreign-key parity tests pass. | Yes   | M to L |
| D6   | **Warm before readiness.** Call `PostgresWorkDispatcher.WarmAsync` (`PostgresWorkDispatcher.cs:154`) and prepare the coordinator and allocator statements in `IHostedLifecycleService.StartingAsync`, before readiness checks pass. | `Relaxed` `cold` at 64 jobs drains at 1,228/s against 3,184/s warm, first handler 38 ms against 6 ms [459-head] item 8. Autoscaled server pods start cold. | W2         | `cold` after `StartedAsync` lands within 15% of `default` at 64 jobs, first handler ≤ 8 ms. | Yes   | S      |

### Phase 1c: agent runtime gaps

These two gaps exist today, without a server, so they ship on their own.

| ID   | Item and scope                                               | Why (evidence)                                               | Depends on | Done when                                                    | Remit | Size |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | ---------- | ------------------------------------------------------------ | ----- | ---- |
| M1   | **Memoize streaming agent responses.** Override `MemoizingAgentChatClient.GetStreamingResponseAsync` (`MemoizingAgentMiddleware.cs`), which today memoizes only `GetResponseAsync`: stream updates to the caller on the first attempt, record `ToChatResponse()` under `JobAttemptContext.RunAsync<ChatResponse>`, and on retry replay the recorded response as updates without calling the model. | A streamed `AIAgent` turn that crashes mid-tool re-bills the model on retry. | None       | A kill-and-retry test shows attempt 2 replays attempt 1's streamed turn and tool calls with zero model calls. | Yes   | S    |
| M2   | **Store durable agent sessions in PostgreSQL.** Ship a PostgreSQL `IDurableAgentSessionStore`; only `InMemoryDurableAgentSessionStore` ships today (`DurableAgentSessions.cs:189`). Fence concurrent writers by session revision. | Agent sessions do not survive a host restart outside tests; `B1` hosts need a shared store. | None       | Sessions survive host restart; a stale writer fails its revision check; the store migrates with `bifrost-schema`. | Yes   | S    |

### Phase 2: the #396 spike, extended

| ID   | Item and scope                                               | Why (evidence)                                               | Depends on            | Done when                                                    | Remit           | Size |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | --------------------- | ------------------------------------------------------------ | --------------- | ---- |
| S1   | **U-1 ADR for server mode.** Record in `docs/adrs/` that runtime-registered service graphs enter through `ServiceCompiler.CompileJson`, remote handlers implement `IContinuationBindings` and `DurableFairnessBinding` behind the single `DurableCoordinator`, and co-located `Outcome → Continuation` fusion (`W3`) satisfies U-1 while Wolverine's outbox stays the transport for split-role deployments, scheduled wakes and external terminal emissions. Correct #397's per-step model, which reads `469 jobs/s` as `469 commits/s` (the replay recorded `0.25` commits per job, `117.2` commits/s), and cite `E1`'s `pg_test_fsync` instead. | [R1](#r1-runtime-registration-and-co-located-fusion-narrow-the-u-1-adr), `ServiceCompiler.cs`, [U-1], [replay] line 71. | None                  | ADR merges under `docs/adrs/`, passes `/design-invariants`; #397's model separates jobs/s from commits/s. | No (ADR)        | S    |
| S2   | **Server protocol design: bindings and operator verbs.** Specify `B1` (speculative continuation on `steps:execute`, tagged with `ExpectedRunRevision`, with the step outcome committed unconditionally), batched `B2` (`bindings:evaluate`) for the eight non-step transitions and revision misses, and `B3-lite` (compiler-emitted RFC 6901 pointers for single-property keys). Specify the operator verbs `pause`, `resume --deployment` with `IWorkflowStateUpcaster`, and `restart --from-step` over `U-7` snapshots, plus `SignalWithStart` and typed `Awakeable<TPayload>` helpers over `DurableCoordinator.Signal`. | [R2](#r2-bindings-span-eight-non-step-transitions-and-concurrent-cursor-mutations), [A1](#a1-what-restate-does-well), [A2](#a2-programming-model-friction-replay-determinism-and-versioning). | S1                    | Every `IContinuationBindings` and `Durable*Binding` call site in `src/Bifrost.Durable` maps to `B1`, `B2` or `B3-lite` with conformance fixtures; verbs, upcasting and generation fencing are specified. | No (design)     | S    |
| S3   | **Contracts v1 for the handler protocol.** In TypeSpec (`src/Bifrost.Platform.Contracts`): `POST /bifrost/v1/steps:execute` over HTTP/2 with an NDJSON response stream (`heartbeat`, `memo`, `yield` for `DurableHandlerYield`, and `completed` carrying the result, optional `WorkflowInferenceEvidence` and the speculative continuation), cancellation by stream reset, unary `effects:authorize` and `effects:observe` so pre-I/O permits work through buffering proxies and Lambda, `bindings:evaluate`, and an inline `StateEnvelope` with `(SchemaId, SchemaVersion)`, digest and a size cap. State the protocol support window across releases. | [R4](#r4-content-addressed-state-caching-schema-upcasting-e2e-encryption-and-tiered-blob-storage), [R5](#r5-unified-sub-step-memoization-streaming-llm-tee-and-pre-authorized-effects), [R6](#r6-stateless-streaming-istepexecutor-persistent-worker-streams-and-trustedworkerrunner-boundary). Reverse worker streams, blob tiering and payload encryption are [deferred](#deferred-past-420). | S2                    | TypeSpec compiles to C#, JSON Schema and Zod with wire fixtures and a `ContractsVersion` bump. | Yes (Contracts) | M    |
| S4   | **Server-mode benchmark arms.** Add drain, workflow and paced-latency (100, 1,000, 4,000/s) arms to `compare.py` that drive `Bifrost.Server` over HTTP/2 loopback beside Restate and DBOS, retiring #397's analytical spreadsheet. | Closes the in-process vs. loopback asymmetry noted in [audit-2026-12-07] §5.10. | S3 prototype, W3, W4  | Server-mode arms run 5 interleaved rounds on the `E1` host. | No (benchmark)  | S    |
| S5   | **License self-hosting grant and trademark clearance (#396 §4).** | Self-hosting the server container differs from NuGet embedding; Restate's server is BSL 1.1 [restate-license] and its internal log crate is `restate-bifrost` [restate-arch]. | Owner decision (Reed) | Additional Use Grant text final; trademark clearance closed. | No              | XS   |

**Gate G2** requires S1, S2, S3 and S5 complete.

### Phase 3: the Bifrost Server (#395 phase 2)

| ID   | Item and scope                                               | Why (evidence)                                               | Depends on     | Done when                                                    | Remit                | Size   |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | -------------- | ------------------------------------------------------------ | -------------------- | ------ |
| B1   | **Bifrost Server host.** Stateless ingress and admin API: start, durable `AttachAsync`, signal, `SignalWithStart`, and a `Query` that reads the latest committed `U-7` state from PostgreSQL. W3C `traceparent` spans across `DurableCoordinator`, the step executor and `WorkflowEffectJournal`. Tenant-scoped `IWorkflowInspectionSource` behind `DurableInspectorStateProvider`. A push `IStepExecutor` (from `W5`) over the `S3` protocol, the batched `B2` evaluator, and an SDK-built container image. | #397 option A [397], built on `W5`, `W3`, `W4`, `D2` and `D1`. | G1, D2, D1, G2 | **Gate G3** on the `E1` host: the `S4` server arm drains ≥ 8,500 jobs/s (1.77× Restate `default`), p50 ≤ 5.7 ms at 100/s, 0/5 saturated at 4,000/s with p99 < 75 ms, and ≥ 2,500 workflow steps/s over HTTP/2. | Yes                  | L      |
| B2   | **.NET Handler SDK.** Remote `IAttemptStepMemoizer` behind `JobAttemptContext.RunAsync<T>` keyed by `AttemptStepKey(Tenant, EffectScope, StepKey)`, with writes fenced by the attempt's lease token and the memo snapshot sent inline on retry; `effects:authorize` and `effects:observe` for non-idempotent `WorkflowEffectJournal` effects, with a disconnect between them ending in `ReviewRequired`; `IWorkflowStateUpcaster`; and an `AGWF*` analyzer for duplicate literal `stepKey`s in one handler. The in-process `PostgresAttemptStepMemoizer` keeps first-writer-wins (`ON CONFLICT DO NOTHING`), which records the effect that happened. | [R5](#r5-unified-sub-step-memoization-streaming-llm-tee-and-pre-authorized-effects). Remote writers need the fence an in-process lease already gives. | S3, B1         | A mid-stream kill test shows attempt 2 replays attempt 1's memos with zero extra reads, rejects a zombie memo write from attempt 1's expired lease, and quarantines an unconfirmed external effect in `ReviewRequired`. | Yes                  | M      |
| B3   | **Deployment registry.** Discovery, immutable deployments, activation pinning, state-schema compatibility preflight (registered upcaster chains), and drain. | #397 [397], [restate-versioning]. | S3, B1         | In-flight runs stay pinned across rollouts; drain counters and upcaster chains validate at registration. | Yes                  | M      |
| B4   | **Operator verbs and client helpers.** `pause`, `resume --deployment` (with upcasting) and `restart --from-step` (restoring `U-7` state at the node, no code replay), plus `Awakeable` and `SignalWithStart` client helpers, as specified in `S2`. | [A1](#a1-what-restate-does-well), [restate-1.6]. | S2, B3         | End-to-end tests cover each verb under generation fencing, including a v1 → v2 upcast and a restart that keeps prior approvals and memos. | Yes                  | M      |
| B5   | **Versioned shared-database admission (`bifrost_allocation.admit_remote_v1`).** A new versioned PL/pgSQL entry point for admitting jobs and workflow starts inside a caller-owned `NpgsqlTransaction` (`WorkflowTransactions.CallerOwned.cs`, today reached through `IPostgresRemoteJobAdmission`), with a schema-version handshake so client minor versions decouple from server migrations. | [Smaller points](#smaller-points), [A6](#a6-state-of-the-art-capability-matrix-restate-18-temporal-net-122-dbos-and-bifrost). | B1             | A client on minor N admits atomically in a domain transaction against a server on N+1; an incompatible major fails fast with a typed error. | Yes                  | S      |
| B6   | **Transport auth and scoped lease tokens.** mTLS or signed handler requests, tenant-bound authorization on every server and inspection endpoint (binding tenant claims into `IWorkflowInspectionSource`; `MapBifrostInspector` already requires an authenticated operator outside Development, `BifrostInspectorExtensions.cs:128`), and lease tokens bound to `(Tenant, InvocationId, WorkId, LeaseId, Generation, ExpiresAt)`. | #397 security requirements [397], [audit-2026-12-07] §5.9. | S3, B1         | Unsigned, expired, cross-tenant or superseded callbacks fail closed (401, 403 or 409). | Yes                  | S to M |
| B7   | **`AddBifrostServer()` in `Bifrost.Aspire` and a starter template.** | #397 option C1 [397]. | B1             | A local Aspire app boots the server and a handler with a full trace waterfall and `aspire publish` manifests. | Yes                  | S      |
| B8   | **Recovery and soak gate.** Extend `tests/Bifrost.Recovery.Rehearsal` and `Bifrost.Testing` with a PITR drill covering server state, kill tests mid-step and between permit and observation, delayed zombie lease callbacks, primary failover (`pg_promote`), and a 60-minute sustained soak at the `G3` workflow rate. | [A5](#a5-disaster-recovery-and-rpo), [Formal safety invariants](#formal-safety-invariants-and-deterministic-chaos-verification-matrix-i-1-to-i-5). | B1             | The suite passes with no forked cursor or lost step, and heap and B-tree page counts stay flat over the soak. | No (drill and CI gate) | M      |

### Phase 4 and later: unchanged from #395

Serverless handlers (#397 option B), the first-party TypeScript SDK (option D, generated from the `S3` contracts), and the Kubernetes operator, Helm chart and managed cloud (options C2, E) keep their #395 demand gates [395] on top of `G1`–`G3`. They are not part of 4.2.0.

### Positioning, staged by verified gate

| ID   | Item                                                         | Why (evidence)                                               | Done when                                                    | Remit     | Size |
| ---- | ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ | --------- | ---- |
| P1   | **Publish benchmark claims only behind tagged gates.** *After `E1`:* lead with durable dispatch (2.63× Restate and 3.06× DBOS at 20,000 jobs; 2.1× less total CPU per job; 2.8× fewer WAL syncs per job; the only engine unsaturated at 4,000/s; 3.21× Restate with keyed caps), credit Restate's leads at 100/s p50 (5.7 against 8.8 ms) and write bytes (805 against 2,646 B per job), and make no workflow throughput claim. *At `G1`:* publish workflow throughput. *At `D5` and `W4`:* publish the compacted WAL and low-rate latency. *At `G3`:* publish server-mode figures against Restate. | [459-headline], [459-lat], [459-cpu], [459-wf], [audit-2026-12-07] §5.10, §5.12. | `README.md`, `learn/comparison.md` and the benchmark docs cite an immutable tag or SHA and the exact transport arm for every claim. | No (docs) | XS   |

### Deferred past 4.2.0

These parts of the design are direction, not 4.2.0 scope. Each reopens under #395 when a customer or a missed gate asks for it.

- **Persistent reverse worker streams and Unix-socket sidecars** (`CONNECT /bifrost/v1/worker-stream`, dual slot and byte credits, in-band permit and cancel frames). v1 pushes over HTTP/2 (`S3`); `S4` and `B7` run TCP only.
- **Client-side payload encryption** (`IWorkflowPayloadCodec`, AES-256-GCM over Zstd, the Inspector codec endpoint) and optional row-level security policies.
- **Large-state tiering**: `IWorkflowBlobStore` (`PostgresWorkflowBlobStore`, presigned object-store URIs), the digest LRU cache and `DigestOnly` encoding. v1 caps inline state size.
- **Keyed state affinity** (old `B9`): consistent-hashed replica affinity, a Fusion-cached cursor and a `Query` served from cache. v1 serves `Query` from PostgreSQL (`B1`) and keeps keys hot with `D4`.
- **Live token fan-out** of zero-WAL `progress` frames to attached clients. `M1` covers in-process streaming.
- **Storage tuning beyond the gates**: autovacuum parameters baked into migrations and optional time-range partitioning of `intent`, `outcome` and `attempt_step_memo`.

### Explicit non-goals

- **No Bifrost-owned replicated log or RocksDB/Tsavorite engine** (Part 2, `F1`–`F3`). PostgreSQL already uses 1.6× less store CPU (0.140 against 0.226 ms), 2.1× less total CPU and 2.8× fewer WAL syncs per job than Restate [459-cpu]; transaction topology (`W3`), wake latency (`W4`) and WAL layout (`D5`, `W6`) close the rest without saddling customers with stateful quorum operations.
- **No positional call-counter replay (`ctx.run` index journaling).** Positional replay determinism (`RT0016` in Restate, `NonDeterministicWorkflowError` in Temporal, `DBOSStepNondeterminismError` in DBOS) is the leading production failure mode in durable execution [restate-versioning], [perun]. Bifrost keeps sub-step durability on named keys (`JobAttemptContext.RunAsync<T>(stepKey, ...)`) plus `U-7` immutable state snapshots.
- **No user-facing wire expression language (`B3` full).** Replaced for portable catalogs by [the 2026-12-17 decision record](../adrs/2026-12-17-portable-workflows-expression-language.md) (R-1). Only compiler-emitted RFC 6901 pointers (`B3-lite`); user logic stays in C# or TypeScript via `B1` and `B2`.

### Design decisions and owner sign-offs

| Decision                                             | Resolution / proposed default                                | Owner       | Blocks        |
| ---------------------------------------------------- | ------------------------------------------------------------ | ----------- | ------------- |
| Supervisor-free in-process steps (`W5`)              | **Resolved (Reed, 2026-12-09):** in-process routes run without the supervisor unless they declare external work, a spend budget or a dependency quota. The supervisor stays the default for those and for isolated workers. | Reed        | W5, W3, B1    |
| Gate `G1` bar (`W3`)                                 | **Resolved (Reed, 2026-12-09):** gate ≥ 2,500 steps/s on the workflow workload (above DBOS) at ≤ 1.5 commits per step; target ≥ 4,500 steps/s at ≤ 0.05 commits per step batched. `G1-L`: ≤ 1 commit per step unbatched. | Reed        | B1 start      |
| Server v1 scope                                      | **Resolved (Reed, 2026-12-09):** ship the paved path in 4.2.0 and defer the items under [Deferred past 4.2.0](#deferred-past-420). | Reed        | S3, B1        |
| Binding evaluation (`S2`)                            | **Resolved:** `B1` speculative continuation with the step outcome committed unconditionally, batched `B2` for the eight non-step transitions and revision misses, `B3-lite` pointers. | S2          | S3            |
| State envelope (`S3`)                                | **Resolved for v1:** inline `StateEnvelope` with `(SchemaId, SchemaVersion)`, digest and a size cap; tiering and encryption deferred. | S3          | S3, B1        |
| Wire transport (`S3`)                                | **Resolved for v1:** HTTP/2 with NDJSON response streaming for `steps:execute`, unary `effects:*` and `bindings:evaluate`; no `protoc` toolchain. Reverse streams deferred. | S3          | S3, B1        |
| Server database topology (`B1`, `B5`, `B7`)          | **Proposed:** co-locate in isolated `bifrost_*` schemas inside the application's PostgreSQL when present, keeping atomic `admit_remote_v1`; a dedicated managed PostgreSQL for teams without one. | Reed        | B1, B7        |
| License self-hosting grant and trademark (`S5`)      | **Resolved (Reed, 2026-12-09):** `LICENSE` Additional Use Grant permits self-hosting `LevelUp.Bifrost.Server` for an organization's own internal or customer-facing applications while retaining the third-party hosted/managed-service prohibition; `LevelUp.Bifrost.Server.Sdk` ships under Apache-2.0; nominative disambiguation recorded in `TRADEMARKS.md` (#481). | Reed        | G2            |
| #459 provenance                                      | Closed by re-running on the `v4.1.0` tag (`E1`).             | E1          | Public claims |

### Sources for the recommendation set

- [459-headline]: #459, comparison doc, [Headline figures (2026-12-09)](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#headline-figures-2026-12-09)
- [459-drain]: #459, [Persisted completions per second (2026-12-09)](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#persisted-completions-per-second-2026-12-09), raw rows in [postgres-dispatch-2026-12-09-summary.csv](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-2026-12-09-summary.csv)
- [459-wf]: #459, [Durable three-step workflows (2026-12-09)](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#durable-three-step-workflows-2026-12-09)
- [459-lat]: #459, [Paced latency (2026-12-09)](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#paced-latency-2026-12-09), raw rows in [postgres-dispatch-2026-12-09-latency-summary.csv](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-2026-12-09-latency-summary.csv)
- [459-cpu]: #459, [CPU and durable cost per job at 20,000 jobs (2026-12-09)](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#cpu-and-durable-cost-per-job-at-20000-jobs-2026-12-09)
- [459-head]: #459, [Where Bifrost has headroom (2026-12-09)](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#where-bifrost-has-headroom-2026-12-09), items 1–8
- [459-host]: #459, [postgres-dispatch-2026-12-09-host.json](https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-2026-12-09-host.json)
- [415]: #415, [durable batch dispatch](2026-12-08-durable-batch-dispatch.md) and `MeasureHostedDurableDrain` (`tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.HostedDrainBenchmark.cs`)
- [plan]: [Bifrost competitive benchmark plan (post stack 437)](https://claude.ai/artifact/WuzcvSF6k4j2boPmnK9BXK)
- [replay]: 2026-12-06-postgres-14k-dispatch-replay.md(../research/2026-12-06-postgres-14k-dispatch-replay.md)
- [audit-2026-12-07]: 2026-12-07-durable-execution-competitive-audit.md(../research/2026-12-07-durable-execution-competitive-audit.md)
- [refill]: postgres-refill.md(../architecture/benchmarks/postgres-refill.md)
- [397]: #397, `docs/designs/2026-12-08-bifrost-server-deployment.md`
- [395]: #395, the Bifrost Server epic
- [U-1]: [U-1 invariant](../architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md)
- [restate-arch]: [Restate architecture reference](https://docs.restate.dev/references/architecture)
- [restate-clusters]: [Restate clusters](https://docs.restate.dev/server/clusters)
- [restate-backup]: [Restate data backup](https://docs.restate.dev/operate/data-backup)
- [restate-versioning]: [Restate versioning](https://docs.restate.dev/services/versioning)
- [restate-changelog]: [Restate server changelog](https://docs.restate.dev/changelog/)
- [restate-1.6]: [Restate 1.6](https://restate.dev/blog/announcing-restate-1-6)
- [restate-k8s]: [Restate on Kubernetes](https://docs.restate.dev/server/deploy/kubernetes)
- [restate-license]: [Restate license (BSL 1.1)](https://github.com/restatedev/restate/blob/main/LICENSE)
- [perun]: [Restate in production: five failure patterns](https://perun.au/insights/restate-production/)

[459-headline]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#headline-figures-2026-12-09
[459-drain]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#persisted-completions-per-second-2026-12-09
[459-wf]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#durable-three-step-workflows-2026-12-09
[459-lat]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#paced-latency-2026-12-09
[459-cpu]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#cpu-and-durable-cost-per-job-at-20000-jobs-2026-12-09
[459-head]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-comparison.md#where-bifrost-has-headroom-2026-12-09
[459-host]: https://github.com/lvlup-sw/bifrost/blob/c6d6f14027274620ffe57f38c7050402288f50d8/docs/architecture/benchmarks/postgres-dispatch-2026-12-09-host.json
[415]: 2026-12-08-durable-batch-dispatch.md
[plan]: https://claude.ai/artifact/WuzcvSF6k4j2boPmnK9BXK
[replay]: ../research/2026-12-06-postgres-14k-dispatch-replay.md
[audit-2026-12-07]: ../research/2026-12-07-durable-execution-competitive-audit.md
[refill]: ../architecture/benchmarks/postgres-refill.md
[397]: https://github.com/lvlup-sw/bifrost/pull/397
[395]: https://github.com/lvlup-sw/bifrost/issues/395
[U-1]: ../architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md
[restate-arch]: https://docs.restate.dev/references/architecture
[restate-clusters]: https://docs.restate.dev/server/clusters
[restate-backup]: https://docs.restate.dev/operate/data-backup
[restate-versioning]: https://docs.restate.dev/services/versioning
[restate-changelog]: https://docs.restate.dev/changelog/
[restate-1.6]: https://restate.dev/blog/announcing-restate-1-6
[restate-k8s]: https://docs.restate.dev/server/deploy/kubernetes
[restate-license]: https://github.com/restatedev/restate/blob/main/LICENSE
[perun]: https://perun.au/insights/restate-production/

## Part 1: Refinements to the Bifrost Server design (#397)

### The delta from the README diagram

Below is the README's [How it works](../../README.md#how-it-works) pipeline adapted for `Bifrost.Server`. The four execution stages, admission receipts, dependency quotas, and pool fairness policies remain unchanged. Handlers move out of process behind a stateless streaming `IStepExecutor` (HTTP/2 NDJSON push or persistent reverse TCP/UDS worker streams), consistent-hashed key affinity keeps hot cursors and `AgentSession` snapshots warm in memory, and PostgreSQL remains the sole durability authority.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../images/bifrost-server-delta-dark.svg">
  <img src="../images/bifrost-server-delta.svg" alt="The README job diagram redrawn for Bifrost Server. Unchanged: the four stages, schedules, admission, the dispatch policy, reviewer sign-off and the accepted-jobs store. New: a consistent-hashed server lane with SQL-CAS-fenced Fusion state cache, a streaming step executor (HTTP/2 NDJSON push + persistent reverse TCP/UDS streams), a batched pure binding evaluator, deployment registration, and PostgreSQL stores for deployments, deduplicated activation manifests, and compressed/encrypted large-state blobs. Moved: your handler SDK, out of process, executing the job step, streaming heartbeats, token progress and memos, and pre-evaluating post-step continuations. Optionally the app still admits work atomically in its own PostgreSQL transaction via admit_remote_v1." width="960">
</picture>

- **New.** Stateless streaming `IStepExecutor` (`R6`), batched pure binding evaluator (`R2`), deployment & content-addressed `WorkflowActivationDocument` store, PITR-consistent `PostgresWorkflowBlobStore` (`R4`), and SQL-CAS-fenced keyed state affinity cache + snapshot `Query` (`B9`).
- **Moved.** The Handler SDK runs in the customer's process, executes `IJobHandler<TRequest, TResult>`, streams `heartbeat`, incremental `memo`, zero-WAL live token `progress`, or slot-releasing `yield` frames (`R5`, `R6`), applies `IWorkflowPayloadCodec` encryption and `IWorkflowStateUpcaster` transforms (`R4`), and returns speculative post-step `ContinuationPlanner` decisions (`R2`).
- **Changed.** `DurableCoordinator` executes runtime-registered `ServiceDefinition` graphs (`R1`) and commits `Outcome + Cursor CAS + Next Lease Handoff` in one single-RTT set-based CTE without internal Wolverine outbox hops (`R3`). Callers admit via `Bifrost.Client`/HTTP or atomically inside their own PostgreSQL transaction via `bifrost_allocation.admit_remote_v1` (`B5`).

Auditing #397 against live `src/Bifrost` and `src/Bifrost.Durable` yields six refinements (`R1`–`R6`). Parts of `R4`–`R6` (reverse worker streams, blob tiering, the digest cache, payload encryption, live token fan-out) are [deferred past 4.2.0](#deferred-past-420); the recommendation set governs what ships.

### R1. Runtime registration and co-located fusion narrow the U-1 ADR

#397 treats "a runtime IR loader with registration-time validation" as greenfield work and proposes a sweeping U-1 amendment. On live `main` (`7c71715`), the compiler spine and single-runtime convergence are already in place:

- `SagaWorkflow<TState>` has already been retired from `src/`, and `.exarchos/invariants.md` (`U-1`) establishes `ServiceDefinition` + `DurableCoordinator` as Bifrost's sole canonical durable runtime.
- `ServiceCompiler.CompileJson(string json, modules)` (`src/Bifrost/Services/Compilation/ServiceCompiler.cs`) already runs the exact same `GraphValidator`, `WorkflowValidator`, `AGWF*` diagnostics, and ontology action-reference checks (`WorkflowActionReference`) as C# Roslyn compilation, emitting identical graph digests, `WorkflowTransitionTable`s, and role manifests (`CoordinatorManifest`, `DispatcherManifest`, `WorkerManifest`).

The U-1 ADR (`S1`) therefore needs to record only two narrow architectural rules:

1. **Remote binding adapters behind the single `DurableCoordinator`:** Server mode drives runtime-registered `ServiceDefinition` graphs through `DurableCoordinator` and `ContinuationPlanner` using remote `IContinuationBindings` / `DurableFairnessBinding` adapters (`R2`). No parallel server coordinator is created.
2. **Co-located intra-transaction `Outcome → Continuation` fusion complies with U-1:** When a host holds both `ServiceRole.Coordinator` and `ServiceRole.Dispatcher` (always true in `Bifrost.Server` and standard embedded hosts), advancing `DurableCoordinator` directly inside `DurableOutcomeWriter`'s PostgreSQL transaction—omitting intermediate `DurableOutcomeMessage` and `DurableAdmissionMessage` Wolverine outbox rows—honours U-1's single transactional boundary while eliminating 4–5 redundant commits per step. Wolverine's durable outbox remains the transport for split-role topologies, scheduled wakes, and external `TerminalEmission` messages (`DurableCoordinator.Terminal.cs`).

### R2. Bindings span eight non-step transitions and concurrent cursor mutations

An initial server sketch might assume a step handler simply returns branch flags (`B1`) with an occasional callback (`B2`) for fork joins. Auditing every `IContinuationBindings.Invoke` and `Durable*Binding` call site across `ContinuationPlanner.cs` and `DurableCoordinator.*.cs` reveals three structural requirements:

1. **`IJobHandler<TRequest, TResult>` never receives `TState`.** A `Dispatch` node projects `Request(TState) → TRequest`, `Operation(TState) → OperationKey`, and `Deadline(TState) → DateTimeOffset`; the worker executes `TRequest → TResult` (allowing one catalog `Job` to serve multiple workflows and standalone dispatches); then the coordinator evaluates the edge reducer `(TState, TResult | DispatchFailure | ...) → TState'`, subsequent pure `NodeKind.Step` reducers, `Branch`/`Loop` guards, and the *next* node's `Request(TState')` and `DurableFairnessBinding.Select(TRequest')`.
2. **Eight workflow transition classes execute bindings with *no* preceding step response:**
   - **Workflow start** via raw HTTP ingress or `Bifrost.Quartz` cron occurrences (`StartCoreAsync` → `ResolveCursor` → initial `Dispatch.Request` + `FairnessKey`).
   - **External signal delivery and signal timeout** (`DurableCoordinator.Signal.cs`: `OnSignaled`, `OnTimedOut`, including FIFO buffered signals).
   - **Human approval decision and approval timeout** (`DurableCoordinator.Approval.cs`).
   - **Sleep wake** (`DurableCoordinator.Sleep.cs`: advancing past `NodeKind.Sleep` through pure `Step`/`Branch`/`Loop` nodes to stage the next `DispatchIntent`).
   - **Subworkflow completion** (`DurableCoordinator.Child.cs`: parent `OnCompleted(parentState, childState)`).
   - **Structured fork join merge** (`DurableCoordinator.Fork.cs`: concurrent arms race on the PostgreSQL join barrier; only the database transaction identifies the final arriver for `Join.Merge`).
   - **Server-synthesized failures, cancellations, and multi-visit async saga compensations** (`DurableCoordinator.Compensation.cs`, `WorkflowRollbackState`: when a worker crashes or its lease expires, there is no step response on which to piggyback `OnFailure` or inverse compensation input projection).
   - **Standalone job submission policies** (`DurableSubmissionBinding`, `DurableFairnessBinding`).
3. **`run.Revision` can advance while a step is in flight.** A concurrent buffered signal arrival or sibling fork arm mutation can increment `run.Revision` between step dispatch and step completion.

| Mechanism                                                    | Role in the SOTA binding protocol                            | Wire & lock cost                                             |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| **`B1`. Speculative Fused Step + Continuation (`steps:execute`)** | The Handler SDK loads both `WorkerManifest` and `CoordinatorManifest`. On dispatch, the server attaches `ContinuationContext { ExpectedRunRevision, CurrentState | StateDigest, Node, LoopIterations, ActivationInputs }`. After `IJobHandler` produces `TResult`, the SDK evaluates `ContinuationPlanner` + `ResolveCursor` + `DurableFairnessBinding` in-process and returns `(Outcome, TResult, ExpectedRunRevision, PrecomputedContinuation)`. **Crucial safety decoupling:** inside `W3`'s single-RTT CTE, `TResult` commits *unconditionally* under the valid `LeaseToken`, while `PrecomputedContinuation` applies if and only if `cursor.revision == ExpectedRunRevision` (`99.9%+` of steps). On a revision mismatch or fork-join last arrival, `TResult` remains durably committed (zero wasted LLM/tool work) and the row returns `ContinuationDeferred` for immediate `B2` evaluation. | **Zero extra round trips** on the steady-state step hot path; zero wasted step retries on cursor races. |
| **`B2`. Batched Pure Binding Evaluator (`bindings:evaluate`)** | Stateless endpoint on the Handler SDK evaluating a batch of pure `IContinuationBindings` / `Durable*Binding` transitions in **one HTTP/2 request** across concurrent runs for all **8 non-step transitions** and any `ContinuationDeferred` rows (`Bifrost.Client` also pre-evaluates `Start` locally so typed client starts pay 0 extra hops). Always invoked *outside* PostgreSQL transactions and committed under `(Generation, Revision)` SQL CAS. | One batched HTTP/2 RPC amortized across $N$ events; **zero DB lock hold time** during user code. |
| **`B3-lite`. Compiler-emitted RFC 6901 JSON Pointer hints**  | Keep a user-authored expression DSL (`B3` full) out of scope (replaced for portable catalogs by [the 2026-12-17 decision record](../adrs/2026-12-17-portable-workflows-expression-language.md), R-2) (zero new `AGWF*` language surface), while letting `Bifrost.Generators` and the TypeScript SDK emit an optional RFC 6901 JSON Pointer (`"/tenantId"`, `"/orderId"`) on `BindingReference` whenever a `FairnessKey`, `OperationKey`, or field projection is a direct property access (when cleartext metadata is enabled). | **Zero hops** for simple fairness/idempotency keys on raw HTTP or shared-DB admission. |

### R3. Single-commit floor at concurrency 1; `≤ 0.05` commits/step single-RTT CTE batching under load

- **Single-flight latency floor (`G1-L`, concurrency = 1):** Fuse `Outcome + Cursor CAS + Next Step Lease` into **1 synchronous PostgreSQL commit** (`1 RTT`) per steady-state step (paired with `0-hop` synchronous lease claim at workflow start, `W4`), matching Restate's 1 quorum append per sequential action.
- **Concurrent throughput regime (`G1-T`, concurrency ≥ 32):** Coalesce concurrent completions across runs (`0–1.5 ms` adaptive window, `B ≤ 128`, detached from caller `HttpContext.RequestAborted` tokens) into a **single-RTT set-based CTE** ([Dimension 1](#dimension-1-single-rtt-workflow-commit-fusion-and-batched-continuation-handoff)), cutting steady-state durability cost to **`0.01–0.05` commits/step** (`6,000–9,000+ steps/s` on a 2-vCPU PostgreSQL store).

### R4. Content-addressed state caching, schema upcasting, E2E encryption, and tiered blob storage

Because `U-7` guarantees immutable record state and `B1`/`B2` evaluate `TState` inside the customer's SDK rather than inside SQL, every workflow state snapshot is an opaque, content-addressed `StateEnvelope`:

```
StateEnvelope { Digest, SchemaId, SchemaVersion, Codec, Encoding, Inline?, BlobUri? }
```

- **SDK-side state schema evolution (`IWorkflowStateUpcaster`, `B2`/`B3`/`B4`):** Tagging every snapshot with `(SchemaId, SchemaVersion)` allows new deployments to register pure `IWorkflowStateUpcaster` chains (`v1 → v2`) in the Handler SDK. When an operator migrates in-flight or paused runs via `resume --deployment` (`B4`), the SDK deterministically upcasts the `v1` snapshot before invoking the next reducer—eliminating code-replay patching (`patched()`) hazards.
- **Zero-knowledge client-side E2E encryption (`IWorkflowPayloadCodec`, `B6`):** Because `Bifrost.Server` routes executions solely via cleartext envelope metadata (`Tenant`, `Scope`, `Node`, `CursorId`, `Digest`, and SDK-extracted `FairnessKey` / `OperationKey`), customers can enable `Codec = "zstd+aes-256-gcm"` (compressing *before* encrypting, with `(Tenant, Scope, SchemaId, Digest)` bound as AEAD Associated Authenticated Data) in `Bifrost.Client` and the Handler SDK. `Bifrost.Server`, `workflow_run_cursor`, `WorkflowResultDocument`, and `bifrost_blobs` store and route ciphertext without ever holding tenant decryption keys, while authorized operator browsers decrypt views locally via a loopback/intranet Codec endpoint in `Bifrost.Inspector`—matching Temporal's `PayloadCodec` zero-knowledge model.
- **Below 256 KB (inline + warm-handler SHA-256 digest LRU):** Long-lived handler pods cache recent `StateEnvelope` bytes/objects in a bounded LRU (default 64 MB) keyed by `(Tenant, Digest)`. Under consistent-hashed key affinity (`B9`), `Bifrost.Server` tracks digest residency per worker stream and sends `Encoding = DigestOnly` on step $k+1$ (falling back inline on `412 StateCacheMiss`), eliminating repeated wire transfers of multi-turn agent transcripts.
- **At or above 256 KB (`IWorkflowBlobStore`, complementing `IDurableAgentSessionStore`):** Externalize large immutable payloads out of cursor tuples:
  - **Default (`PostgresWorkflowBlobStore`):** Table `bifrost_blobs(tenant, digest, ref_floor_at, payload bytea, PRIMARY KEY (tenant, digest))` configured with `ALTER COLUMN payload SET STORAGE EXTERNAL` (bypassing redundant PG LZ TOAST compression because payloads are pre-compressed with Zstd prior to optional AEAD encryption). Requires zero external object storage, avoids rewriting unchanged blobs across steps, and is **100% atomic with PostgreSQL PITR (`B8`)**.
  - **Serverless / FaaS option (`ObjectWorkflowBlobStore`):** S3 / Cloudflare R2 / Azure Blob backend issuing short-lived tenant-scoped presigned `GET`/`PUT` `BlobUri`s so multi-megabyte contexts bypass `Bifrost.Server` memory and AWS Lambda's 6 MB payload ceiling.

### R5. Unified sub-step memoization, streaming LLM tee, and pre-authorized effects

Wire the Handler SDK directly into `src/Bifrost/Execution/AttemptStepMemoization.cs` (`AttemptStepKey(Tenant, EffectScope, StepKey)` and `IAttemptStepMemoizer`) and `src/Bifrost.Schema/Effects/AttemptStepMemo.cs`:

- **Stable lookup key `(Tenant, EffectScope, StepKey)` + SQL `LeaseToken` write fence:** `EffectScope` (`JobAttemptContext.EffectId`) stays invariant across retry attempts of a visit so Attempt 2 hits Attempt 1's memos, while every server memo write validates the active attempt's signed `LeaseToken` against `bifrost_allocation.intent(tenant, work_id, lease_id)` in SQL—preventing an evicted zombie worker from polluting `attempt_step_memo` (closing the unfenced `INSERT ... ON CONFLICT DO NOTHING` gap in `PostgresAttemptStepMemoizer.cs:55-58`). A `U-5` `AGWF*` Roslyn analyzer (`AgwfCatalog.tsp`) flags duplicate literal `stepKey`s in the same handler at compile time.
- **Zero-RTT retry hydration & post-settlement GC:** On `Attempt == 1`, `MemoSnapshot` is omitted. On `Attempt > 1`, `Bifrost.Server` reads `bifrost_effects.attempt_step_memo` for `(Tenant, EffectScope)` once during dispatch and embeds `MemoSnapshot` inline in `steps:execute` (0 extra read RPCs). Once a visit settles past its rerun/retention horizon (or via time-partition drop), settled `attempt_step_memo` rows are pruned asynchronously so `bifrost_effects` never grows without bound.
- **Unified streaming LLM tokens + durable memoization (`MemoizingAgentChatClient`):** In `src/Bifrost.Agents.AgentFramework/MemoizingAgentMiddleware.cs`, `MemoizingAgentChatClient` currently overrides only `GetResponseAsync` (line 96), leaving `GetStreamingResponseAsync` unmemoized. This gap exists without a server, so `M1` closes it in-process. Overriding `GetStreamingResponseAsync` to **stream `ChatResponseUpdate` deltas to the caller while coalescing `.ToChatResponse()` into `JobAttemptContext.RunAsync<ChatResponse>`** (and, later, onto a server `progress` stream) gives `Microsoft.Agents.AI` (`AIAgent`) users real-time token streaming on Attempt 1 *and* zero-cost deterministic replay (emitting the memoized response without re-billing the LLM) if the worker crashes on tool call 4 of 5.
- **Two-tier effect durability (0-RTT idempotent memos vs. deadlock-free pre-authorized external effects):**
  1. *Tier 1 — Idempotent / LLM sub-steps (`JobAttemptContext.RunAsync<T>`):* Streamed asynchronously as `{ "kind": "memo", ... }` frames over the open response stream and batched by the server with zero handler stall.
  2. *Tier 2 — Non-idempotent external mutations (`WorkflowEffectJournal` over HTTP):* Before executing an irreversible external side effect lacking a provider idempotency key, the SDK acquires a durable permit fenced by `LeaseToken` and awaits commit confirmation. Push/FaaS handlers call sideband unary `POST /bifrost/v1/effects:authorize` and `effects:observe` (avoiding half-duplex request/response stream deadlocks on AWS Lambda Response Streaming and request-buffering L7 proxies), while full-duplex `worker-stream` connections multiplex permit frames in-band. Any disconnect between permit grant and `effects:observe` deterministically transitions the visit to `ReviewRequired` (`WorkflowEffectJournal.cs:229-304`)—preserving Bifrost's signature external-effect safety guarantee across polyglot remote workers.

### R6. Stateless streaming `IStepExecutor`, persistent worker streams, and `TrustedWorkerRunner` boundary

`TrustedWorkerRunner` (`src/Bifrost.Durable/Workflow/Supervisor/Runner/TrustedWorkerRunner.cs:22-109`) requires direct PostgreSQL credentials from the worker host to both the workload DB and an independent `runnerDatabase` ledger, executing 4+ SQL round trips per step. `Bifrost.Server` separates the two execution models cleanly:

1. **`IStepExecutor` (Stateless Zero-DB Handler Protocol — paved default):** Workers hold **zero database credentials**, carry W3C `traceparent`/`baggage` end to end, and connect via either of two wire bindings sharing one TypeSpec schema (`S3`):
   - **Universal Half-Duplex-Safe Push (`POST /bifrost/v1/steps:execute`, HTTP/2 + NDJSON response stream):** Runs everywhere (Kubernetes, Cloud Run, buffered L7 proxies, AWS Lambda Response Streaming). Streams `heartbeat` frames (defeating 60–100 s proxy idle timeouts during deep-reasoning calls and feeding batched server lease renewal), `memo` frames (`R5`), zero-WAL ephemeral `progress` frames (fanned out live to attached `Bifrost.Client` SSE/NDJSON subscribers), CPU-releasing **`yield` frames** (`DurableHandlerYield(RecheckAt, Reason)`, releasing the worker slot and allocator lease while awaiting slow external batch jobs), or a terminal `completed` frame (carrying `TResult`, optional `WorkflowInferenceEvidence` provenance digests from `DurableOutcomeWriter.cs:265-294`, and speculative `PrecomputedContinuation`). Server-initiated cancellation sends HTTP/2 `RST_STREAM (CANCEL)`, tripping `HttpContext.RequestAborted` immediately.
   - **High-Throughput Persistent Full-Duplex Reverse Stream (`CONNECT /bifrost/v1/worker-stream` over HTTP/2 or Unix Domain Socket):** Long-lived workers dial outbound to `Bifrost.Server` (traversing NAT/firewalls with zero worker ingress ports), advertise **dual slot-count and byte-window credits** (preventing OOM head-of-line bursts from large `StateEnvelope`s), multiplex in-band `effect-permit` RPCs and targeted `{ "kind": "cancel", "invocationId": ... }` frames without resetting the shared transport, and achieve **`< 0.1 ms`** hop latency over `unix:///var/run/bifrost/server.sock` in Kubernetes/Aspire sidecar pods.
2. **`AttemptSupervisor` + `TrustedWorkerRunner` (Detached Async Process Runner):** Scoped strictly to routes declaring `ExternalWork` (detached GPU jobs or OS processes outliving HTTP lifecycles).

### Smaller points

- **Stored-procedure seam for shared-database atomic admission (`B5`).** Expose `bifrost_allocation.admit_remote_v1(...)` for caller-owned `NpgsqlTransaction` admission of both jobs and workflow starts. Application services call the versioned PL/pgSQL contract rather than raw `intent` / `workflow_pending` DML, allowing `Bifrost.Server` migrations (`D4`, `D5`, `W6`) to roll forward independently of application client NuGet versions.
- **Mark collision (`S5`).** Restate's internal log crate is `restate-bifrost` and Maxim AI ships an Apache-2.0 `bifrost` gateway; trademark clearance (#396 §4) remains a mandatory `G2` gate.

---

## Part 1B: Five-Dimension Optimization Architecture to Compete with Restate

DBOS (`2,474 steps/s`) proves PostgreSQL is not the source of Bifrost's `68 steps/s` supervised bottleneck, **but DBOS is only the baseline control**. Restate 1.8.1 sets a higher bar across five axes: pipelined multi-step throughput (`11,249 steps/s`), low-rate p50 latency (`5.7 ms`), compact writes (`805 B/job`), Virtual Object per-key state reads, and single-SDK invocation ergonomics. Below is the substrate engineering that closes or beats each axis on PostgreSQL.

### Dimension 1: Single-RTT workflow commit fusion and Batched Continuation Handoff

```mermaid
sequenceDiagram
    autonumber
    participant H as Handler Pod / UDS Stream
    participant SE as Bifrost Server IStepExecutor
    participant CB as Adaptive CompletionBatch (0-1.5ms, B<=128)
    participant PG as PostgreSQL 16/17/18 (1 RTT + 1 WAL fsync)

    H-->>SE: Step k Completed NDJSON frame (TResult + ExpectedRunRev + B1 Continuation)
    SE->>CB: Enqueue(LeaseToken, TResult, ExpectedRunRev, NextState, NextIntent) [caller WaitAsync(ct)]
    Note over CB: Seal in 0ms if inFlight<=1; else coalesce up to B=128<br/>over <=1.5ms BEFORE connection checkout; sort (Tenant, Scope)
    CB->>PG: Single-RTT CTE: (1) complete valid leases & outcomes unconditionally (HOT intent update)<br/>(2) CAS update workflow_run_cursor WHERE revision = ExpectedRunRev<br/>(3) direct-insert successor intents as leased (fast_claim=true, skipping workflow_pending)<br/>(4) flag any CAS-mismatched rows ContinuationDeferred + COMMIT (1 fsync!)
    PG-->>CB: Applied receipts, K new LeaseTokens + any ContinuationDeferred IDs
    CB-->>SE: Direct in-memory lease handoff (0ms LISTEN/NOTIFY hop); B2 fallback only on deferred rows
    SE-->>H: Push Step k+1 immediately over warm HTTP/2 or UDS worker-stream
```

**Why this design point could reach `6,000+ steps/s` on a 2-vCPU PostgreSQL store (an estimate; `G1` gates at `2,500`):**

1. **Zero internal Wolverine outbox/queue/inbox churn (`W3`):** Eliminates 4–5 commits and ~35 SQL statements per step from writing `DurableOutcomeMessage` and `DurableAdmissionMessage` rows and running duplicate `Ignored` `DurableOutcomeHandler` transactions.
2. **Single-RTT atomic CTE with speculative-continuation decoupling (`W3`):** Unlike sequential multi-statement batching (4 RTTs inside an open transaction) or Marten's `SaveChangesAsync()` (which aborts the entire 128-row transaction if a single document hits `ConcurrencyException`), executing `completed_outcomes → matched_cursors → next_leases` as **one `unnest`-driven CTE pipeline** holds row locks for a single network round trip, commits every valid step outcome unconditionally (never wasting completed LLM/tool work), and isolates rare cursor CAS mismatches without `SplitRetry` storms.
3. **Zero-queue Continuation Handoff (`fast_claim = true`, `W3`):** Whenever step $k$ finishes and step $k+1$'s target pool/tenant/key has open capacity, the CTE inserts step $k+1$'s `intent` **already leased**, bypassing `INSERT INTO workflow_pending`, `seed_workflow_turn`, `grant_workflow_batch`, `DELETE FROM workflow_pending`, and `retire_workflow_turn`. Only capacity-throttled overflow intents spill into `workflow_pending` (guarded by the new `workflow_pending_deadline` partial key index).
4. **Cross-run group commit (`0.01–0.05` commits/step):** Amortizes `XLogFlush`, Npgsql framing, and page locks across up to 128 concurrent runs, matching `PostgresWorkDispatcher`'s `0.0319` commits/job efficiency.

Rows after the first two are estimates, not measurements; the gates in the recommendation set are what each feature must show.

| Execution Stage                                              | Commits / Step | SQL Stmts / Step | WAL / Step |  Store CPU / Step |    2-vCPU Store Throughput (2,048 3-step runs) |
| ------------------------------------------------------------ | -------------: | ---------------: | ------------------: | ----------------: | ---------------------------------------------: |
| Supervised baseline (#459 workflow workload)                 |           36.1 |              225 |             28.6 KB |           16.0 ms |                     **68 steps/s** (23 runs/s) |
| PR #415 test harness, two-step runs, other host (`v4.1.0-rc.1`) |            7.0 |               57 |             15.7 KB | 3.6 ms statement time |                  **~507 steps/s** (254 runs/s) |
| `+ W5` (supervisor-free path) & `+ W2` (`NoResetOnClose`)    |            7.0 |              ~26 |              ~13 KB |           ~2.3 ms |                  **~800 steps/s** (265 runs/s) |
| `+ W3` part 1 (Co-located single-flight CTE fusion, unbatched) |            1.0 |               ~6 |             ~6.0 KB |          ~0.50 ms |   **~2,800 steps/s** (930 runs/s — beats DBOS) |
| `+ W3` part 2 (Single-RTT Batched Handoff, $B \le 128$) + `W6` HOT cursor | **0.015–0.05** |   **~0.02–0.08** |        **< 2.8 KB** | **~0.24–0.32 ms** | **6,000–9,000+ steps/s** (2,000–3,000+ runs/s) |

### Dimension 2: Sub-5 ms low-rate latency and $G/G/c$ tail-latency bounds

End-to-end step transition latency decomposes into four additive components:

$$L_{\text{step}} = L_{\text{coalesce}} + L_{\text{SQL+fsync}} + L_{\text{wire}} + L_{\text{handler}}$$

Under high arrival rate $\lambda$, queueing delay before a batch commit follows Kingman's $G/G/c$ heavy-traffic approximation:

$$\mathbb{E}[W_q] \approx \left(\frac{c_a^2 + c_s^2}{2}\right)\left(\frac{\rho^{\sqrt{2(c+1)}-1}}{c(1-\rho)}\right)\mathbb{E}[S]$$

where $\rho = \lambda / (c \mu)$ is store utilization and $c_s^2 = \operatorname{Var}(S)/\mathbb{E}[S]^2$ is service-time squared coefficient of variation. This explains both why Bifrost `Relaxed` (`p99 66.5 ms`) crushes Restate (`p99 408.8 ms`) at `4,000/s` (Migration 24's `enable_seqscan = off` index-pinned plans + 128-row batching keep $\rho < 0.35$ and $c_s^2 \ll 1$) *and* why `Fifo` collapsed at `4,000/s` (`B \approx 2` drove $\rho > 1$ on `fdatasync`). Four mechanisms optimize both ends of the load curve simultaneously:

1. **0-Hop Synchronous Ingress Lease (`W4` candidate, $L_{\text{coalesce}} = 0$ at low rate):** On `Bifrost.Server` and co-located hosts, `StartAndClaimAsync` / `AdmitAndClaimAsync` commits the initial `intent` **already leased** (`1 fsync` $\approx 0.8\text{–}1.2\text{ ms}$) and pushes it down a warm worker stream ($L_{\text{wire}} < 0.1\text{ ms}$ UDS / $\approx 0.3\text{ ms}$ HTTP/2 loopback). Because `W3` seals immediately ($L_{\text{coalesce}} = 0\text{ ms}$) whenever `inFlight <= 1`, the wake hop disappears for co-located starts. The #459 harness's own pacing (5 ms producer tick) stays in every engine's figure, so the measured gate is `p50 ≤ 5.7 ms`.
2. **In-Transaction `pg_notify` for Shared-DB Callers (`B5`):** `admit_remote_v1` sends `pg_notify('bifrost_pool_wake', pool)` inside the caller's transaction, as `PostgresWakeNotifier.NotifyInTransactionAsync` already does for admission, instead of a post-commit `ScheduleNotify`.
3. **Continuous `shortProbeEpoch` Parking (`D2`):** Keeping `shortProbeEpoch` active in `RunAsync` (`PostgresWorkDispatcher.cs:1017,1088`) stops starved shards from issuing empty `ExecuteGrantAsync` commits that steal CPU and WAL bandwidth from active shards.
4. **Arrival-Aware Coalescing & Dual-Session Pipelining (`D1`):** Bounding `ShouldCoalesceMore` (`PostgresWorkDispatcher.cs:529`) to `≤ 1.5 ms` during active arrivals raises effective `Fifo` batch size $B$ from `2–3` to `24–64` at `4,000/s`, dropping $\rho$ well below `0.4` (`p99 < 60 ms`).

### Dimension 3: WAL and document compaction (closing the write-volume gap)

Migrations 22 (`UUIDv7` + virtual `work_history`, `−41%` WAL) and 23 (virtual `attempt_event` journal, `−22%` WAL) established Bifrost's core storage principle: **virtualize happy-path audit tables onto `intent` and materialize physical rows only when an item leaves the happy path**. Extending this principle closes most of the remaining gap to Restate (`805 B/job`):

1. **Allocator Job & Step WAL (`2,646 B` → `≤ 1,700 B/job`, target `~1,050 B`, `D5`):**
   - *Why `intent` updates are non-HOT today—and why naive `min_open_work_id` watermarks fail:* `UPDATE bifrost_allocation.intent SET outcome_kind = 1 ...` mutates `outcome_kind`, which appears in the `WHERE ... outcome_kind IS NULL` predicate of `intent_open_pool` and `intent_open_fairness` (`AllocatorContext.cs:160-166`). In PostgreSQL (`HeapSatisfiesHOTAndKeyUpdate`), modifying *any* column referenced in *any* index expression or predicate disqualifies the update from Heap-Only Tuple (HOT) chaining, forcing **5 B-tree leaf inserts** into the retained indexes (`intent_pkey`, `intent_retained_pool_search`, `intent_retained_scope_search`, `intent_tenant_pool_scope_operation_key_key`, `intent_tenant_work_id_key`; `postgres-dispatch-write-volume.md:58`). Yet simply replacing those two partial indexes with a per-shard `min_open_work_id` watermark breaks on two production cases: (a) every `work_id` index on `intent` is prefixed by `tenant`, so pool-wide supervision/scaling readers cannot range-scan across 500 tenants, and (b) one 30-minute reasoning turn, `DurableHandlerYield(RecheckAt: +6h)`, or `ReviewRequired` pause pins `min_open_work_id` behind millions of completed rows.
   - *Two-tier active-set tracker (the fallback if `D5`'s plain open-work table misses its gate; `D5` starts with a table written at grant and deleted at completion):*
     1. **Shard & tenant counters + rolling 5-second fast horizon (`99%+` of fast steps):** `pool_shard`, `pool_shard_key`, and a compact `pool_tenant_active(pool, tenant, active_count)` table answer `grant_workflow_batch` capacity checks and `DurableTenantCounts` in `O(1)`. Fast-claimed items completing within $\Delta t = 5\text{ s}$ pay **0 extra table writes**.
     2. **Compact `open_work` side-table + automatic straggler promotion:** Queued grants, `Yield` / `ReviewRequired` transitions, and any fast-claimed lease still open when the lease-supervision tick advances the rolling horizon (`now() - 5s`) are upserted into `bifrost_allocation.open_work(pool, work_id, tenant, fairness_key, lease_expires_at, PRIMARY KEY (pool, work_id))` (`fillfactor = 50`, secondary index `(pool, lease_expires_at)`). Because a PostgreSQL `DELETE` writes **zero B-tree index WAL records** (only a ~54 B heap `xmax` mark reclaimed by page pruning and PG14+ bottom-up `LP_DEAD` index deletion), `open_work` stays tiny (`O(|open|)` rows regardless of 31-day `intent` retention or 6-hour agent stragglers), while `intent` completions become **100% same-page HOT updates with 0 B-tree writes** (`n_tup_hot_upd / n_tup_upd >= 0.95`).
   - *Virtual `revision = 1` `outcome` rows:* Inline first-attempt completion metadata (`completed_at`, 32-byte `bytea` `result_digest` replacing 64-byte hex) on the HOT-updated `intent` tuple, synthesize `revision = 1` in `read_outcome` / `ObserveVisitSql`, and invoke `materialize_virtual_outcome_v1` before any `revision > 1` outcome, operator decision, or physical `attempt_event` insert (`attempt_event_outcome` FK, `AllocatorContext.cs:91-93`).
2. **Workflow Run & Visit Compaction (`28.6 KB` → `≤ 2.8 KB/step`, `W6`):**
   - Write `ActivationManifest` and `InitialState` once per activation instead of on every step, and eliminate the 3× `WorkflowVisitDocument` JSONB lifecycle rewrite on Continuation Handoff. A separate HOT-updated `workflow_run_cursor` table (`fillfactor = 70`, no mutable-column indexes) is the next step only if the gate is missed.

### Dimension 4: Keyed state locality, Virtual-Object parity+, and fairness acceleration

Restate Virtual Objects co-locate per-key K/V state with a fixed partition processor in RocksDB. 4.2.0 ships resident key turns (`D4`), strict-pool speedups (`D3`) and a `Query` over committed state (`B1`); item 1 below (old `B9`) is [deferred](#deferred-past-420):

1. **Consistent-Hashed Affinity + SQL-CAS-Fenced `Bifrost.Caching.Fusion` Cache + Lock-Free `Query` (`B9`):**
   - `Bifrost.Server` routes `(Tenant, Scope / FairnessKey)` via Rendezvous / Jump Consistent Hashing to an owning stateless server replica and warm worker stream.
   - The owning replica holds hot `workflow_run_cursor` and `IDurableAgentSessionStore` (`DurableAgentSessions.cs:157`) entries in `Bifrost.Caching.Fusion` L1 memory (`FailSafe = false` on mutable cursors so transient DB errors never serve stale revisions; L1+L2 Redis enabled on immutable `StateDigest` payloads).
   - **Lock-free concurrent snapshot reads (`Query`):** In Restate Virtual Objects, shared handlers read local state, while exclusive handlers serialize per key. In `Bifrost.Server`, `GET /bifrost/v1/scopes/{scope}/state` serves the latest committed `U-7` immutable snapshot from L1 cache in **`< 0.1 ms` in-server (`< 0.5 ms` RPC)** with **zero turn-lock wait**, even while a 60-second exclusive `AIAgent` turn holds the key's write lease—and `SignalWithStart` atomically starts or signals the keyed run in one RTT.
   - **Zero-split-brain scale-out:** During HPA rollouts or network partitions, every write enforces `UPDATE workflow_run_cursor ... WHERE id = $1 AND revision = $2` in PostgreSQL; a stale replica fails CAS, evicts its L1 entry, and re-routes without blocking peer runs in the batch (`W3`).
2. **Sticky Key Turns (`D4`) & Multi-Tenant `strict4` Group Commit (`D3`):**
   - Hysteresis turn retention removes hot-loop `workflow_key_turn` delete/re-seed advisory lock churn (`KeyedRelaxed` `7,362` → `≥ 10,500 jobs/s`, **`> 4.5×` Restate `keyed-rules`**).
   - Cross-tenant handoff batching coalesces dozens of `PerTenant = 4` / `FairnessKey = 4` lanes into a single WAL `fsync` (`≥ 8,000 jobs/s`).

### Dimension 5: Deadlock-free streaming protocol, governed AI agents, and zero-replay DX

1. **Dual-Mode Transport with Live Token Streaming, Slot-Releasing `yield`, & Cooperative Cancel (`S3`, `B1`):** Half-duplex-safe HTTP/2 + NDJSON push (`steps:execute` + sideband `effects:authorize`) for FaaS/Lambda and zero-codegen curl debugging, paired with persistent full-duplex HTTP/2 & UDS reverse streams (`worker-stream`) for `< 0.1 ms` sidecars, dual slot + byte-window backpressure, instant `RST_STREAM` / `cancel` frame cancellation, `yield` slot release on external waits, and zero-WAL `progress` token streaming.
2. **Governed Agentic & Ontology Guarantees Competitors Lack (`B2`, `U-2`, `U-3`, `U-5`):** Combines unified streaming + memoized `JobAttemptContext.RunAsync<T>` (`AIAgent` turns survive mid-tool crashes with zero re-billed LLM tokens), pre-authorized external effect `ReviewRequired` quarantine, cryptographic `WorkflowInferenceEvidence` provenance, per-call MCP `2026-07-28` schema-rug-pull verification (`McpToolSource.ForScopedPeer`), and compile-time CDCL action-calculus contract proofs (`ActionContractProof.cs`).
3. **Zero-Replay Snapshot Time Travel & Upcasting (`S2`, `B4`):** `restart --from-step <node>` and `resume --deployment` (with `IWorkflowStateUpcaster`) restore saved `U-7` state values directly—never re-running historical code or hitting `RT0016` journal mismatches.

### Capacity physics, PostgreSQL 16/17/18 trajectory, and 24/7 MVCC hygiene

Short drain benchmarks run against freshly `VACUUM ANALYZE`d tables (`2026-12-06-postgres-14k-dispatch-replay.md:29`); a SOTA durable engine must hold flat tail latency 24/7 without MVCC heap bloat, post-checkpoint full-page-write (`FPW`) cliffs, or index page-split drift:

1. **2-vCPU resource closure & vertical headroom:** At `8,000 steps/s` with mean batch size `B = 64` (`1.5 ms` cap when `inFlight >= 16`):
   - *WAL sync rate:* $8{,}000 / 64 = 125\text{ fsync/s}$ (`< 8%` of a single datacenter NVMe `fdatasync` budget of `1,500–2,500 syncs/s`). Keep PostgreSQL `commit_delay = 0` so single-flight `G1-L` commits pay zero artificial sleep while `W3` governs cross-run group commit.
   - *Sequential WAL bandwidth & FPW damping:* $8{,}000 \times 2.8\text{ KB} = 22.4\text{ MB/s}$ (`< 1%` of Gen4 NVMe bandwidth). Setting `wal_compression = zstd`, `checkpoint_timeout = 15min`, `checkpoint_completion_target = 0.9`, and `max_wal_size = 16GB` cuts post-checkpoint `full_page_writes = on` spikes by 60–75%.
   - *Store CPU & PG 17/18 tailwinds:* $8{,}000 \times 0.25\text{ ms} = 2.0\text{ vCPU-s/s}$ saturates the 2-vCPU benchmark pin cleanly and scales to **`25,000–45,000+ steps/s`** on 8–16 vCPU primaries. PostgreSQL 17 and 18 may add headroom (WAL and SLRU contention work, asynchronous I/O), but no #459 run has measured it.
2. **24/7 MVCC & opportunistic HOT pruning profile (`B8`):**
   - `fillfactor = 70` on `bifrost_allocation.intent` (Migration 22) and `workflow_run_cursor` (`W6`), plus `fillfactor = 50` on `open_work` (`D5`), enables **single-page opportunistic HOT pruning inside shared buffers during ordinary reads/updates**, reclaiming intermediate tuple versions before autovacuum even wakes.
   - (Deferred past 4.2.0.) Bake explicit table storage parameters into `Bifrost.Schema` migrations for hot tables (`intent`, `open_work`, `workflow_pending`, `workflow_run_cursor`): `autovacuum_vacuum_scale_factor = 0.01`, `autovacuum_analyze_scale_factor = 0.005`, `autovacuum_vacuum_cost_limit = 2000`.
   - (Deferred past 4.2.0.) Support optional time-range partitioning (`PARTITION BY RANGE (admitted_at)`) on `intent`, `outcome`, and `attempt_step_memo` for high-retention installations (`> 10M` completed items/day), turning 31-day retention pruning into an `O(1)` metadata `DROP PARTITION` with zero `DELETE` WAL amplification.

### Formal safety invariants and deterministic chaos verification matrix (`I-1` to `I-5`)

Every optimization above preserves five mechanical invariants. Each feature proves the ones it touches with commit-point kill tests (deterministic SQL cut points via `ITransactionObserver`), and `B8` adds kill, zombie-callback and failover tests against the server:

| Invariant                                                    | Formal Guarantee                                             | Enforcement mechanism and proof                              |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| **I-1. Single-writer lease & zombie fencing**                | No expired or superseded attempt $A_1$ can mutate `intent`, `outcome`, `attempt_step_memo`, `bifrost_effects`, or `workflow_run_cursor` after $A_2$ is granted or generation $G$ advances. | Signed `LeaseToken` verified against `(tenant, work_id, lease_id, generation)` in SQL on every remote memo, effect, and outcome write (`B2`, `B6`); `B8` mid-stream worker kill + delayed zombie callback test. |
| **I-2. Linearizable cursor transition**                      | No `Bifrost.Server` replica or host can overwrite a newer run revision or fork duplicate successor intents. | The per-run history lock today, or a revision compare-and-swap if `W3` adopts one, plus unique `(tenant, invocation_id)` and `(tenant, pool, scope, operation_key)` constraints; dual-replica fault test (`B8`). |
| **I-3. Deadlock-free ordered locking across savepoints & batches** | No interleaving of concurrent recorders, multi-run `W3` continuation batches, `KeyedRelaxed` cross-shard steals, and lazy turn sweeps can form a lock-wait cycle. | Lexicographic `(Tenant, Scope)` batch lock ordering (`W3`) + the transaction-tagged, savepoint-safe `bifrost.turn_lock_high` from Migrations 25–26 (kept by `W2`, `D4`); property-based interleaved concurrency suite extending `#412`. |
| **I-4. Ambiguous external side-effect quarantine**           | Any pre-permitted non-idempotent external effect whose worker crashes or disconnects before `effects:observe` transitions deterministically to `ReviewRequired`—never silently re-executing. | Synchronous `effects:authorize` / `worker-stream` permit commit prior to external I/O (`R5`, `S3`, `B2`); commit-point kill tests between permit grant and observation (`B2`, `B8`). |
| **I-5. Speculative-continuation decoupling**                 | A concurrent buffered signal, operator pause, or fork-join arrival that invalidates a handler's speculative `B1` `ExpectedRunRevision` never discards, orphans, or re-executes a valid step's `TResult`. | `W3` single-RTT CTE commits valid lease `Outcome` + `TResult` unconditionally and flags only the cursor transition `ContinuationDeferred` for `B2` evaluation against the fresh cursor revision; interleaved signal-vs-completion race test. |

---

## Part 2: The counterfactual, a vertically integrated Bifrost

This section specifies the strongest version of the alternative so the architectural trade-off is evaluated against steel, not straw. It is not a build proposal.

### What Restate actually integrates

From Restate's [architecture reference](https://docs.restate.dev/references/architecture) and engineering posts:

- **A replicated, segmented log (`restate-bifrost`)** is the primary durability layer. Each partition has one active sequencer; a write commits when a flexible quorum of loglet replicas acknowledges the append. Reconfiguration seals the active segment and opens a new one without data copy.
- **Partition processors** tail the log. The leader drives handler invocations over bidirectional streams and materializes partition state in a local RocksDB instance (a derived cache rebuildable from the log plus snapshots).
- **Snapshots** of RocksDB partitions flush to an S3-compatible object store, which is mandatory for log trimming and multi-node deployments ([server docs](https://docs.restate.dev/server/)).
- **A Raft metadata store** manages cluster configuration, partition placement, epochs, and segment descriptors.
- **Epoch fencing & co-located state.** Promoted processors append an epoch-bump record fencing stale leaders, and every Virtual Object key hashes to a fixed partition owning its state, timers, and mailbox.

The structural appeal: sitting the state machine next to the log sequencer lets one quorum append commit an action, its K/V mutation, and its outbound cross-partition messages with no SQL round trip and no outbox.

### A Bifrost-shaped integrated store

```mermaid
flowchart LR
    app["Application<br/>Bifrost.Client, idempotency key"]
    subgraph cluster["Bifrost Engine cluster (StatefulSet, 3+ nodes)"]
        ingress["Ingress and admin API"]
        subgraph part["Partition p (one leader, followers)"]
            proc["Partition processor<br/>coordinator + allocator state machine"]
            kv[("Local state<br/>Tsavorite or RocksDB")]
        end
        log[("Segmented log<br/>quorum append per record")]
        meta["Metadata quorum<br/>(Raft)"]
    end
    obj[("Object store<br/>snapshots")]
    h["Handlers<br/>.NET, TS, Lambda"]
    app --> ingress --> log
    log --> proc --> kv
    proc -->|"step request"| h
    h -->|"new state + routing"| log
    kv -.->|"periodic snapshot"| obj
    meta -.-> log
    proc -.->|"optional CDC projection"| pg[("PostgreSQL<br/>read model for Inspector and SQL")]
```

| Today (4.1.0 over PostgreSQL)                                | Integrated store counterfactual                              |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| Allocator `intent`, `open_work`, virtual/physical `outcome` (`bifrost_allocation`) | Log records applied by the partition processor; lease token becomes `(epoch, lsn)`. |
| `workflow_run_cursor` + Marten workflow documents + `PostgresWorkflowBlobStore` | Partition-local Tsavorite/RocksDB K/V entries + object-store blob offload |
| Intra-tx CTE fusion (`W3`) + Wolverine outbox for external/split-role emissions | Log append is the outbox; cross-partition shuffler with sequence-number dedup |
| Generation fencing, pinned `WorkflowActivationDocument`s     | Unchanged semantically; generations become log records guarded by processor epochs |
| Global pool, tenant, dependency-quota, and key limits (`KeyedRelaxed`) | Processor-local counters; **pool/tenant/dependency quotas spanning partitions become approximate or require a central token coordinator** |
| `LISTEN/NOTIFY` & `Bifrost.Durable.Redis` wakes              | Eliminated; processors tail their local log                  |
| Receipts, retention, time-partition `DROP PARTITION`         | Log segment trimming gated on object-store RocksDB/Tsavorite checkpoints |
| Same-transaction business SQL admission (`admit_remote_v1`)  | **Impossible.** Requires caller-side application outbox + ingress idempotency keys |
| `Bifrost.Schema` migrations, `Bifrost.Schema.Tool`           | Binary on-disk log/checkpoint format versioning across rolling quorum upgrades |
| `Bifrost.Inspector` + ad-hoc SQL joins                       | Custom admin query engine or async CDC sink into PostgreSQL (`F3`) |

In `.NET`, where no battle-tested open-source distributed segmented log exists, building this requires assembling `DotNext.Net.Cluster` (Raft), Microsoft Research's `Tsavorite` (managed hybrid log/K/V) or native `RocksDB`, an S3 snapshot/trim coordinator, and a Jepsen-verified reconfiguration protocol—staged as **F1** (single-node disk WAL + Tsavorite), **F2** (replicated multi-node quorum), or **F3** (F2 + async CDC projection to PostgreSQL).

## Part 3: Side by side

Rows that cite deferred items (`B9` affinity, the payload codec, the blob store, Unix-socket sidecars) describe direction, not 4.2.0 scope.

### Invariants

| Invariant                                                    | Bifrost Server over PostgreSQL (#397 + R1–R6 + Part 1B)      | Integrated store                                             |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| **U-1** single durable runtime (`Bifrost.Durable` on PostgreSQL, Marten, Wolverine) | **Holds.** Narrowed ADR (`S1`) covers `ServiceCompiler.CompileJson`, remote `IContinuationBindings`, and co-located single-RTT CTE fusion behind the single `DurableCoordinator`. | **Breaks.** Requires rewriting U-1 and either retiring PostgreSQL (5.0 break + data migration) or maintaining two durable runtimes. |
| **U-2** ontology analyzer-only & self-contained              | Unaffected; action-calculus proofs continue validating `WorkflowActionReference` at compile/registration time. | Unaffected                                                   |
| **U-3** MCP tracks `2026-07-28` spec                         | Unaffected; `Bifrost.Agents.Mcp` per-call schema pinning runs unmodified inside Handler SDK workers. | Unaffected                                                   |
| **U-4** concrete domain nomenclature in DSL                  | Unaffected; wire types live in `Bifrost.Platform.Contracts`, not `src/Bifrost/{Builders,Abstractions,Definitions}`. | Unaffected in DSL; leaks partition/epoch/segment concepts into ops surfaces. |
| **U-5** three-tiered validation & `AgwfCatalog.tsp` IDs      | Reuses `ServiceCompiler` `AGWF*` checks on `CompileJson` registration (`R1`) and adds `AGWF*` duplicate-literal `stepKey` analyzer (`B2`). | Same                                                         |
| **U-6** sealed-by-default                                    | Unaffected                                                   | Unaffected                                                   |
| **U-7** immutable record state                               | **Load-bearing multiplier:** enables 64 MB SHA-256 digest LRU caching, zero-knowledge `IWorkflowPayloadCodec` AEAD encryption, `IWorkflowStateUpcaster` migration, `IWorkflowBlobStore` deduplication (`R4`), lock-free `< 0.5 ms` `Query` reads (`B9`), and zero-replay `restart --from-step` (`S6`). | Load-bearing: each log entry records a functional state transition. |
| **U-8** polyglot `ClrType` / `SymbolKey` identity            | Unaffected; enables `.NET` and TypeScript services to share ontology and workflow contracts cleanly. | Unaffected                                                   |
| **U-9** *(API convention; `#433`–`#436`)*                    | Preserves `Microsoft.Extensions` hosting (`AddBifrostServer`, `Action<TOptions>`) and existing `JobAttemptContext.RunAsync<T>` / `IAttemptStepMemoizer`. | Large new cluster-quorum, nodeset, snapshot, and format-migration operator surface. |

### Operational burden

| Concern                                      | PostgreSQL + Stateless `Bifrost.Server`                      | Integrated store                                             |
| -------------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| Stateful infrastructure operated by customer | One PostgreSQL cluster (typically already managed on RDS, Cloud SQL, Azure Flexible Server, AlloyDB, or Aurora) | 3+ stateful log/processor nodes with local NVMe PVs, a Raft metadata quorum, and an S3-consistent object store |
| Backup, RPO, and disaster recovery           | Continuous WAL archiving + cloud-managed **zero-RPO PITR** covering `workflow_run_cursor` and `PostgresWorkflowBlobStore` atomically (`B8`) | Custom snapshot + manual multi-node restore; Restate documents expected post-snapshot data loss on multi-node restore ([data backup](https://docs.restate.dev/operate/data-backup)) |
| Compute autoscaling                          | `Bifrost.Server` pods are **100% stateless**: Kubernetes HPA scales 2 → 50 replicas in seconds; Rendezvous hashing (`B9`) rebalances key affinity online with **no fixed partition cap** | Stateful nodesets cannot use HPA; partition count (default 24) is frozen at cluster creation ([clusters](https://docs.restate.dev/server/clusters)) |
| Global dependency & tenant rate quotas       | Exact, database-time token buckets (`WorkflowDependencyBucket`) and pool/tenant caps shared cleanly across all replicas | Cross-partition quotas require distributed token leasing or degrade to per-partition approximations |
| Rolling upgrades                             | Additive SQL migrations + `admit_remote_v1` stored-procedure decoupling (`B5`) | Stateful quorum rolling restarts + binary log/checkpoint format compatibility gates |
| Engineering surface we own                   | Set-based SQL/PLpgSQL CTEs, streaming `IStepExecutor`, and thin SDKs | Consensus, log replication, RocksDB/Tsavorite compaction, S3 snapshot trimming, and split-brain Jepsen verification |

### Failure semantics

| Failure / Event                                              | PostgreSQL + Stateless `Bifrost.Server`                      | Integrated store                                             |
| ------------------------------------------------------------ | ------------------------------------------------------------ | ------------------------------------------------------------ |
| Durability commit point                                      | `COMMIT` (`synchronous_commit = on`), amortized across up to 128 runs via `W3` | Flexible-quorum log append across $2N-1$ nodes               |
| Primary / leader node crash                                  | Zero data loss with synchronous standby; fenced `LeaseToken`s and `(Generation, Revision)` SQL CAS re-drive in-flight steps without split brain | Zero data loss while quorum survives; new processor epoch fences old leader |
| Server replica crash or HPA scale event                      | Stateless: active worker streams reconnect to surviving replicas; Rendezvous hash (`B9`) shifts affinity immediately; SQL CAS prevents stale writes | Triggers partition leadership election, log replay, or manual partition reassignment |
| Worker crash mid-step (e.g., tool call 4 of 5 in an `AIAgent` turn) | Missed `heartbeat` or stream close expires lease; healthy worker receives pre-hydrated `MemoSnapshot` inline (`0` read RPCs, `0` re-billed LLM turns); unconfirmed Tier-2 external permits enter `ReviewRequired` (`I-4`) | Replays handler from journal index 0; unconfirmed non-idempotent external calls retry blindly unless deduplicated externally |
| Concurrent signal arrives while step $k$ is completing       | `W3` single-RTT CTE commits step $k$'s `TResult` unconditionally and flags cursor `ContinuationDeferred` (`I-5`); `B2` evaluates continuation on updated revision with zero wasted work | Serialized per Virtual Object partition mailbox; blocks concurrent state mutations |
| Sensitive PHI/PII payload protection at rest                 | Client-side Zstd + AES-256-GCM `IWorkflowPayloadCodec` (`R4`, `B6`): PostgreSQL and `Bifrost.Server` hold ciphertext only | Requires equivalent client-side codec across log segments and RocksDB S3 snapshots |
| Business write + workflow start atomicity                    | **100% atomic** in caller's `NpgsqlTransaction` via `admit_remote_v1` (`B5`) | Not atomic; requires application outbox table + background relay |
| Bad deploy or operator corruption                            | Zero-RPO PostgreSQL PITR (`B8`) or zero-replay `restart --from-step` / `resume --deployment` with `IWorkflowStateUpcaster` (`B4`) | Snapshot restore (losing post-snapshot writes) or replay-constrained journal restart (`RT0016` risk if code changed) |

### Migration cost from 4.1.0

| Path                                              | Impact on a 4.1.0 adopter                                    | Engineering cost                                          |
| ------------------------------------------------- | ------------------------------------------------------------ | --------------------------------------------------------- |
| Embedded 4.1.x + Phase 1a/1b                      | **Zero authoring changes;** drop-in 10–100× workflow speedup, `< 5 ms` low-rate latency, and `~2–5×` lower WAL volume. | Phase 1a + 1b (`L` combined)                              |
| `Bifrost.Server` over PostgreSQL (Phase 3)        | Opt-in deployment topology pointing at the **same PostgreSQL schema**—existing runs, schedules, receipts, and PITR runbooks carry over intact. Adopters add `AddBifrostServer()` and the Handler SDK. | `L` (~2–3 months post-`G1`/`G2`)                          |
| Integrated store (`F1` single-node / `F2` quorum) | Breaks `U-1`, severs same-transaction admission and SQL visibility, and requires rewriting `Bifrost.Schema`, `Quartz` journals, `Inspector`, and HA tooling. | `XL` (`12–18+ months` + permanent storage-engine on-call) |

### Workload fit summary

| Workload                                                     | Winner                                  | Why                                                          |
| ------------------------------------------------------------ | --------------------------------------- | ------------------------------------------------------------ |
| Agentic AI workflows (`AIAgent`, MCP tools, ms to multi-hour steps) | **PostgreSQL** (`W3`, `R5`, `R6`, `B2`) | Unified live token streaming + sub-step memoization, `yield` slot release, `ReviewRequired` external-effect quarantine, and `WorkflowInferenceEvidence` provenance with zero `RT0016` replay traps. |
| Services storing domain data in PostgreSQL                   | **PostgreSQL** (`B5`)                   | Atomic same-transaction admission (`admit_remote_v1`) and direct SQL audit joins. |
| Regulated / HIPAA / financial workloads                      | **PostgreSQL** (`B6`, `B8`)             | Zero-knowledge `IWorkflowPayloadCodec` AEAD encryption + continuous cloud PITR + compile-time action-calculus proofs. |
| High-throughput fair job dispatch (`10k–15k+` jobs/s)        | **PostgreSQL** (`D4`, `D5`)             | Measured `12,576 jobs/s` (`Relaxed`) and projected `≥ 10,500 jobs/s` (`KeyedRelaxed`) on 2 store vCPUs at `≤ 1,050 B` physical WAL/job. |
| Keyed stateful entities / conversational agent sessions (Virtual Objects) | **PostgreSQL** (`B9`, `D4`)             | SQL-CAS-fenced `Fusion` affinity cache serves `< 0.5 ms` lock-free concurrent `Query` snapshots even during active 60 s turns, with HPA autoscaling and no fixed 24-partition ceiling. |
| Polyglot microservices & serverless FaaS                     | **Tie** (`S3`, `B1`)                    | UDS sidecars (`< 0.1 ms`) and half-duplex-safe HTTP/2 NDJSON push + presigned `ObjectWorkflowBlobStore` match Restate DX over managed cloud Postgres. |
| Ultra-fine-grained durable actors `> 50,000` actions/s on one unsharded cluster | **Integrated**                          | Multi-leader partitioned log scales writes horizontally past a single PostgreSQL primary's WAL ceiling when tenant/service DB sharding is ruled out. |
| Multi-region active-active workflow writes                   | **Integrated**                          | Single-primary PostgreSQL writes are region-anchored.        |

## When to revisit

Reopen the integrated store counterfactual behind `S3`'s storage-neutral wire protocol only when an empirical tripwire fires:

1. **Single-primary NVMe ceiling:** After `W3` single-RTT CTE batching, `D5`/`W6` HOT WAL compaction, and PostgreSQL 17/18 upgrades, a production customer exceeds what one scaled primary commits (`~30,000–50,000+` batched steps/s on modern NVMe), and tenant or service database sharding is operationally unacceptable.
2. **Active-active multi-region writes:** A committed customer requires concurrent multi-region writes to the same workflow namespace.
3. **Managed cloud unit-economics floor:** Option E (managed multi-tenant cloud) is funded and pooled/sharded PostgreSQL storage economics fail to close against shared loglet packing.
4. **Sub-millisecond intra-step micro-journaling:** Workloads require hundreds of durable journal mutations per millisecond inside a single step beyond batched `AttemptStepMemo` streaming.

Because `S3` exposes only opaque `LeaseToken`s, `StateEnvelope` digests, and cursor tokens—zero PostgreSQL types—any future `F1`/`F2` engine swap beneath `Bifrost.Server` requires **zero handler code changes**.

## Open questions

All protocol defaults and owner sign-offs (supervisor-free in-process steps, the `G1` threshold, the server v1 scope, co-located vs. dedicated database guidance, and `S5` license/trademark clearance) are tracked in [Design decisions and owner sign-offs](#design-decisions-and-owner-sign-offs).

## Appendix A: Restate in depth

This appendix evaluates Restate 1.8.1 (hotfix 3, 2026-11-20) from primary documentation, changelogs, architecture references, and production post-mortems, and situates the tuned Bifrost stack alongside Restate 1.8.1, Temporal `.NET` 1.22, and DBOS.

### A1. What Restate does well

- **Unified service primitives:** Stateless Services, Virtual Objects (per-key serialized K/V state), Workflows, durable timers, awakeables, and durable promises behind `ctx.run` ([request lifecycle](https://docs.restate.dev/guides/request-lifecycle)).
- **Low single-action latency & pipelined streams:** `5.7 ms` p50 at `100/s` and `11,249 steps/s` on 3-step workflows in #459 via persistent HTTP/2 invocation streams over partition-local log appends ([anatomy](https://restate.dev/blog/the-anatomy-of-a-durable-execution-stack-from-first-principles/)).
- **Day-2 invocation controls (1.6+):** Operator `pause`, `resume` onto a new deployment, and `restart-as-new` from an earlier journal index ([1.6](https://restate.dev/blog/announcing-restate-1-6)).
- **AI SDK wrappers & virtual queues (1.7/1.8):** TypeScript/Python wrappers around Vercel AI SDK, OpenAI Agents, LangChain, and Pydantic AI ([AI docs](https://docs.restate.dev/ai/index)), plus hierarchical VQueue concurrency limits ([1.7](https://restate.dev/blog/announcing-restate-1-7)).
- **Immutable deployment pinning:** In-flight runs stay pinned to their starting deployment ([versioning](https://docs.restate.dev/services/versioning)).

**Adopted into Bifrost:** deployment pinning (`B3`), streamed step execution over HTTP/2 (`S3`/`B1`; persistent reverse streams deferred), typed `Awakeable` / `SignalWithStart` helpers, and `pause` / `resume --deployment` / `restart --from-step` (`S2`/`B4`)—upgraded to operate over `U-7` state snapshots so restarts and `IWorkflowStateUpcaster` migrations never require code-replay compatibility.

### A2. Programming-model friction: replay determinism and versioning

- **Positional replay fragility (`RT0016`):** Resumed handlers re-execute from line 1 and match journal entries by positional index. Reordering, adding, or conditionally skipping an SDK call triggers `RT0016` journal mismatch or silent state corruption ([versioning](https://docs.restate.dev/services/versioning), [Perun](https://perun.au/insights/restate-production/)).
- **Long-tail deployment retention & FaaS O(N²) replay amplification:** Old container revisions must stay live until all pinned workflows drain; on request/response targets (AWS Lambda, HTTP/1.1), every suspension terminates the invocation and every wake replays the full journal from entry 0 ([request lifecycle](https://docs.restate.dev/guides/request-lifecycle)), while `inactivity_timeout` is ignored (`RT0021`).
- **Sharp operational defaults:** 24-hour default journal/idempotency retention, 70-attempt retry-then-pause behavior ([configuration](https://docs.restate.dev/services/configuration)), and Virtual Object head-of-line blocking when keys are coarse or shared reads wait behind exclusive turns ([Perun](https://perun.au/insights/restate-production/)).

**Bifrost's structural advantage:** Bifrost eliminates positional code replay altogether—beating Restate (`RT0016`), Temporal (deterministic replay + 51,200-event `Continue-As-New` ceiling), and DBOS (`DBOSStepNondeterminismError`). Steps execute `TRequest → TResult`, pure `ContinuationPlanner` transitions produce immutable `U-7` state snapshots, and sub-step memoization (`JobAttemptContext.RunAsync<T>`) binds to explicit `AttemptStepKey(Tenant, EffectScope, StepKey)` verified by a `U-5` Roslyn analyzer and write-fenced in SQL by `LeaseToken`.

### A3. Operations: irreversible provisioning and stateful cluster management

From Restate's [cluster](https://docs.restate.dev/server/clusters), [snapshot](https://docs.restate.dev/server/snapshots), [Kubernetes](https://docs.restate.dev/server/deploy/kubernetes), and [memory](https://docs.restate.dev/server/memory) docs:

- **Frozen at cluster creation:** Partition count (default 24; expanding requires provisioning a new cluster and migrating traffic), cluster-wide feature flags, and node identities.
- **Stateful footprint:** $2N-1$ log nodes, $2n+1$ Raft metadata nodes, persistent NVMe volumes, and mandatory S3-consistent snapshot storage (with `TrimGapEncountered` permanent history loss if `replica-set-only` trimming catches a lagging node).
- **No Kubernetes HPA:** Stateful nodesets cannot autoscale dynamically; shrinking or rebalancing nodesets requires multi-step manual intervention.

**Bifrost's operational posture:** `Bifrost.Server` pods are **100% stateless** (HPA scales replicas in seconds; consistent-hashed affinity `B9` rebalances automatically with zero fixed partition count), delegating durability to standard cloud-managed HA PostgreSQL.

### A4. Release churn and storage-engine stabilization risk

Sixteen Restate server patches shipped in 15 weeks (1.7.3 on 2026-08-07 through 1.8.1-hotfix.3 on 2026-11-20, [changelog](https://docs.restate.dev/changelog/)), including partition-stalling one-way storage migrations, four rollback barriers, follower state-skip bugs after leader failover (1.7.13), RocksDB iterator regressions (1.7.9), `> 2^32` log-trim panics (1.8.1), and hard protocol v3 removal (`RT0020` in 1.8.0).

**Bifrost's mitigation:** PostgreSQL's battle-hardened WAL/MVCC engine absorbs storage durability risk; Bifrost decouples client upgrades via `admit_remote_v1` (`B5`) and mandates a multi-release protocol support window on `S3` Contracts.

### A5. Disaster recovery and RPO

Multi-node Restate backups "may need manual repair", automated multi-node restore tooling is "not yet available", writes after the latest S3 snapshot are lost, and duplicate node IDs during manual recovery risk `data-loss` or split brain ([data backup](https://docs.restate.dev/operate/data-backup)).

**Bifrost's advantage:** Continuous PostgreSQL WAL archiving + PITR—covering `workflow_run_cursor` and `PostgresWorkflowBlobStore` (`R4`) in the exact same WAL stream—provides **zero-RPO point-in-time recovery (`B8`)**, continuously rehearsed by `Bifrost.Recovery.Rehearsal`.

### A6. State-of-the-art capability matrix: Restate 1.8, Temporal `.NET` 1.22, DBOS, and Bifrost

| Capability                                    | Restate 1.8.1                                                | Temporal (`.NET` 1.22)                                       | DBOS (PostgreSQL)                                          | Bifrost 4.1 + Refined SOTA Server Plan                       |
| --------------------------------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ | ---------------------------------------------------------- | ------------------------------------------------------------ |
| Durability & replay model                     | Segmented log + RocksDB; positional `ctx.run` replay (`RT0016` hazard) | Multi-service cluster + DB/ES; deterministic history replay (51.2K event cap) | PostgreSQL step table; function re-entry positional replay | PostgreSQL (`U-7` state snapshots); **zero code replay**, zero history-length cap, `IWorkflowStateUpcaster` evolution |
| Compile-time & formal verification            | Interface types + runtime `RT0016`                           | Runtime workflow determinism throw                           | Decorator check                                            | **`AGWF*` / `AONT*` Roslyn analyzers + CDCL action-calculus contract & inverse proofs + `CompileJson` preflight** |
| Atomic start with business SQL writes         | Impossible (external log)                                    | Impossible (requires outbox)                                 | Yes (in-proc same-DB host only)                            | **Shipped & preserved across `Bifrost.Server` via `admit_remote_v1` (`B5`)** |
| Ambiguous external side-effect safety         | At-least-once retry                                          | At-least-once Activity retry                                 | At-least-once `@DBOS.step` retry                           | **Pre-authorized `WorkflowEffectJournal` permits + `ReviewRequired` operator quarantine (`R5`, `S3`, `B2`)** |
| Sub-step LLM/tool retry & live token UX       | `ctx.run` (positional replay; full replay on Lambda)         | Separate Activity queue hop per tool/turn                    | `@DBOS.step` (positional)                                  | **Unified `JobAttemptContext.RunAsync<T>(key)`: named keys, SQL `LeaseToken` fence, zero-WAL live `progress` tee + memoized `AIAgent` streaming (`B2`)** |
| Governed MCP & inference provenance           | `@restatedev/harness` (TS preview)                           | Standard Activity wrappers                                   | Standard tool wrappers                                     | **MCP `2026-07-28` per-call schema-rug-pull pinning + AES-GCM scoped ontology cursors + `WorkflowInferenceEvidence` (`U-3`, `R6`)** |
| Long external wait slot release               | Async awakeable (replays on Lambda)                          | Async Activity completion                                    | `DBOS.recv` / poll                                         | **Graph `Sleep`/`Signal` + step-level `yield` frame (`DurableHandlerYield`) releasing stream & pool slots (`S3`)** |
| Keyed entities & read concurrency             | Virtual Objects (fixed 24+ partitions; exclusive turns serialize state access) | Entity workflows (`Continue-As-New` churn; worker query hop) | Queue key concurrency                                      | **`KeyedRelaxed` (`> 4.5×` Restate speed, `D4`) + consistent-hashed `Fusion` affinity, `< 0.5 ms` lock-free snapshot `Query` during active turns & `IDurableAgentSessionStore` (`B9`)** |
| Client-side E2E payload encryption            | Custom serializer DIY                                        | First-class `PayloadCodec` + Codec Server                    | Plaintext SQL tables                                       | **First-class Zstd + AES-256-GCM `IWorkflowPayloadCodec` on `StateEnvelope` + local `Inspector` Codec decryption (`R4`, `B6`)** |
| Workload pacing, quotas & cron                | VQueues (1.8); native rate limits & cron still roadmap       | Schedules + task-queue priority                              | Queues, rate limits, debounce, cron                        | **Virtual-time priority, pool/tenant/key limits, DB-time token-bucket dependency quotas & DST-safe journaled cron (`Bifrost.Quartz`)** |
| Low-rate latency (`100/s` p50, #459)          | `5.7 ms`                                                     | `~10–25+ ms` (history matching hops)                         | `515.0 ms` (poll)                                          | `8.8 ms` today → **`≤ 5.7 ms`** gate, `≤ 5.0 ms` target (`W4`, after measuring the wake hop) |
| Multi-step workflow throughput (2-vCPU store) | `3,750 runs/s` (`11,249 steps/s`)                            | Not in #459 (multi-daemon footprint)                         | `825 runs/s` (`2,474 steps/s`)                             | `23 runs/s` today → **`≥ 2,500 steps/s`** gate, `≥ 4,500` target (`W1`, `W2`, `W5`, `W3`) |
| Physical write volume / job (#459)            | `805 B`                                                      | Multi-KB history + visibility rows                           | `1,660 B`                                                  | `2,646 B` today → **`≤ 1,700 B`** gate, `~1,050 B` target (`D5` HOT completions + virtual `revision = 1` outcomes) |
| `.NET`, Agent Framework & TS support          | Community `.NET 0.5.0`; official TS/Go/Java                  | Official `.NET 1.22` + `Microsoft.Agents.AI` + TS            | Python/TS/Go/Java (no official `.NET`)                     | **First-party `.NET 10/11` + shipped `LevelUp.Bifrost.Agents.AgentFramework` (`AIAgent`) + TypeSpec TS SDK (Phase 4)** |
| Disaster recovery & autoscaling               | Manual multi-node snapshot restore; no HPA                   | Multi-store archival + ES reindex                            | Standard PostgreSQL PITR                                   | **Zero-RPO cloud PostgreSQL PITR (state + `PostgresWorkflowBlobStore`) + stateless HPA server replicas (`B8`)** |

### A7. Maturity and benchmark hygiene

- Public Restate production evidence remains early (single-node StatefulSet replacement of Inngest requiring a custom external stall watchdog, [ADR-0207](https://joelclaw.com/adrs/adr-0207); consultancy failure-mode catalog, [Perun](https://perun.au/insights/restate-production/)). Third-party comparison blogs frequently misreport Restate's BSL 1.1 server license as Apache-2.0 ([Kanopy](https://kanopylabs.com/blog/restate-vs-temporal-vs-dbos-durable-execution)); cite primary repositories and license files only.
- Enforce strict apples-to-apples topology matching in `compare.py` (`S4`, `P1`): single-node Restate (`fsync=on`) against single-primary PostgreSQL (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`) over matched HTTP/2 / UDS handler transports; 3-node replicated Restate + S3 against stateless `Bifrost.Server` replicas on HA PostgreSQL with a synchronous standby.

### Summary of the appendix

1. **Restate's sharpest operational and developer liabilities come directly from owning a partitioned distributed log** (`A3`–`A5`) **and positional code replay** (`A2`). Bifrost sidesteps both by pairing stateless HPA-autoscalable server replicas with PostgreSQL and `U-7` immutable state snapshots.
2. **Every genuine performance, entity-state, and DX strength of Restate 1.8 and Temporal `.NET` 1.22—pipelined multi-step throughput, sub-5 ms low-rate latency, ~1 KB write efficiency, sub-millisecond Virtual-Object reads, zero-knowledge payload encryption, and live streaming agent steps—is matched or exceeded on PostgreSQL** by the five-dimension architecture in [Part 1B](#part-1b-five-dimension-optimization-architecture-to-compete-with-restate).