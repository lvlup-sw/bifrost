# Sophisticated Benchmark Suite: Non-Linear Workflows, Durable Waits, Operational Stress, and Full Runtime Coverage

> **Superseded on 2026-12-27** by [Cross-engine benchmark suites](../2026-12-27-cross-engine-benchmark-suites.md). The text
> below is the original proposal. Its depths, arm names, commands and exit gates are not the current ones, and its
> reports are [withdrawn](../../architecture/benchmarks/2026-12-24-suite-a-nonlinear-baseline.md).

Date: 2026-12-24. Status: superseded. Base: `0e2d22d7` (`main`).
Sources: [#525](https://github.com/lvlup-sw/bifrost/issues/525), [#589](https://github.com/lvlup-sw/bifrost/issues/589), [#360](https://github.com/lvlup-sw/bifrost/issues/360), [#335](https://github.com/lvlup-sw/bifrost/issues/335), [#616](https://github.com/lvlup-sw/bifrost/issues/616), [#649](https://github.com/lvlup-sw/bifrost/issues/649), [#652](https://github.com/lvlup-sw/bifrost/issues/652), [#575](https://github.com/lvlup-sw/bifrost/issues/575), [#656](https://github.com/lvlup-sw/bifrost/pull/656) (cross-engine parity invariants and PostgreSQL 18+ support), and [U-1 workflow durability](../../architecture/invariants/U-1-workflow-durability-via-wolverine-marten.md).

## 1. Problem Statement

The current PostgreSQL benchmark suite in `verification/benchmarks/postgres-dispatch/` measures only three narrow workloads:

1. Single-step job drain (`BifrostBench`, `BifrostServerBench`, `DbosBench`, `ExternalSchedulersBench`, `RestateGoBench`, `InngestBench`, `Warp`) with empty `0 ns` handlers and tiny payloads.
2. Open-loop single-step paced arrivals (`100`, `1,000`, `4,000 jobs/s`) on a single tenant with `0 ns` handlers.
3. One linear three-step workflow (`Dispatch -> Dispatch -> Dispatch -> End` in `BifrostWorkflowBench/BenchFlow.cs`) with `0%` failures, no branching, no parallelism, no waits, no compensation, and single-tenant traffic.

Meanwhile, the Bifrost runtime has expanded far beyond linear three-step pipelines. On `main` (`0e2d22d7`), `EmbeddedWorkflowKernelService.ComputeGraphEligibility` and `ServerWorkflowRuntime` run all 11 `NodeKind`s natively on pure-SQL PostgreSQL (`LevelUp.Bifrost.Durable` has zero Marten or Wolverine dependencies per `U-1`). Open work in `#645`–`#647` and `#649`/`#652` further adds Revision 14 adaptive lane pacing, recovery-floor selection under saturation, bucket-epoch fencing, cross-domain forwarding, and peer escrow borrowing.

### Runtime Capability vs. Benchmark Coverage Matrix

| Runtime Capability | Source Implementation | Current Durable Benchmark Coverage | Target Suite |
|---|---|---|---|
| Linear sequential `Dispatch` | `WorkflowKernel`, `ServerWorkflowRuntime` | Covered (`three-steps`) | Baseline (retained) |
| Parallel fan-out / fan-in (`Fork` / `Join`) | `EmbeddedWorkflowKernelStore.CompositionAndCompensation.cs` | In-process planning microbenchmark only (`ForkJoinPlanningBenchmarks`) | **Suite A1** |
| Conditional `Branch`, bounded `Loop`, `Subworkflow` | `WorkflowTransitionTable`, `EmbeddedWorkflowKernelStore` | None | **Suite A2** |
| Bounded `Retry` (0 ms & timed), `OnFailure`, `Compensation` | `EmbeddedWorkflowKernelService`, `CompositionAndCompensation` | Ad-hoc TUnit test from `#575` (`0/5/25%` retry only; no compensation) | **Suite A3** |
| Durable timers (`Sleep` / slot release) | `workflow_queue.not_before`, `EmbeddedWorkflowKernelService` | None | **Suite B1** |
| External `Signal`, `Approval`, awakeables | `EmbeddedWorkflowKernelStore.SignalsAndApprovals.cs`, `ServerWorkflowRuntime` | None | **Suite B2** |
| Caller-owned `NpgsqlTransaction` admission + `End.Emit` outbox | `WorkflowTransactions.CallerOwned.cs`, `SqlDeliveryAndEmissionStore`, `Bifrost.Durable.Wolverine` | None | **Suite B3** |
| Multi-tenant noisy-neighbor isolation (`FairnessKey`, `PerTenant`) | `PostgresAllocator`, `PostgresWorkDispatcher` | 8-key balanced drain only (no noisy-neighbor quiet-tenant p99) | **Suite C1** |
| Large state payloads (`4–32 KiB`) & realistic async I/O (`10–50 ms`) | `VersionedBlobCodec`, `HttpStepExecutor`, `WorkflowKernel` | None (`64 B` integer state and `0 ns` handlers only) | **Suite C2** |
| Mixed load, 1M-row `WorkSearch`/Inspector, schedules, crash takeover | `PostgresAllocator.WorkSearch.cs`, `PostgresWorkflowScheduleJournal`, `claim_expired_leases_v1` | None (`#335`, `#360` P7, `#646`) | **Suite C3** |
| Agent streaming & metered `RunAsync` memoization | `Bifrost.Agents`, `PostgresAttemptStepMemoizer` | None (`#360` P6) | **Suite D1** |
| Ontology `pgvector` hybrid retrieval & guardrails/bandits/ledgers | `Bifrost.Ontology.Npgsql`, `Bifrost.Infrastructure` | Partial in-process BDN only (`#360` P4–P5) | **Suite D2** |
| Multi-cell cross-domain forwarding, dedup, escrow & bucket moves | `#647`, `#649`, `#652` | None | **Suite D3** |

Benchmarking only synthetic `0 ns` linear chains creates two risks:

1. **Blind spots in Bifrost's own performance.** Regressions in join-barrier locking, loop cursor updates, compensation unwinds, timer scans, signal mailboxes, TOAST compression, or noisy-neighbor fairness are invisible until production.
2. **Incomplete external comparisons.** External-log engines (Restate, Inngest) and PostgreSQL engines (Bifrost, DBOS) diverge sharply on non-linear fan-out, saga rollback, atomic domain transactions, and multi-tenant isolation. Measuring only 3-step integer increments hides both where Bifrost leads and where it trails.

---

## 2. Architectural Invariants and Parity Rules

All four suites must uphold repository invariants and the apples-to-apples benchmark contract established in `#656` (candidate invariant `U-20`):

- **`U-1` (pure-SQL durability):** Durable workflow benchmarks exercise `Bifrost.Durable` and `Bifrost.Server` over PostgreSQL (`LevelUp.Bifrost.Schema`) with zero Marten dependencies; `Bifrost.Durable.Wolverine` and `Bifrost.Durable.RabbitMQ` appear only as opt-in outbox/delivery arms in Suite B3.
- **`U-5`, `U-6`, `U-7`, `U-9`:** Benchmark code lives under `verification/benchmarks/` and `src/Bifrost.Benchmarks/`. No benchmark workload may introduce product public API changes (`PublicAPI.*.txt`) or mutable workflow state.
- **Topology bucket separation (`U-20`):** Every benchmark arm declares a single topology bucket and is never ranked across buckets:
  - `embedded-in-process`: In-process library + direct PostgreSQL (`Bifrost` embedded, `DBOS Go`, `TickerQ`, `Hangfire`, `Warp`).
  - `http2-server`: Separate server control plane + HTTP/2 worker SDK (`Bifrost.Server`, `Restate Go`, `Restate .NET`).
  - `event-driven-broker`: External queue/broker + HTTP worker (`Inngest`).
  - `multi-cell-distributed`: Multi-PostgreSQL-cell portable deployment (`Bifrost` Revision 14).
- **Fail-closed durability barriers (`BarrierProbe`):** Every workflow workload runs a preflight probe that inspects the backing store directly inside downstream steps to verify that upstream steps, fork arms, retries, compensations, and sleep slot-releases actually committed durably before the next dependent phase began. Any SDK or engine that pipelines steps without a commit barrier fails preflight and cannot publish.
- **Deterministic outcome census (`WorkflowCensus`):** Every cell validates exact terminal run counts, per-branch counts, fork-arm completion counts, retry attempt counts, compensation counts, and emitted outbox rows after the timed window. Partial or silently skipped runs fail the cell.
- **Quiet workers, matched budgets, and PostgreSQL 16–19 support:** All engines run with steady-state logging suppressed, matched `BENCH_HTTP2_MAX_STREAMS=1024`, pinned `--store-cpus` / `--worker-cpus`, PostgreSQL 18+ `pg_stat_io` WAL sync fallback, and `pg_stat_statements.track=none` on harness/monitor sessions so setup and census SQL never pollutes measured WAL or statement counts.

---

## 3. Shared Harness Contract (`DR-1`)

### 3.1 Extended Result Schema

Extend `verification/benchmarks/postgres-dispatch/compare.py`, `ab.py`, `qualify.py`, and `scripts/benchmarks/postgres-dispatch-site-data.py` with a unified workload schema while keeping existing `summary.csv` and `latency-summary.csv` columns backwards compatible:

- **Identity & taxonomy:** `suite` (`baseline`, `A1`, `A2`, `A3`, `B1`, `B2`, `B3`, `C1`, `C2`, `C3`, `D1`, `D2`, `D3`), `topology_bucket`, `workload`, `arm`, `engine`, `pg_major`.
- **Workload parameters:** `depth`, `fault_rate`, `payload_bytes`, `handler_delay_ms`, `concurrency`, `tenants`.
- **Throughput & latency:** `runs_per_s`, `logical_steps_per_s`, `p50_ms`, `p95_ms`, `p99_ms`, `p999_ms`, `wake_lag_p99_ms` (timers/signals), `quiet_tenant_p99_ms` (noisy-neighbor), `recovery_takeover_ms` (fault injection).
- **Storage & CPU cost (normalized per completed workflow/unit):** `commits_per_unit`, `stmts_per_unit`, `wal_b_per_unit`, `db_ms_per_unit`, `wal_syncs_per_unit`, `store_cpu_ms_per_unit`, `worker_cpu_ms_per_unit`, `hot_update_ratio` (from `pg_stat_user_tables` on `bifrost_server.workflow_run` and `bifrost_allocation.intent`).
- **Verification flags:** `barrier_verified`, `census_verified`, `saturated_rounds`.

### 3.2 CLI and Preset Integration

Add `--suites` to `compare.py` (default `baseline` so existing scripts remain unchanged) and matching selectors to `ab.py`:

- `compare.py --suites baseline` — existing single-job drain, latency, and 3-step linear workflow matrix.
- `compare.py --suites suite-a` — runs `A1` (`fork4`), `A2` (`branch-loop-sub`), and `A3` (`saga-retry`).
- `compare.py --suites suite-b` — runs `B1` (`sleep-timers`), `B2` (`signal-approval`), and `B3` (`tx-admit-emit`).
- `compare.py --suites suite-c` — runs `C1` (`noisy-neighbor`), `C2` (`payload-io-matrix`), and `C3` (`mixed-ops-crash`).
- `ab.py --cells suite-a` — fast interleaved paired `ABBA` screening for non-linear workflow PRs.

### 3.3 Acceptance Criteria (`DR-1`)

- `test_compare.py` statically verifies that every new suite arm declares its topology bucket, runs a matching `BarrierProbe`, validates exact census counts, suppresses steady-state logging, and supports PostgreSQL 16–19.
- `qualify.py` rejects any session missing `barrier_verified == true` or `census_verified == true` on any selected suite.

---

## 4. Suite A — Non-Linear Workflow Topologies (Phase 1 — Highest Priority)

Suite A replaces the "linear 3-step only" blind spot with three canonical non-linear control-flow patterns implemented across **both Bifrost topologies** (`BifrostWorkflowBench` embedded and `BifrostServerBench` HTTP/2) and **all comparable external engines** (`RestateGoBench`, `DbosBench`, `InngestBench`).

### 4.1 `DR-2` — Suite A1: Diamond Fan-Out / Fan-In (`Fork` / `Join`)

**Workflow Graph:**
```text
Start -> Prepare (Step: init checksum)
      -> Fork (K parallel branches, default K = 4; stress option K = 8)
           ├── Arm 0: Dispatch(work, input = runId * K + 0)
           ├── Arm 1: Dispatch(work, input = runId * K + 1)
           ├── Arm 2: Dispatch(work, input = runId * K + 2)
           └── Arm 3: Dispatch(work, input = runId * K + 3)
      -> Join (merge all K arm results into deterministic aggregate sum)
      -> Finalize (Dispatch: verify aggregate sum, return terminal checksum)
      -> End
```

- **Logical work per run:** `K + 1` durable dispatches (`5` dispatches for `fork4`, `9` for `fork8`) plus fork creation and join fan-in barrier.
- **Depths:** `64`, `512`, `2,048` concurrent runs (`16` producers, `128` active slots/concurrency cap).
- **Cross-engine parity mapping:**
  - `bifrost-wf-fork4` / `bifrost-server-wf-fork4`: compiled `Fork` + `Join` nodes on `WorkflowKernel` / `ServerWorkflowRuntime`.
  - `restate-go-wf-fork4`: parent workflow spawns `K` durable child calls / `restate.RunAsync` futures concurrently and awaits all `K` via `restate.Wait`, then runs a durable `Finalize` step.
  - `dbos-wf-fork4`: parent workflow enqueues `K` child workflows onto the benchmark queue, awaits all `K` handles, then executes `Finalize` via `RunAsStep`.
  - `inngest-wf-fork4`: `Promise.all` of `K` `step.run` calls followed by a sequential `Finalize` `step.run`.
- **What it measures:**
  - Fan-out admission burst cost and join-barrier row contention (`db_ms - store_cpu_ms` lock wait delta).
  - WAL amplification of `workflow_fork` / arm cursors vs. linear steps (`wal_b_per_run` and `wal_b_per_step`).
  - Completion throughput (`runs/s` and `(K + 1) * runs/s` logical steps/s) and run wall-time `p50`/`p99`.
- **BarrierProbe & Census:**
  - `BarrierProbe` queries the store inside `Finalize` to assert that all `K` arm outcomes are durably committed before `Finalize` begins.
  - `WorkflowCensus` verifies every run's final stored checksum equals the exact arithmetic sum of its `K` arms plus finalize transform (catching dropped arms, duplicate joins, or corrupted merges).

### 4.2 `DR-3` — Suite A2: Dynamic Branch + Bounded Loop + Nested Subworkflow (`Branch` + `Loop` + `Subworkflow`)

**Workflow Graph:**
```text
Start -> Validate (Step: route = (runId % 10) < 7 ? Standard : Escalated)
      -> Branch(route)
           ├── Standard (70%):
           │     Loop (max 2 iterations):
           │       Dispatch(processStep) -> accumulate state
           │     -> End
           └── Escalated (30%):
                 Loop (max 3 iterations):
                   Dispatch(reviewStep) -> accumulate state
                 -> Call(Subworkflow: EscalationChild)
                      └── Child: Dispatch(audit) -> Dispatch(approve) -> End
                 -> End
```

- **Deterministic distribution:** Keying the branch predicate on `runId % 10 < 7` guarantees every engine executes identical logical work:
  - `70%` of runs execute `2` dispatches (`0` child workflows).
  - `30%` of runs execute `3` parent dispatches + `1` durable child workflow (`2` child dispatches) = `5` dispatches.
  - Expected mean = `2.9` dispatches/run + `0.3` subworkflows/run, creating heterogeneous run lifetimes (non-lockstep completion waves).
- **Depths:** `64`, `512`, `2,048` runs (`16` producers, `128` slots).
- **Cross-engine parity mapping:**
  - `bifrost-wf-branch-loop` / `bifrost-server-wf-branch-loop`: compiled `Branch`, `Loop`, and `Subworkflow` nodes.
  - `restate-go-wf-branch-loop`: conditional `if`, bounded `for` loop of `restate.Run`, and durable child service invocation (`restate.Service(...).Request(...)`) on the 30% path.
  - `dbos-wf-branch-loop`: conditional `if`, `for` loop of `RunAsStep`, and child workflow invocation via `dbos.RunWorkflow` on the 30% path.
  - `inngest-wf-branch-loop`: conditional branch, sequential loop of `step.run`, and `step.invoke` of child function on the 30% path.
- **What it measures:**
  - Guard evaluation, loop iteration counter persistence, parent wait/resume correlation on child completion, and throughput stability under heterogeneous path lengths.
- **BarrierProbe & Census:**
  - `BarrierProbe` runs one `Escalated` workflow and checks inside child step 2 that parent loop iterations 1–3 and child step 1 are already durably committed, and checks inside parent post-child state that the child's terminal record is committed.
  - `WorkflowCensus` verifies exact `70%` Standard terminal checksums, `30%` Escalated terminal checksums, and exact child workflow terminal count (`floor(0.3 * N)` / deterministic count).

### 4.3 `DR-4` — Suite A3: Fault Injection, Bounded Retry & Saga Compensation (`Retry` + `OnFailure` + `Compensation`)

**Workflow Graph:**
```text
Start -> Reserve (Dispatch, Compensation: ReleaseReserve)
      -> Charge (Dispatch, RetryPolicy(MaxAttempts = 3, Delay = 0ms or 25ms), OnFailure -> Compensate)
      -> Fulfill (Dispatch)
      -> End (Succeeded)

OnFailure / Compensation unwind:
  ReleaseReserve (Compensation Dispatch) -> End (Compensated / Failed)
```

- **Deterministic fault schedule (keyed by `runId`):**
  1. **Profile `0%` (control):** all runs succeed on attempt 1. Measures baseline instrumentation cost of declaring retry policies and compensation registrations.
  2. **Profile `10%` transient:** `runId % 10 == 0` fails attempt 1 of `Charge` with a retryable error and succeeds on attempt 2. Measures HOT in-place lease rotation (`TryRotateKernelLeaseForRetryAsync`) and `EffectId`/memo preservation.
  3. **Profile `10%` terminal + compensation:** `runId % 10 == 0` throws `NonRetryableJobException` (or exhausts `MaxAttempts = 3`) on `Charge`, triggering reverse `ReleaseReserve` compensation. Measures compensation scheduling, reverse-order durability, and terminal failure/compensated accounting.
- **Depths:** `64`, `512`, `2,048` runs (`16` producers, `128` slots).
- **Cross-engine parity mapping:**
  - `bifrost-wf-saga` / `bifrost-server-wf-saga`: native `RetryPolicy`, `OnFailure`, and `Compensation` nodes on `WorkflowKernel` / `ServerWorkflowRuntime`.
  - `restate-go-wf-saga`: Restate durable saga pattern (append compensation closure after `Reserve`, retryable/terminal `restate.TerminalError` on `Charge`, unwind `ReleaseReserve` in `defer`/error handler).
  - `dbos-wf-saga`: DBOS step retry options (`MaxRetries: 3`) + explicit durable `ReleaseReserve` step on terminal error.
  - `inngest-wf-saga`: `step.run` with retries + `NonRetriableError` caught to execute durable `ReleaseReserve` `step.run`.
- **BarrierProbe & Census:**
  - `BarrierProbe` verifies that a transient retry preserves one logical effect identity (or single committed completion) and that a compensated run durably records both `Reserve` and `ReleaseReserve` before terminal settlement.
  - `WorkflowCensus` verifies exact succeeded count, exact compensated count, exact `ReleaseReserve` execution count (zero leaked reservations, zero spurious compensations on healthy runs), and zero retry-limit overruns.

---

## 5. Suite B — Durable Waits, External Events, and Transactional Boundaries (Phase 2)

Suite B benchmarks long-lived workflow primitives and PostgreSQL transactional features where traditional job-queue benchmarks have zero visibility.

### 5.1 `DR-5` — Suite B1: Durable Timers (`Sleep` and Timed `Retry` Backoff)

- **Workload:** `Step -> Sleep(duration) -> Dispatch(afterWake) -> End`, where `duration` is deterministically staggered across `50 ms..500 ms` (or `500 ms..2,000 ms` for high-concurrency parked sets).
- **Scale:** `2,048` and `10,000` concurrent sleeping runs against a `128`-slot pool (`PerTenant = 128`).
- **Key assertions & metrics:**
  - **Slot release invariant:** Verify that while `10,000` runs are parked in `Sleep`, active `workflow_slot` occupancy remains `<= 128` and concurrent non-sleeping runs proceed without starvation.
  - **Wakeup accuracy:** Measure `wake_lag_ms = actual_afterWake_start - scheduled_wake_at` (`p50`, `p95`, `p99`, `max`).
  - **Storage efficiency:** `wal_b_per_run`, timer-index scan hits, and idle polling SQL statements while runs sleep.
- **Cross-engine parity:** `bifrost-wf-sleep`, `bifrost-server-wf-sleep`, `restate-go-wf-sleep` (`restate.Sleep`), `dbos-wf-sleep` (`dbos.Sleep`), `inngest-wf-sleep` (`step.sleep`).

### 5.2 `DR-6` — Suite B2: External Signals, Approvals, and Awakeables

- **Workload:** `Dispatch(request) -> WaitForSignal / Approve -> Dispatch(apply) -> End`.
- **Two traffic profiles:**
  1. **Late signal (park-then-wake):** External driver observes the run enter `Waiting` (or paces delivery `20 ms` after start) and sends the durable signal / approval decision / awakeable resolution. Primary metric: `signal_wake_latency_ms` (`p50`, `p95`, `p99`) from signal commit to `apply` handler entry.
  2. **Early signal (buffered-before-wait):** Signal is delivered concurrently with start before the run reaches `NodeKind.Signal`. Primary metric: zero lost wakes, mailbox buffering WAL overhead, and cleanup verification (zero orphaned mailbox rows post-drain).
- **Cross-engine parity:** `bifrost-wf-signal`, `bifrost-wf-approval`, `bifrost-server-wf-signal`, `restate-go-wf-awakeable` (`restate.Awakeable` + `Resolve`), `dbos-wf-recv` (`dbos.Send` / `dbos.Recv`), `inngest-wf-wait-event` (`step.waitForEvent`).

### 5.3 `DR-7` — Suite B3: Atomic Domain Transaction + Terminal Outbox (`CallerOwned` Tx + `End.Emit`)

- **Workload:**
  1. **Ingress atomicity:** Producer opens an `NpgsqlTransaction`, inserts a business row into `bench_orders(id, status, amount)`, and admits the workflow inside the same transaction (`WorkflowTransactions.CallerOwned.cs` / `BifrostServerSharedDatabaseAdmission`).
  2. **Terminal emission:** Workflow executes `Dispatch(process)` and settles via `End.Emit` writing a durable outbox event (measured both on native `SqlDeliveryAndEmissionStore` and opt-in `Bifrost.Durable.Wolverine` / `Bifrost.Durable.RabbitMQ` arms).
- **Key assertions & metrics:**
  - Throughput (`orders/s`), end-to-end `p50`/`p99`, incremental WAL bytes of atomic admission vs. standalone admission, and outbox delivery lag.
  - Rollback negative control in preflight: aborting the caller transaction rolls back both `bench_orders` and workflow admission (`0` orphan runs).
- **Comparison framing:** Explicitly highlights Bifrost's PostgreSQL-native single-commit consistency alongside DBOS's transactional step model, contrasted with dual-write external-log engines (noted clearly as a different consistency boundary rather than mixed into the same ranking).

---

## 6. Suite C — Realistic Production and Operational Stress (Phase 3)

Suite C closes the gap between synthetic `0 ns` single-tenant microbenchmarks and production workloads (`#335`, `#360` Plane 7, `#525`, `#646`).

### 6.1 `DR-8` — Suite C1: Multi-Tenant Noisy-Neighbor Fairness

- **Workload:**
  - `1` noisy tenant immediately backlogs `10,000` jobs/workflows (and continuously refills during the 20 s window).
  - `10` quiet interactive tenants submit open-loop arrivals at `20 jobs/s` each (`200 jobs/s` aggregate) across the same shared pool (`Pool = 128`, `PerTenant = 32` or `FairnessKey` cap).
- **Arms compared:** `Bifrost Fifo` (starvation baseline), `Bifrost Relaxed`, `Bifrost KeyedRelaxed`, `Bifrost` with `PerTenant` caps, `Bifrost.Server` keyed, `Restate Go` keyed virtual objects, `DBOS Go` partitioned queue.
- **Primary metrics:** Quiet-tenant completion latency (`p50`, `p95`, `p99`, `max`), noisy-tenant throughput, and fairness Jain index across tenants.

### 6.2 `DR-9` — Suite C2: Payload Size and Handler I/O Realism Matrix

- **Matrix:**
  - State payload sizes: `64 B` (baseline), `4 KiB` (typical order/agent JSON, above inline tuple comfort), `32 KiB` (TOASTed document / LLM context trace — exercises `wal_compression = lz4`, `VersionedBlobCodec`, and resident-state handoff).
  - Simulated handler I/O latency: `0 ms` (DB ceiling), `10 ms` (typical microservice/SQL call), `50 ms` (slow external API / tool turn).
- **What it reveals:** Under `10–50 ms` I/O and `4–32 KiB` state, connection pool sizing, HTTP/2 stream multiplexing, heartbeat lease renewal overhead, and JSONB serialization dominate over empty-loop SQL latency — showing real-world Amdahl scaling across Bifrost, Restate, DBOS, and Inngest.

### 6.3 `DR-10` — Suite C3: Mixed Traffic, Historical Table Bloat, and Fault-Injection Recovery

Combines the production qualification targets from `#335`, `#360` (Plane 7), and `#646`/`#652`:

1. **Historical scale (`250k` and `1M` retained settled rows):** Pre-seed `outcome`, `work_history`, and `workflow_run` tables before measuring live workflow throughput alongside concurrent `PostgresAllocator.WorkSearch` / Inspector pagination queries (`p95 ms`, shared-buffer hits, zero sequential scans).
2. **Mixed immediate + scheduled load:** Run concurrent live workflows (`500/s`) alongside durable recurring schedules (`PostgresWorkflowScheduleJournal` / `Bifrost.Quartz`) firing bursts of scheduled workflow starts (`#360` P7).
3. **Crash and recovery-floor takeover:** Saturate ordinary intake on a FIFO pool while sending `SIGKILL` to one worker replica mid-flight; measure time to lease expiry + reclamation (`recovery_takeover_ms`), verify R14 recovery-floor service bound (`#646` / `#652`), and confirm zero duplicate committed effects and zero lost runs.

---

## 7. Suite D — Subsystem and Multi-Cell Distributed Suites (Phase 4)

Suite D unifies `#360` (Planes 4–6) and `#649`/`#652` (Revision 14 multi-cell portability) under the same reproducible benchmark reporting layout:

- **Suite D1 — Agents & Sub-Step Memoization (`#360` P6):**
  - Mock streaming `AgentStepBase` at `100+` concurrent streams (`μs/chunk`, Gen0 bytes/stream).
  - Metered `RunAsync` sub-step memoization (`PostgresAttemptStepMemoizer`): first-attempt write cost vs. crash-replay cache-hit speedup across `1`, `5`, and `20` tool turns per step.
- **Suite D2 — Ontology & Guardrails (`#360` P4–P5):**
  - Disposable `pgvector` PostgreSQL harness measuring HNSW filtered hybrid retrieval (`p95 ms`, shared-buffer hits, `recall@K`), multi-hop `OntologyTraverseTool` pagination (`queries/hop`, zero `N+1`), and `ContextualAgentSelector` / `TaskLedger` / `ProgressLedger` scaling at `100`–`10,000` candidates/entries.
- **Suite D3 — Multi-Cell Portable Workflows (`#649` / `#652`):**
  - Two disposable PostgreSQL cells + two `Bifrost.Server` instances measuring cross-domain workflow start forwarding and deduplicated reply latency (`p50`/`p99`), peer escrow capacity borrowing under single-cell saturation, and live bucket-ownership cutover pause time with stale-writer fencing active.

---

## 8. Delivery Roadmap and PR Decomposition

Each phase lands in reviewable layers (`< 150` files per PR, zero product public API changes):

| Phase | Scope | Key Deliverables | Exit Gate |
|---|---|---|---|
| **Phase 1 (Start Here)** | **DR-1 + Suite A (`A1` Fork/Join, `A2` Branch/Loop/Subworkflow, `A3` Retry/Saga)** | Extended schema & `BarrierProbe`/`WorkflowCensus` in `compare.py`/`ab.py`/`qualify.py`; `A1`–`A3` workflows in `BifrostWorkflowBench`, `BifrostServerBench`, `RestateGoBench`, `DbosBench`, `InngestBench`; static guards in `test_compare.py`; initial 5-round comparative report under `docs/architecture/benchmarks/`. | All `A1`–`A3` arms pass `BarrierProbe` + exact census on PG 16 and PG 19; `test_compare.py` passes in `fast-gates.sh`; paired `ab.py --cells suite-a` works end-to-end. |
| **Phase 2** | **Suite B (`B1` Sleep timers, `B2` Signals/Approvals, `B3` Caller-Owned Tx + `End.Emit`)** | Timer wakeup-lag & slot-release suite; early/late signal & approval latency suite; atomic domain-tx + outbox suite (native SQL + optional Wolverine/RabbitMQ arms). | Zero active slots held during `Sleep`; zero orphaned mailbox rows; rollback negative control passes; reproducible report committed. |
| **Phase 3** | **Suite C (`C1` Noisy-neighbor, `C2` Payload/I/O matrix, `C3` Mixed ops/1M bloat/crash)** | Multi-tenant open-loop quiet-tenant p99 driver; `64B/4KB/32KB × 0/10/50ms` sweep; 1M-row seeded `WorkSearch` + `SIGKILL` recovery-floor harness. | Quiet-tenant p99 separated cleanly by policy; zero seq-scans on `WorkSearch` at 250k+ rows; crash takeover passes zero-loss/zero-duplicate census. |
| **Phase 4** | **Suite D (`D1` Agents/Memo, `D2` Ontology/Guardrails, `D3` R14 Multi-Cell) + Site Explorer** | Disposable `pgvector` and 2-cell R14 harnesses; Plane 4–6 BDN/PostgreSQL suites (`#360`); new Suite A–D views in `benchmarks/` site (`bifrost.lvlup.software`). | Every Plane 4–7 and R14 capability has a baseline CSV/MD report under `docs/architecture/benchmarks/` and site charts stay topology-bucketed (`U-20`). |

---

## 9. Non-Goals

- Replacing or deleting the existing single-job drain, open-loop latency, or 3-step linear workflow baselines — historical trendlines in `docs/architecture/benchmarks/` and `benchmarks/src/data/` remain intact.
- Introducing vendor-specific shortcuts or weakening durability settings (`fsync`, `synchronous_commit`, `full_page_writes`, Restate WAL fsync, Inngest AOF `always`) to inflate numbers.
- Mixing topology buckets (embedded vs. HTTP/2 server vs. broker) or differing consistency models (single-DB ACID admission vs. dual-write) in a single ranked leaderboard.
