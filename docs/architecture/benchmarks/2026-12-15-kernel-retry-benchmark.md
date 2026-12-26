# Issue #575 Stage 1A — WorkflowKernel Bounded Zero-Backoff Retry Benchmark (2026-12-15)

> The figures and command below describe the original two-engine comparison. After the document coordinator was removed, the driver runs only the kernel. Use the same command with the test filter `/*/*/WorkflowCoordinatorTests/KernelRetryThroughputBenchmark` to measure four repetitions at each failure rate. Each repetition allows 16 concurrent starts and holds up to 128 slots through completion. The driver checks the stored run count and marks every result with `UseWorkflowKernel = true`.

## 1. Environment and Reproducibility

- **Branch**: `issue575_optimal_approach` (based on `14256c79`)
- **Host**: Linux `7.3.8-300.fc45.x86_64`, 13th Gen Intel Core i9-13900K (32 logical CPUs), `.NET SDK 11.0.100` (`net10.0` target)
- **Database**: `PostgreSQL 16.16 (Debian 16.16-1.pgdg13+1)` in Podman (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `shared_preload_libraries=pg_stat_statements`, `pg_stat_statements.track=top`, `max_connections=300`)
- **Workflow Topology**: `FluentRetryWorkflow` (`KernelRetryCatalog.Workflows.FluentRetryV1`) — `Step("prepare") -> Dispatch("primary", RetryPolicy(3, TimeSpan.Zero)) -> Switch("route-after-primary") -> Step("low-bonus") -> Dispatch("secondary", RetryPolicy(3, TimeSpan.Zero)) -> Finish("settled")`
- **Protocol**: Paired 4-cell ABBA (`A = UseWorkflowKernel: false`, `B = UseWorkflowKernel: true`, `B = UseWorkflowKernel: true`, `A = UseWorkflowKernel: false`) per failure rate (`0%`, `5%`, `25%` deterministic first-attempt transient failures across dispatches). Each cell provisions an isolated database, runs `32` warmup runs, resets `pg_stat_statements` and records `pg_current_wal_insert_lsn()`, drives `512` measured runs across `16` concurrent producers against a `128`-slot pool (`AllocationLimits { Pool = 128, PerTenant = 128 }`), and drops the cell database on completion.
- **Reproduce Command**:
  ```bash
  dotnet build tests/Bifrost.Durable.Tests -c Release
  BIFROST_ALLOCATION_TEST_CONN="Host=127.0.0.1;Port=5432;Database=bifrost_test;Username=postgres;Password=postgres" \
  BIFROST_KERNEL_RETRY_BENCH_JSON="artifacts/kernel-retry-abba.json" \
    ./tests/Bifrost.Durable.Tests/bin/Release/net10.0/Bifrost.Durable.Tests \
    --treenode-filter "/*/*/WorkflowCoordinatorTests/KernelRetryPairedAbbaBenchmark"
  ```

Before `#575`, any workflow containing `RetryPolicy(MaxAttempts > 1, TimeSpan.Zero)` or a non-terminal `OnFailure` target was rejected by `EmbeddedWorkflowKernelService.ComputeGraphEligibility` and `DurableDispatchRoutes.HasAuthoredRetry`, forcing the entire graph onto Marten document persistence and `AttemptSupervisor` (`UseWorkflowKernel = false`). Stage 1A keeps zero-delay bounded retries and non-terminal `EdgeKind.Failure` continuations fused on `WorkflowKernel` (and on `DirectStepExecutionService` for caller-transaction Marten fallback runs).

## 2. Paired ABBA Summary (`512` Runs/Cell, `16` Producers, `128` Slots)

| First-attempt failure rate | Arm | Mean `runs/s` | Peak `runs/s` | Mean top-level `statements/run` | Mean `WAL B/run` | Measured Marten runs / total visits including warmup | Measured `intent` rows | Measured `workflow_run` / `checkpoint` rows |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| **`0%`** | `UseWorkflowKernel = false` (A) | `377.9` | `393.0` | `4.688` | `11,894.9` | `512` / `1,088` | `512` | `0` / `0` |
| **`0%`** | `UseWorkflowKernel = true` (B) | **`945.2`** (`2.50x`) | **`1,105.2`** (`2.81x`) | **`0.298`** (`0.064x`) | **`4,104.6`** (`0.345x`) | **`0` / `0`** | **`0`** | `512` / `1,536` |
| **`5%`** | `UseWorkflowKernel = false` (A) | `294.2` | `310.3` | `5.795` | `12,137.2` | `512` / `1,088` | `512` | `0` / `0` |
| **`5%`** | `UseWorkflowKernel = true` (B) | **`1,009.7`** (`3.43x`) | **`1,054.3`** (`3.40x`) | **`0.444`** (`0.077x`) | **`4,137.0`** (`0.341x`) | **`0` / `0`** | **`0`** | `512` / `1,536` |
| **`25%`** | `UseWorkflowKernel = false` (A) | `160.1` | `173.2` | `10.476` | `13,131.5` | `512` / `1,088` | `512` | `0` / `0` |
| **`25%`** | `UseWorkflowKernel = true` (B) | **`936.1`** (`5.85x`) | **`990.0`** (`5.72x`) | **`1.043`** (`0.100x`) | **`4,245.3`** (`0.323x`) | **`0` / `0`** | **`0`** | `512` / `1,536` |

Key observations:
1. **Zero extra SQL or WAL at `0%` failure**: `RecordSettledKernelAttemptsAsync` does not run at `0%` failure because `executedAttempts == 1`, so healthy `0%`-failure runs pay zero additional statements (`0.298` vs `4.688` top-level statements/run, a `93.6%` reduction) or WAL bytes for carrying an authored `RetryPolicy(3, TimeSpan.Zero)`.
2. **Single-row HOT lease rotation under retry**: At `5%` and `25%` first-attempt failure rates (`0.10` and `0.50` retries/run across the two `Dispatch` steps), `TryRotateKernelLeaseForRetryAsync` rotates `lease_id` and increments `wr.attempt` in place on `bifrost_server.workflow_run` without inserting `workflow_checkpoint`, `bifrost_allocation.intent`, or Marten rows. WAL volume rises by only `+32.4 B/run` at `5%` and `+140.7 B/run` at `25%`, sustaining `936–1,010 runs/s` (`3.43x` to `5.85x` faster than the Marten document arm) while reducing top-level SQL statements by `92.3%` at `5%` (`0.444` vs `5.795`) and `90.0%` at `25%` (`1.043` vs `10.476`).

## 3. Per-Cell ABBA Breakdown

| Failure rate | Cell | Order | `UseWorkflowKernel` | Elapsed (`s`) | `runs/s` | Top-level statements | `statements/run` | WAL (`B`) | `WAL B/run` |
|---:|---:|---|---|---:|---:|---:|---:|---:|---:|
| `0%` | `0` | `A1` | `false` | `1.303` | `393.0` | `2,402` | `4.691` | `6,095,200` | `11,904.7` |
| `0%` | `1` | `B1` | `true` | `0.652` | `785.3` | `168` | `0.328` | `2,102,760` | `4,107.0` |
| `0%` | `2` | `B2` | `true` | `0.463` | `1,105.2` | `137` | `0.268` | `2,100,344` | `4,102.2` |
| `0%` | `3` | `A2` | `false` | `1.411` | `362.8` | `2,399` | `4.686` | `6,085,200` | `11,885.2` |
| `5%` | `0` | `A1` | `false` | `1.650` | `310.3` | `2,838` | `5.543` | `6,212,184` | `12,133.2` |
| `5%` | `1` | `B1` | `true` | `0.531` | `965.1` | `237` | `0.463` | `2,121,744` | `4,144.0` |
| `5%` | `2` | `B2` | `true` | `0.486` | `1,054.3` | `218` | `0.426` | `2,114,568` | `4,130.0` |
| `5%` | `3` | `A2` | `false` | `1.841` | `278.0` | `3,096` | `6.047` | `6,216,320` | `12,141.3` |
| `25%` | `0` | `A1` | `false` | `3.484` | `146.9` | `5,606` | `10.949` | `6,875,456` | `13,428.6` |
| `25%` | `1` | `B1` | `true` | `0.517` | `990.0` | `534` | `1.043` | `2,173,128` | `4,244.4` |
| `25%` | `2` | `B2` | `true` | `0.580` | `882.1` | `534` | `1.043` | `2,174,040` | `4,246.2` |
| `25%` | `3` | `A2` | `false` | `2.956` | `173.2` | `5,121` | `10.002` | `6,571,208` | `12,834.4` |
