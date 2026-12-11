# Durable Dispatch Comparison Suite

Reproducible durable-dispatch benchmark that drains the same backlog through Bifrost `PostgresWorkDispatcher` and through **Restate 1.8.1**, **DBOS Transact 1.10.0**, upstream **Warp**, **TickerQ 10.3.0** and **Hangfire 1.8.25** (`Hangfire.PostgreSql` 1.21.1). Each job is an empty handler whose completion is durable. The suite measures how fast each engine turns a backlog into durable completions, and what it writes to do it.

## The shared contract

Every arm follows the same rules, so a difference in the numbers is a difference in the engine:

- **Warm engine, same process.** The engine is started, connected and has drained a 200-job warm-up before the clock starts. The warm-up runs through the measured pool or host, never through a second one.
- **One gate.** The backlog is written first in a state the engine cannot run, then made eligible by one committed transaction. The clock starts immediately before that commit:
  - Bifrost `default`, `cold`, `strict4`, `window*`: the backlog is preloaded and the clock starts at `DrainAsync()`. `hosted` starts `RunUntilCompletedAsync` first and seeds the backlog in one transaction (with `ANALYZE` before commit) while the loop is idle.
  - TickerQ: rows are parked with `ExecutionTime = NULL`, then made due in one `UPDATE`, then `ITickerQHostScheduler.RestartIfNeeded` wakes the scheduler. This is the batch-acquire path `AddBatchAsync` uses, not the one-row-at-a-time overdue fallback. `tickerq-live` instead enqueues through `AddBatchAsync` inside the clock.
  - Hangfire: jobs are created in a `parked` queue, then moved to `default` in one `UPDATE hangfire.jobqueue`.
  - DBOS: workflows are enqueued to a `parked` queue through the official client, then moved to the measured queue in one `UPDATE dbos.workflow_status`.
  - Restate: invocations are submitted against a hold rule, and the clock starts when the rule is released.
- **One stop.** The clock stops when the last completion is durable in the engine's store. The harness first waits on the in-process handler count, then polls the store every 5 ms only for the tail, so its own reads stay out of the measured window.
- **One store setup.** PostgreSQL 16 runs with `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `shared_buffers=1GB`, `max_wal_size=4GB`, `checkpoint_timeout=30min` and `pg_stat_statements` (`track=top`). compare.py asserts every setting before a block runs. A `CHECKPOINT` runs before every cell so no cell pays for another cell's dirty pages. Restate runs with the replicated loglet and log-server WAL fsync on; compare.py checks this against `restate-server --dump-config` run with the exact environment of the measured containers.
- **CPU on both sides of the store.** `store_cpu_ms_per_job` is the store container's CPU over the timed window: the PostgreSQL container's own cgroup counter (read through `pg_read_file`, so every engine is measured by the same query) or the `restate-server` process. `worker_cpu_ms_per_job` is the worker or driver process's CPU over the same window (for Restate's Go arms, the driver plus the SDK endpoint). `db_ms_per_job` (statement time from `pg_stat_statements`) stays as a diagnostic; it counts lock waits as time and is not CPU. Warp runs upstream code, so its store CPU is read around the whole process (an upper bound that includes its seeding) and its worker CPU is left blank.
- **One fsync metric.** `wal_syncs_per_job` is `pg_stat_wal.wal_sync` per job for every PostgreSQL engine and `restate_rocksdb_wal_synced_total` per job for Restate. `commits_per_job` (`xact_commit`) stays for the PostgreSQL engines and is blank for Restate.
- **Pinned, matched CPUs.** The store container runs on `--store-cpus` (default `0,1`, `--memory=4g`); on rootless Podman without `cpuset` delegation, `compare.py` applies `--cpus=N` plus host `taskset -apc`. Every worker, driver and SDK endpoint runs under `taskset` on `--worker-cpus` (default `2-5`), with `DOTNET_PROCESSOR_COUNT` and `GOMAXPROCS` set to that CPU count. Record the host with each session: compare.py writes `host.json` (40-char `bifrost_commit` SHA, `git describe`, `pg_test_fsync` single-8 KiB write calibration on the PostgreSQL data volume, lscpu, kernel, disk, runtimes, load average, CPU sets, seed, rounds).
- **Repeats.** `--repeats N` runs N interleaved rounds. Each round shuffles the engine order (seeded, recorded in `host.json`) and gives every PostgreSQL engine block a fresh PostgreSQL container. `summary.csv` reports the median of each cell with its minimum, maximum and spread, and flags a cell whose runs split into two clusters. Use an odd number of rounds.

## Workloads

- **Dispatch drain** (every arm below): a preloaded or parked backlog of empty jobs, timed to the last durable completion.
- **Workflow drain** (`restate-workflow`, `restate-go-workflow`, `dbos-workflow`): the same gate and stop, but each job is a workflow of three sequential durable steps (`ctx.Run` / `restate.Run` / `RunAsStep`), each journaled before the next. `summary.csv` reports runs/s in `drain_per_s_*` and steps/s in `steps_per_s_median`. The Bifrost arm (`BifrostWorkflowBench`, `--bifrost-workflow-depths`, default `64,2048`) is a generated `[Service]` catalog with a three-`Dispatch` `WorkflowDefinition`, hosted on the trusted single-host topology from the Durable README (`AddBifrostInProcessWorker` plus `UseBifrostWorkflowSupervisor`, batch dispatch at its default). Its supervisor runs from host start, so it cannot hold a parked backlog: its runs are started live through `IWorkflowClient` from 16 producers inside the clock (acceptance takes under 3% of the cell), and the clock stops when the last run's third step outcome is durable. `BENCH_SUPERVISOR_POLL_MS` overrides the 10 ms supervisor poll for diagnosis.
- **Paced latency** (`--latency-rates`, default `100,1000,4000`): each engine's headline arm under open-loop arrivals for a 3 s ramp plus `--latency-seconds` (default 20). A producer wakes every 5 ms and enqueues every job that has come due through the engine's normal enqueue API; job `i` is due at `start + i / rate`, and its latency counts from that due time to the store's durable completion timestamp, so a slow enqueue or a growing queue counts against the engine. Bifrost also records handler entry, which separates dispatch delay from completion batching. A cell is `saturated` when the engine completed slower than jobs arrived or its median latency doubled across the window; its percentiles describe a queue, not the engine, and are not ranked. Arms: Bifrost `hosted` loop (`Relaxed`, `Fifo`, `KeyedRelaxed`) with a `pg_notify` wake in each arrival commit; `restate-latency` (default service, completion from `sys_invocation.completed_at`); `dbos-latency` (`dbos-default` queue, `workflow_status.updated_at`); `tickerq-latency` (`AddBatchAsync`, `ExecutedAt`); `hangfire-latency` (`BackgroundJobClient.Create`, eight at a time, `Succeeded` state). Per-job rows go to `latency/`; `latency.csv` has one row per cell and round, `latency-summary.csv` the median across rounds.

## Arms

Every engine has a vendor-default arm and arms matched to Bifrost's in-flight limits (4, 32, 128).

| Engine | Arms | Notes |
|---|---|---|
| Bifrost | `default`, `hosted`, `cold`, `strict4`, `window32` (plus `window20`, `window64`, `asyncgrant` by name) × `Fifo`, `Relaxed`, `KeyedRelaxed` | `default` is `options: null`. `cold` creates a new data source and prepares nothing before the clock. `asyncgrant` weakens claim durability, so the default set leaves it out. |
| Restate | `restate-default`, `restate-default-p4`, `restate-strict4`, `restate-w32`, `restate-w128`, `restate-keyed-rules`, `restate-go-default`, `restate-go-default-p4` | `-p4` sets `RESTATE_DEFAULT_NUM_PARTITIONS=4` (default 24), sized to the 2-CPU store. The .NET arms use `Restate.Sdk` 0.5.0, a community SDK. The `go-*` arms use the official Go SDK (`restatedev/sdk-go` v1.2.0, `RestateGoBench/`). The event span reads `sys_invocation.completed_at`. |
| DBOS | `dbos-default`, `dbos-local-w4`, `dbos-local-w32`, `dbos-keyed-local`, `dbos-keyed-poll10` (`dbos-keyed` by name) | Official Go SDK, one executor per cell, pgx pool of 128 (`pool_max_conns`). DBOS has no official .NET SDK. |
| TickerQ | `tickerq-default`, `tickerq-live`, `tickerq-strict4`, `tickerq-w32`, `tickerq-w128` | Matched arms change only `MaxConcurrency`. TickerQ's scheduler sleeps `MinPollingInterval` (default 1 s) before running due work; the default arms keep that vendor default. |
| Hangfire | `hangfire-default`, `hangfire-strict4`, `hangfire-w32`, `hangfire-w128` | `QueuePollInterval` is 50 ms (default 15 s), because workers poll only while their queue is empty. The default arm keeps `WorkerCount` unset (`min(5 × processors, 20)`). |
| Warp | `warp-dispatcher`, `warp-dispatcher-prefetch` × `w4`, `w10`, `default` (20 workers) | Upstream `Warp.Comparison`, same PostgreSQL container and `CHECKPOINT` per run. |

### What the numbers do not cover

- **Crash windows differ.** A PostgreSQL engine's completion is durable when its transaction commits. Restate redelivers an invocation whose completion the server has not acknowledged, so a crash can re-run a handler; the PostgreSQL engines can too, within their lease. No arm measures recovery.
- **`DrainAsync` is a bounded drain.** Bifrost's `default` arms call `DrainAsync`, which runs until the pool is empty and returns. `hosted` measures the continuous `RunUntilCompletedAsync` loop that a service would run.

## Layout

- `BifrostBench/`: the Bifrost arms. Set `BIFROST_BENCH_TRACE=1` to print the statements each timed drain ran, `BIFROST_BENCH_TRACE_INNER=1` to include statements inside PL/pgSQL functions, and `BIFROST_BENCH_WAL=1` to print the physical WAL of the drain by record type (`pg_walinspect`).
- `BifrostWorkflowBench/`: the Bifrost arm of the workflow workload (a generated three-step durable workflow under supervisor polling). `BifrostWorkflowBench/` and the `workflow` mode of `BifrostServerBench/` print the WAL of the timed window by relation and record type with `BIFROST_BENCH_WAL=1` (`Shared/BenchWal.cs`, `pg_walinspect`).
- `ExternalSchedulersBench/`: TickerQ and Hangfire (one child process per cell: warm, park, gate and count in one process) and the Restate driver. `--restate-env <mode>` prints the server environment for a Restate mode.
- `RestateGoBench/`: the official-Go-SDK Restate endpoint, driven by `ExternalSchedulersBench` through its control port.
- `DbosBench/`: the DBOS arms (Go 1.26+).
- `Shared/`: the CPU reader and the open-loop latency producer the .NET benches compile in (`DbosBench/cpu.go` and `DbosBench/latency.go` are the Go equivalents).
- `compare.py`: runs the session and writes `<engine>.r<round>.csv`, the merged `<engine>.csv`, `warp/*.json`, `unified.csv`, `summary.csv`, `latency/`, `latency.csv`, `latency-summary.csv` and `host.json`.

## Run

Linux host with Docker or Podman, .NET 10, Go 1.26+, Python 3 and Git, and at least 4 CPUs:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results \
  --engine docker --repeats 5 --store-cpus 0,1 --worker-cpus 2,3
```

A fast smoke pass at depth 64 without Warp:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-smoke \
  --depths 64 --repeats 1 --skip-warp
```

Skip an engine with `--bifrost-modes none`, `--external-modes none`, `--restate-modes none`, `--dbos-modes none` or `--skip-warp`, and the latency workload with `--latency-rates none`.

A block that fails is logged under its round in `host.json` (`failed_blocks`) and the session continues. To rerun an interrupted session, pass the same output directory and arguments with `--resume-from-round N`: rounds before N are kept, and rounds N onward are rerun in the order the recorded seed gives them.

To publish a session, copy `summary.csv`, `unified.csv` and `host.json` to `docs/architecture/benchmarks/` and refresh the benchmarks site with `scripts/benchmarks/postgres-dispatch-site-data.py <session dir>`.

Results and analysis: [docs/architecture/benchmarks/postgres-dispatch-comparison.md](../../../docs/architecture/benchmarks/postgres-dispatch-comparison.md).
