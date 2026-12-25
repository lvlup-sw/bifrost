# Durable Dispatch Comparison Suite

Reproducible durable-dispatch benchmark that drains the same backlog through Bifrost `PostgresWorkDispatcher` and through **Restate 1.8.1**, **DBOS Transact 1.10.0**, upstream **Warp**, **TickerQ 10.3.0** and **Hangfire 1.8.25** (`Hangfire.PostgreSql` 1.21.1). Each job is an empty handler whose completion is durable. The suite measures how fast each engine turns a backlog into durable completions, and what it writes to do it.

The optional [Inngest comparison](#inngest) measures live submissions for single handlers and three-step workflows.

## The shared contract

The backlog arms follow these rules. The live arms include submission time.

- **Warm engine, same process.** The engine is started, connected and has drained a 200-job warm-up before the clock starts. The warm-up runs through the measured pool or host, never through a second one.
- **One gate.** The backlog is written first in a state the engine cannot run, then made eligible by one committed transaction. The clock starts immediately before that commit:
  - Bifrost `default`, `cold`, `strict4`, `window*`: the backlog is preloaded and the clock starts at `DrainAsync()`. `hosted` starts `RunUntilCompletedAsync` first and seeds the backlog in one transaction (with `ANALYZE` before commit) while the loop is idle. The embedded CSV records the effective lease window, the smaller of the pool limit and `WorkerCount × (1 + PrefetchPerWorker)`. On two worker CPUs the default is 64 leases. Select `--bifrost-modes hosted,hosted128` to compare it with the 128-lease model on the same CPUs. The second arm uses four worker tasks and 31 prefetched leases per worker.
  - TickerQ: rows are parked with `ExecutionTime = NULL`, then made due in one `UPDATE`, then `ITickerQHostScheduler.RestartIfNeeded` wakes the scheduler. This is the batch-acquire path `AddBatchAsync` uses, not the one-row-at-a-time overdue fallback. `tickerq-live` instead enqueues through `AddBatchAsync` inside the clock.
  - Hangfire: jobs are created in a `parked` queue, then moved to `default` in one `UPDATE hangfire.jobqueue`.
  - DBOS: workflows are enqueued to a `parked` queue through the official client, then moved to the measured queue in one `UPDATE dbos.workflow_status`.
  - Restate: invocations are submitted against a hold rule, and the clock starts when the rule is released.
- **One stop.** The clock stops when the last completion is durable in the engine's store. The harness first waits on the in-process handler count, then polls the store every 5 ms only for the tail, so its own reads stay out of the measured window.
- **One store setup.** PostgreSQL 16 runs with `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `shared_buffers=1GB`, `max_wal_size=4GB`, `checkpoint_timeout=30min` and `pg_stat_statements` (`track=top`). The harness checks durability and records the WAL segment size for each new PostgreSQL store. The default is 16 MiB. Use `--wal-segment-mb 256` in a separate output directory to isolate the cost of creating segments. This passes `--wal-segsize` to the disposable cluster's `initdb`. Use `--warm-wal` separately to measure a store with 16 MiB segments available for reuse. It sets `min_wal_size=512MB`, forces 24 segment switches before the workload and checkpoints the disposable store. The startup cost is outside the measured window. A resumed run must use the original storage settings. A `CHECKPOINT` runs before every cell so no cell pays for another cell's dirty pages. Restate runs with the replicated loglet and log-server WAL fsync on; compare.py checks this against `restate-server --dump-config` run with the exact environment of the measured containers.
- **CPU on both sides of the store.** `store_cpu_ms_per_job` is the store container's CPU over the timed window: the PostgreSQL container's own cgroup counter (read through `pg_read_file`, so every engine is measured by the same query) or the `restate-server` process. `worker_cpu_ms_per_job` is the worker or driver process's CPU over the same window (for Restate's Go arms, the driver plus the SDK endpoint). `db_ms_per_job` (statement time from `pg_stat_statements`) stays as a diagnostic; it counts lock waits as time and is not CPU. Warp runs upstream code, so its store CPU is read around the whole process (an upper bound that includes its seeding) and its worker CPU is left blank.
- **One fsync metric.** `wal_syncs_per_job` is `pg_stat_wal.wal_sync` per job for every PostgreSQL engine and `restate_rocksdb_wal_synced_total` per job for Restate. `commits_per_job` (`xact_commit`) stays for the PostgreSQL engines and is blank for Restate.
- **Pinned, matched CPUs.** The store container runs on `--store-cpus` (default `0,1`, `--memory=4g`); on rootless Podman without `cpuset` delegation, `compare.py` applies `--cpus=N` plus host `taskset -apc`. Every worker, driver and SDK endpoint runs under `taskset` on `--worker-cpus` (default `2-5`), with `DOTNET_PROCESSOR_COUNT` and `GOMAXPROCS` set to that CPU count. Record the host with each session: compare.py writes `host.json` (40-char `bifrost_commit` SHA, `git describe`, `pg_test_fsync` single-8 KiB write calibration on the PostgreSQL data volume, lscpu, kernel, disk, runtimes, load average, CPU sets, seed, rounds).
- **Repeats.** `--repeats N` runs N interleaved rounds. Each round shuffles the engine order (seeded, recorded in `host.json`) and gives every PostgreSQL engine block a fresh PostgreSQL container. `summary.csv` reports the median of each cell with its minimum, maximum and spread, and flags a cell whose runs split into two clusters. Use an odd number of rounds.

## Workloads

- **Dispatch drain** (every arm below): a preloaded or parked backlog of empty jobs, timed to the last durable completion.
  - After timing, Bifrost checks for one durable success per measured invocation. Hosted warm-ups count toward the final intent count in the measured pool. The separate preparation pool does not. Drain and paced cells fail if a lease, reservation, open work row, shard recovery row or pool, tenant, shard or key counter remains active. These checks require the combined schema from migration 0037 onward.
- **Completed workflows/s** measures three sequential durable steps per successful workflow under **live submission** across every engine (Bifrost Embedded, Bifrost.Server, Restate Go, DBOS Go, and Inngest): the clock starts before submitting all `N` workflows and stops when all `N` reach durable terminal success. Each cell uses a fresh database/store and excludes warm-up runs. Embedded Bifrost uses the generated three-dispatch service, 16 producers and the in-process supervisor (`AddAllRoles` and `IWorkflowRunClient` with the default workflow store and connection pool). The census verifies successful kernel runs and rejects unexpected run documents. Set `BIFROST_BENCH_WORKFLOW_KERNEL=0` to exercise the document path or `1` to request the kernel explicitly. HTTP/2 checks the server’s successful run count after the dispatcher drains.
  - For [qualification](../../../docs/architecture/benchmarks/PERFORMANCE.md#postgresql-dispatch-and-completed-workflows), use `--bifrost-workflow-depths 2048,20000 --bifrost-server-modes default,workflow --bifrost-server-workflow-depths 2048,20000 --repeats 5`. Compare each depth separately. `BENCH_SUPERVISOR_POLL_MS` overrides the embedded 10 ms poll for diagnosis.
  - Bifrost workflow CSVs and `unified.csv` carry `completed_workflows`. In `summary.csv`, use `completed_workflows_per_s_median`, `completed_workflows_per_s_min` and `completed_workflows_per_s_max` for verified cells. A mismatch with submitted runs invalidates the result. Rows without verified counts leave those fields empty. Generic `drain_per_s_*` and derived `steps_per_s_median` remain available for historical and external comparisons.
- **Paced latency** (`--latency-rates`, default `100,1000,4000`): each engine's headline arm under open-loop arrivals for a 3 s ramp plus `--latency-seconds` (default 20). A producer wakes every 5 ms and enqueues every job that has come due through the engine's normal enqueue API; job `i` is due at `start + i / rate`, and its latency counts from that due time to the store's durable completion timestamp, so a slow enqueue or a growing queue counts against the engine. Bifrost also records handler entry, which separates dispatch delay from completion batching. A cell is `saturated` when the engine completed slower than jobs arrived or its median latency doubled across the window; its percentiles describe a queue, not the engine, and are not ranked. Arms: Bifrost `hosted` loop (`Relaxed`, `Fifo`, `KeyedRelaxed`) with a `pg_notify` wake in each arrival commit; `restate-latency` (default service, completion from `sys_invocation.completed_at`); `dbos-latency` (`dbos-default` queue, `workflow_status.updated_at`); `tickerq-latency` (`AddBatchAsync`, `ExecutedAt`); `hangfire-latency` (`BackgroundJobClient.Create`, eight at a time, `Succeeded` state). Per-job rows go to `latency/`; `latency.csv` has one row per cell and round, `latency-summary.csv` the median across rounds.

## Arms

Every engine has a vendor-default arm and arms matched to Bifrost's in-flight limits (4, 32, 128).

| Engine | Arms | Notes |
|---|---|---|
| Bifrost | `default`, `hosted`, `cold`, `strict4`, `window32` (plus `hosted128`, `window20`, `window64`, `asyncgrant` by name) × `Fifo`, `Relaxed`, `KeyedRelaxed` | `default` is `options: null`. `cold` creates a new data source and prepares nothing before the clock. `asyncgrant` weakens claim durability, so the default set leaves it out. |
| Restate | `restate-default`, `restate-default-p4`, `restate-strict4`, `restate-w32`, `restate-w128`, `restate-keyed-rules`, `restate-go-default`, `restate-go-default-p4`, `restate-go-keyed-rules`, `restate-go-workflow` | `-p4` sets `RESTATE_DEFAULT_NUM_PARTITIONS=4` (default 24), sized to the 2-CPU store. Both the community .NET SDK (`Restate.Sdk` 0.5.0) and the official Go SDK (`restatedev/sdk-go` v1.2.0, `RestateGoBench/`) run with logging disabled and `BENCH_HTTP2_MAX_STREAMS=1024`. `restate-workflow` (.NET 0.5.0) is excluded from the default workflow set because `Restate.Sdk` 0.5.0 returns from `ctx.Run` on `FlushAsync` without awaiting `RunCompletionNotification` (pipelining steps with no per-step durability barrier); `restate-go-workflow` is the authoritative Restate workflow arm. The event span reads `sys_invocation.completed_at`. |
| DBOS | `dbos-default`, `dbos-local-w4`, `dbos-local-w32`, `dbos-keyed-local`, `dbos-keyed-poll10` (`dbos-keyed` by name) | Official Go SDK, one executor per cell, pgx pool of 128 (`pool_max_conns`). DBOS has no official .NET SDK. |
| TickerQ | `tickerq-default`, `tickerq-live`, `tickerq-strict4`, `tickerq-w32`, `tickerq-w128` | Matched arms change only `MaxConcurrency`. TickerQ's scheduler sleeps `MinPollingInterval` (default 1 s) before running due work; the default arms keep that vendor default. |
| Hangfire | `hangfire-default`, `hangfire-strict4`, `hangfire-w32`, `hangfire-w128` | `QueuePollInterval` is 50 ms (default 15 s), because workers poll only while their queue is empty. The default arm keeps `WorkerCount` unset (`min(5 × processors, 20)`). |
| Bifrost server, portable | `bifrost-server-portable`, `bifrost-server-approval`, `bifrost-server-signal`, `bifrost-server-crosspool`, `bifrost-server-tsworker`, `bifrost-server-mtls` | One published format 4 program, planned by the server. `portable`: three dispatches. `approval`: a dispatch, an approval that the harness decides, a dispatch. `signal`: a dispatch, a signal wait that a signal ends, a dispatch. `crosspool`: a dispatch in the default pool and one in the served pool `alt`. `tsworker`: the jobs of `portable` run on a worker of the TypeScript SDK in Node 22 or 24 (`BifrostServerBench/portable-arms.mjs`, built SDK in `contracts/sdk/dist`, `BIFROST_BENCH_NODE` names the node binary). `mtls`: the jobs of `portable` with a client certificate from the server and a required certificate at the worker. The first 32 runs of each cell warm the arm. Select with `--bifrost-server-modes portable,approval,...` or `portable-all`; the depths come from `--bifrost-server-workflow-depths`. |
| Warp | `warp-dispatcher`, `warp-dispatcher-prefetch` × `w4`, `w10`, `default` (20 workers) | Upstream `Warp.Comparison`, same PostgreSQL container and `CHECKPOINT` per run. |

### Parity preflight invariants

Before Round 1 starts, `compare.py` runs fail-closed parity checks and records the verdict in `host.json["parity_preflight"]`:

- **Step durability barrier (`BarrierProbe`):** Every selected workflow arm (`bifrost-workflow`, `bifrost-server-workflow`, `dbos-workflow`, `restate-go-workflow`, `inngest-workflow`, and `restate-workflow` if requested) executes a two-step probe to verify that the server has acknowledged step 1 before step 2 starts. The PostgreSQL probes read the backing store inside step 2. The Inngest probe checks that step 2 starts in a later HTTP request. Any arm that pipelines steps without a server commit barrier fails preflight (and is rejected by `qualify.py` and `postgres-dispatch-site-data.py`).
- **Quiet workers:** Every endpoint runs with steady-state logging suppressed (`ClearProviders()`, `slog.DiscardHandler`, or `slog.LevelError`). `RestateGoEndpoint` counts `stdout`/`stderr` bytes after startup and fails any cell that emits steady-state log output.
- **Matched HTTP/2 concurrency and CPUs:** `compare.py` passes `BENCH_HTTP2_MAX_STREAMS=1024`, `DOTNET_PROCESSOR_COUNT`, and `GOMAXPROCS` uniformly to all endpoints and verifies the `/preflight` handshake before measuring.
- **Cross-SDK work equivalence:** `write_summary_csv` asserts that paired same-engine SDK arms (`restate-default` vs. `restate-go-default`, `-p4`, `-keyed-rules`) commit equivalent storage operations and WAL bytes per job (within 5%).

### What the numbers do not cover

- **Crash windows differ.** A PostgreSQL engine's completion is durable when its transaction commits. Restate redelivers an invocation whose completion the server has not acknowledged, so a crash can re-run a handler; the PostgreSQL engines can too, within their lease. No arm measures recovery.
- **`DrainAsync` is a bounded drain.** Bifrost's `default` arms call `DrainAsync`, which runs until the pool is empty and returns. `hosted` measures the continuous `RunUntilCompletedAsync` loop that a service would run.

## Layout

- `BifrostBench/`: the Bifrost arms. Set `BIFROST_BENCH_TRACE=1` to print the statements each timed drain ran, `BIFROST_BENCH_TRACE_INNER=1` to include statements inside PL/pgSQL functions, and `BIFROST_BENCH_WAL=1` to print the physical WAL of the drain by record type (`pg_walinspect`).
- `BifrostServerBench/`: the HTTP/2 server arms. `PortableArms.cs` holds the portable arms, and `portable-arms.mjs` is the TypeScript worker of the `tsworker` arm. Run one arm alone with `dotnet BifrostServerBench.dll '<connection>' approval 64`. The store needs `pg_stat_statements` in `shared_preload_libraries`.
- `BifrostWorkflowBench/`: the Bifrost arm of the workflow workload (a generated three-step durable workflow under supervisor polling).
- `ExternalSchedulersBench/`: TickerQ and Hangfire (one child process per cell: warm, park, gate and count in one process) and the Restate driver. `--restate-env <mode>` prints the server environment for a Restate mode.
- `RestateGoBench/`: the official-Go-SDK Restate endpoint, driven by `ExternalSchedulersBench` through its control port.
- `DbosBench/`: the DBOS arms (Go 1.26+).
- `Shared/`: the CPU reader and the open-loop latency producer the .NET benches compile in (`DbosBench/cpu.go` and `DbosBench/latency.go` are the Go equivalents).
- `compare.py`: runs the session and writes `<engine>.r<round>.csv`, the merged `<engine>.csv`, `warp/*.json`, `unified.csv`, `summary.csv`, `latency/`, `latency.csv`, `latency-summary.csv` and `host.json`.

## Inngest

Add `--inngest-modes inngest-live,inngest-workflow,inngest-latency` to a source run for the full randomized matrix. Each mode also works alone. The default is `none`. The harness needs Linux host networking, Node.js 20+ and npm. It installs the locked dependencies in `InngestBench/` with lifecycle scripts disabled. Prebuilt bundles omit this worker.

Run just the Inngest smoke test from the repository root with

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/inngest-smoke \
  --inngest-modes inngest-live,inngest-workflow --depths 64,128 --repeats 1 \
  --bifrost-modes none --bifrost-server-modes none --external-modes none \
  --restate-modes none --dbos-modes none --latency-rates none --skip-warp
```

Each arm gets a fresh [self-hosted Inngest](https://www.inngest.com/docs/self-hosting) 1.57.0 server, PostgreSQL history store and Redis queue with append-only persistence and `appendfsync always`. They share the store CPUs. The SDK (4.28.0), event producer and HTTP handler share a Node process on the worker CPUs. The shared client sets `checkpointing: false` so the server schedules each step in a separate request. This applies to probes, nested functions and measured workflows. Each depth reuses the warmed process and stores. The harness records the image digests and SDK version in `host.json`.

- `inngest-live` warms up with 200 jobs and measures one handler per event. Compare its timing with `tickerq-live`. Parked backlog arms exclude submission time.
- `inngest-workflow` warms up with 64 runs. Each run increments a value in three sequential `step.run` calls. Like the live Bifrost workflow arms, the timer includes submission and terminal confirmation.
- `inngest-latency` uses the shared 5 ms producer tick and three-second ramp. Each job is due at its original position in the offered stream, including when submission falls behind. The recorded times use SDK handler entry and the matching terminal history row in PostgreSQL. Each measured window defaults to 20 seconds at 100, 1,000 and 4,000 jobs per second. Keep saturated rows in the results. The worker waits for every durable finish.

For the two drain modes, timing begins at the first SDK send after a checkpoint. The producer awaits each batch of up to 100 events. After all handlers return their results, the worker polls PostgreSQL at 5 ms intervals for the exact run IDs, successful status and expected output. Warm-up runs and earlier depths cannot satisfy that check. A failed block appears in `host.json`. Check it before interpreting `summary.csv`. CPU and database cost columns are blank because PostgreSQL alone accounts for only part of the work. These trials do not simulate crashes.

## Full seven-engine qualification

Run on a clean source checkout with four dedicated logical CPUs. Choose CPU sets that match the host's physical cores. Keep other activity off the host for release comparisons. Use a fresh output directory and retain it even if a block fails. For development runs, report any concurrent disk, memory or CPU load.

```sh
bench=verification/benchmarks/postgres-dispatch
revision=$(git rev-parse HEAD)
python3 "$bench/compare.py" /tmp/dispatch-qualification \
  --engine podman --store-cpus 4,5 --worker-cpus 6,7 --seed 587 --repeats 5 \
  --depths 64,2048,20000 --bifrost-modes default,hosted,hosted128,cold,strict4,window32 \
  --bifrost-server-modes default,keyed,workflow \
  --inngest-modes inngest-live,inngest-workflow,inngest-latency
python3 "$bench/qualify.py" /tmp/dispatch-qualification "$revision"
```

The final check requires every selected engine, workload, rate and round. It checks the original sequence of measured Inngest arrivals after each ramp and rebuilds both latency reports from the per-job files for every engine. A saturated round remains in the results. Report the achieved rate and number of saturated rounds alongside the offered load. Do not rank saturated latency as steady-state performance. The check leaves the session and published site unchanged.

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

## Reproduce the Azure qualification

Use an empty results directory per revision. Keep the VM exclusive during measurement, including setup, storage calibration and profiling. The 2026-12-11 host used four physical cores with SMT. Verify the topology against `lscpu -e=CPU,SOCKET,CORE` before using these CPU lists. For Docker use the disposable data disk for Docker's data directory. The root filesystem in `host.json` can differ from that mount.

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py results/candidate \
  --engine docker --dotnet "$PWD/runtime/dotnet" --prebuilt pkg2/candidate \
  --store-cpus 0,2 --worker-cpus 4,6 --seed 525 --repeats 5 \
  --bifrost-server-modes default,keyed,workflow \
  --bifrost-modes default,hosted,cold,strict4,window32,hosted128
```

For `e9d5dd90f9150188a48677b206b167391c530c72`, the v4.2.0 qualification commit, use the pre-sync drivers from `064aed33` in a separate release directory and `--bifrost-server-modes default,workflow`. That server lacks the selectable keyed path. Build its driver with `HISTORICAL_SERVER`, omit the later `UseInsecureDevelopmentDefaults` call and use the two-argument principal constructor in the embedded driver. Leave the durable stop conditions in place. Both builds use the same external drivers.

A prebuilt directory holds one subdirectory per .NET driver named for the project, each with the full Release output, the two executable Go drivers `DbosBench` and `RestateGoBench`, and `warp/src/benchmarks/Warp.Comparison/bin/Release/net10.0/`. Its `build.json` has `commit`, `description`, `go`, `warp` and a `sha256` object mapping every other relative file name to its lowercase SHA-256. Verify the archive checksum before using the manifest. Without `--prebuilt`, the harness builds from source.

BifrostBench runs explicit drain modes in the order supplied, ignoring case and keeping the first occurrence of each mode. Unknown modes fail the run. For paired rounds reverse the list in alternate rounds (for example, `hosted,hosted128` then `hosted128,hosted`) and verify the order in the raw CSV. The `all` selection keeps the standard order and exclusions.

The hosted defaults use the worker count derived from the worker CPU set and a prefetch of 31. The `hostedDI` arm resolves the dispatcher from dependency injection. The `hosted2x31`, `hosted4x15`, `hosted2x63` and `hosted128` arms explicitly set workers and prefetch. The last uses 4 × 31. The pool limit is 128. Use `--bifrost-latency-modes` to select the same configurations for scheduled arrivals. Run `sweep128,sweep192,sweep256` separately with pool capacity 256. Each SQL batch remains capped at 128.

Select keyed mode explicitly on the combined stack. The default selection of `default,workflow` also works with older server drivers. The HTTP/2 keyed arm uses a dedicated benchmark registration, a tenant-rotation pool and an eight-key round robin. It keeps the same SDK worker and verifies the cap of 32 per key, the total of 128 and successful completions from the database. The ordinary server keeps its FIFO registration. The HTTP/2 fairness result applies to a preloaded drain. Warp has no paced or three-step driver. TickerQ and Hangfire have no three-step driver in this matrix.

### Investigate storage without changing a customer database

On an isolated Azure VM, `--store-data-dir /mnt/bench` places calibration and every PostgreSQL cluster in separate temporary subdirectories on the chosen disk. Create the parent directory first. Omit the option for container volumes. The dispatch control uses `--wal-compression off`. The kernel comparison uses `lz4`. Keep the same compression and disk across both arms. The harness records the settings and rejects a changed setting on resume.

On the disposable VM, use `wal_probe.py` for the diagnostic timeline. The probe samples PostgreSQL WAL and checkpoint counters, logs the segment at each sample and records the producer clock alongside the job file. For runs longer than two minutes it also samples segment inodes. A continuous run needs enough space for all intents, indexes and the final per-job export.

```bash
python3 verification/benchmarks/postgres-dispatch/wal_probe.py results/sustained \
  --dotnet "$PWD/runtime/dotnet" --dll "$PWD/pkg2/candidate/BifrostBench/BifrostBench.dll" \
  --store-cpus 0,2 --worker-cpus 4,6 --rates 4000 --seconds 5400 --burst \
  --segments 192 --min-mb 4096
```

The reserve check starts at the current WAL insert position and requires full-sized consecutive files. Old files behind the writer do not qualify. The current segment counts as one and may be partly full. The settings above were sufficient for preparation on the Lane A VM. They do not guarantee reuse over the entire run. Check `postgres.txt` for the verified count, actual retained bytes and preparation seconds, then inspect `segments.txt` for reuse across checkpoints.

For short screens use 20 seconds, omit `--burst`, and compare `--rates 4000` with `--rates 1000,4000`. Omit the reserve flags for fresh WAL. Use `--segments 24 --min-mb 512` to reproduce `--warm-wal`. Use `--segment-mb 256` only for a fresh diagnostic cluster. The burst is three seconds at twice the offered rate, followed by drain. Its timestamps and interval summaries are separate from the 90-minute window. A completion timestamp comes from the durable outcome after the run has committed. It can precede the time a client learns of commit.

Run the file-only report tests with `python3 -m unittest discover -s verification/benchmarks/postgres-dispatch`. Refresh site data only from a complete candidate session using `python3 scripts/benchmarks/postgres-dispatch-site-data.py results/candidate`.
