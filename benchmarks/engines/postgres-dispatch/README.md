# Durable Dispatch Comparison Suite

Reproducible durable-dispatch benchmark that drains the same backlog through Bifrost `PostgresWorkDispatcher` and through **Restate 1.8.1**, **DBOS Transact 1.10.0**, upstream **Warp**, **TickerQ 10.3.0** and **Hangfire 1.8.25** (`Hangfire.PostgreSql` 1.21.1). Each job is an empty handler whose completion is durable. The suite measures how fast each engine turns a backlog into durable completions, and what it writes to do it.

The optional [Inngest comparison](#inngest) measures live submissions for single handlers and three-step workflows.

[Suites A to D](#suites-a-to-d) compare whole workflows, waits, stress and subsystems. They follow [CONTRACT.md](CONTRACT.md) and not the rules on this page. No suite session has qualified yet, and the suite figures of 2026-12-24 are [withdrawn](../../../docs/architecture/benchmarks/2026-12-24-suite-a-nonlinear-baseline.md).

Sections: [baseline contract](#the-shared-contract), [layout](#layout), [suites](#suites-a-to-d), [suite session on a dedicated host](#suite-session-on-a-dedicated-host), [limits of the suites](#limits-of-the-suites), [Azure VM](#run-on-an-azure-vm).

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
- **Pinned, matched CPUs.** The store container runs on `--store-cpus` (default `0,1`, `--memory=4g`, and 8 GB in the suites); on rootless Podman without `cpuset` delegation, `compare.py` applies `--cpus=N` plus host `taskset -apc`. PostgreSQL uses the network of the host and listens on a free port of 127.0.0.1. Every worker, driver and SDK endpoint runs under `taskset` on `--worker-cpus` (default `2-5`), with `DOTNET_PROCESSOR_COUNT` and `GOMAXPROCS` set to that CPU count. Record the host with each session: compare.py writes `host.json` (40-char `bifrost_commit` SHA, `git describe`, `pg_test_fsync` single-8 KiB write calibration on the PostgreSQL data volume, lscpu, kernel, disk, runtimes, CPU sets, seed, rounds, and for each round the CPU topology, the load and a short fsync probe).
- **Repeats.** `--repeats N` runs N interleaved rounds. Rounds come in pairs: a random order of the engines and then its reverse (seeded, recorded in `host.json`). Each round gives every PostgreSQL engine block a fresh PostgreSQL container. `summary.csv` reports the median of each cell with its minimum, maximum and spread, and flags a cell whose runs split into two clusters. Use an odd number of rounds.

## Workloads

- **Dispatch drain** (every arm below): a preloaded or parked backlog of empty jobs, timed to the last durable completion.
  - After timing, Bifrost checks for one durable success per measured invocation. Hosted warm-ups count toward the final intent count in the measured pool. The separate preparation pool does not. Drain and paced cells fail if a lease, reservation, open work row, shard recovery row or pool, tenant, shard or key counter remains active. These checks require the combined schema from migration 0037 onward.
- **Completed workflows/s** measures three sequential durable steps per successful workflow under **live submission** across every engine (Bifrost Embedded, Bifrost.Server, Restate Go, DBOS Go, and Inngest): the clock starts before submitting all `N` workflows and stops when all `N` reach durable terminal success. Each cell uses a fresh database/store and excludes warm-up runs. Embedded Bifrost uses the generated three-dispatch service, 16 producers and the in-process supervisor (`AddAllRoles` and `IWorkflowRunClient` with the default workflow store and connection pool). The census verifies successful kernel runs and checks that the legacy coordinator table is absent. The benchmark uses the default kernel and rejects `BIFROST_BENCH_WORKFLOW_KERNEL=0`. HTTP/2 checks the server’s successful run count after the dispatcher drains.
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

- **Crash windows differ.** A PostgreSQL engine's completion is durable when its transaction commits. Restate redelivers an invocation whose completion the server has not acknowledged, so a crash can re-run a handler; the PostgreSQL engines can too, within their lease. The baseline arms do not measure recovery. `crash-takeover`, `memo-replay` and `cell-crash` of [Suites A to D](#suites-a-to-d) kill a worker or a cell.
- **`DrainAsync` is a bounded drain.** Bifrost's `default` arms call `DrainAsync`, which runs until the pool is empty and returns. `hosted` measures the continuous `RunUntilCompletedAsync` loop that a service would run.

## Layout

- `BifrostBench/`: the Bifrost arms. Set `BIFROST_BENCH_TRACE=1` to print the statements each timed drain ran, `BIFROST_BENCH_TRACE_INNER=1` to include statements inside PL/pgSQL functions, and `BIFROST_BENCH_WAL=1` to print the physical WAL of the drain by record type (`pg_walinspect`).
- `BifrostServerBench/`: the HTTP/2 server arms.
  - Baseline: `Program.cs`, and `PortableArms.cs` for the portable arms. `portable-arms.mjs` is the TypeScript worker of the `tsworker` arm. Run one arm alone with `dotnet BifrostServerBench.dll '<connection>' approval 64`. The store needs `pg_stat_statements` in `shared_preload_libraries`.
  - Suites: `SuiteProgram.cs` writes one portable format 4 program for each workload. The server decides on the forks, waits, retries and compensations, and the worker only runs the steps. `SuiteCrash.cs` runs the worker as a process that the driver kills. `SuiteDMultiCell.cs` starts each of the two cells as a process.
- `BifrostWorkflowBench/`: the embedded engine. Baseline: the generated three-step workflow under supervisor polling. Suites: the embedded arms of A, B, C and of the memos (`Suite*Flows.cs` holds the graphs, `Suite*Arms.cs` the cells and `SuiteCrash.cs` the cells that kill a worker).
- `BifrostWolverineBench/`: the two transport arms of `tx-admit-emit`, Wolverine and RabbitMQ. They are separate because the embedded driver must not load Wolverine. The RabbitMQ arm starts its own broker.
- `BifrostSubsystemsBench/`: `agent-stream` and `vector-search`, with the Npgsql control arms.
- `ExternalSchedulersBench/`: TickerQ and Hangfire (one child process per cell: warm, park, gate and count in one process) and the Restate driver of the baseline and of the suites (`RestateSuite.cs`, `RestateCell.cs`, `RestateWorkload.cs`). `--restate-env <mode>` prints the server environment for a Restate mode.
- `RestateGoBench/`: the official-Go-SDK Restate endpoint, driven by `ExternalSchedulersBench` through its control port. `suite_flows.go` holds the handlers of the suites.
- `DbosBench/`: the DBOS arms (Go 1.26+). `suite_flows.go` holds the workflows of the suites, and `suite_crash.go` the cells that kill a worker.
- `InngestBench/`: `bench.mjs` for the baseline modes, `suite.mjs` for the suites. `suite-worker.mjs` is one process of a worker, which has one for each worker CPU, and `workloads.mjs` holds the functions.
- [`Shared/`](Shared/README.md): the .NET library of the suite drivers, and the CPU reader and open-loop producer of the baseline (`DbosBench/cpu.go` and `DbosBench/latency.go` are the Go equivalents).
- `CONTRACT.md`, `profile.json`, `matrix.json` and `suite_schema.py`: the rules, the settings, the arms and the checks of Suites A to D.
- `qualify.py`: checks a finished session. `ab.py`: compares two builds of Bifrost.
- `test_*.py`: the harness tests. They need no container and no engine. `test_stub_driver.py` stands in for the drivers.
- `compare.py`: runs the session and writes `<engine>.r<round>.csv`, the merged `<engine>.csv`, `warp/*.json`, `unified.csv`, `summary.csv`, `latency/`, `latency.csv`, `latency-summary.csv` and `host.json`.

## Suites A to D

| Suite | Workloads |
| --- | --- |
| A | Fork and join, branch and loop, saga, retry, compensation |
| B | Durable sleep, signals, approval, transactional start and outbox |
| C | Noisy neighbour, payload size, run search, schedules, worker crash |
| D | Memoized steps, agent stream, vector search, two-cell routes |

`profile.json` has the settings and depths, and `matrix.json` has the arms of each engine or the reason why an engine has none. No command-line option changes a value of a cell.

Both CPU columns follow the CPU sets and not the products:

- `store_cpu_ms_per_unit` covers all processes on the store CPUs: the store, and the engine server if the engine has one (`bifrost-server`, Restate, Inngest).
- `worker_cpu_ms_per_unit` covers all worker processes. It contains the load generator where the driver shares a process with the worker. These are the arms of the engines `bifrost`, `bifrost-server` and `dbos` in `matrix.json`. The exceptions are `crash-takeover`, `memo-replay` and the two-cell entries, whose workers are separate processes. The workers of the Restate and Inngest arms are always separate processes. Do not compare worker CPU between these two groups.

### Run a session

Use a clean checkout and a directory on the disk under test:

```bash
bench=benchmarks/engines/postgres-dispatch
python3 "$bench/compare.py" /tmp/suites --suites suite-a,suite-b,suite-c,suite-d --repeats 5 \
  --engine docker --store-cpus 0,2 --worker-cpus 4,6 --store-data-dir /mnt/bench --block-cooldown-seconds 10
```

The CPU sets of this page fit a host on which CPU 0 and 1 are the two threads of one core. Look at `lscpu -e=CPU,CORE` first.

For a session that you want to publish, follow [Suite session on a dedicated host](#suite-session-on-a-dedicated-host).

- `--suites` takes `baseline`, `suite-a` to `suite-d` and `all`. The default is `baseline`.
- `--block-cooldown-seconds 10` lets the disk and the CPU recover equally before each block. The last 2 s of the pause are the load sample of the block, so the pause is never shorter than that. Use the same value for all sessions that you publish.
- `--store-data-dir` is required. All stores of all engines are bind-mounted below it, Restate, RabbitMQ and the Redis of Inngest included.
- `--profile smoke` uses small depths and short windows. It is a functional check. Its numbers mean nothing.
- `--workloads fork4,approval` and `--suite-engines bifrost,restate` select a part of the matrix. A workload always runs all its cells, and no option selects one depth. Such a session cannot qualify.
- `--vector-image` names the PostgreSQL image for the vector workloads. It must have the major version of `--pg-image`.
- Inngest needs a source checkout, so `--prebuilt` works only with `--suite-engines` values that leave it out.

Before round 1 each driver runs `suite-probe`. The session stops if an arm does not prove its step durability barrier or if a driver applies a value that differs from the profile. `--allow-unverified-barrier` continues and marks the session as diagnostic.

A block is one workload on one engine and driver. Rounds come in pairs: a random order of the workloads, of the engines in a workload and of the cells in a block, and then the reverse of that order. So a drift of the host in a pair hits each arm from both sides. A block fails if the driver exits with an error, passes `cell_timeout_s` for its cells, or writes rows that break a rule of the contract. A row also fails if its throughput is higher than its own step delays permit. The harness then stops all processes and containers of the block, moves its files to `failed/`, records the reason in `host.json` and continues. The session ends with exit code 3 if a block failed. It ends with exit code 4 if no block failed, but a `standard` session cannot qualify because of its host.

The harness gives each cell the same conditions:

- **New process and new store.** Each cell runs in a new driver process with a new PostgreSQL container and an empty data directory. A plain start with `initdb` takes about one second, so the harness keeps no template. `suites/<block>/<cell>.postgres.txt` records the settings, and the WAL segments and the WAL position at the start of the cell. All probes of a driver share one container.
- **No proxy.** All servers use the network of the host and a free port of 127.0.0.1.
- **Fixed drivers.** After the builds the harness copies each driver to `drivers/` in the output directory (about 300 MB for all engines) and runs it from there. It compares the SHA-256 hashes after each round and stops if a file changed.
- **Clean environment.** A driver gets the search path, the home directory, the proxy and certificate settings, the paths of Go, .NET and Node, and the `BENCH_` variables. It does not get `NODE_OPTIONS`, `PG*`, `ASPNETCORE_*`, `Logging__*`, `OTEL_*`, `LD_*` or `MALLOC_*`. The Go drivers are built with `GOENV=off`, so a flag from `go env -w` has no effect, and `go_builds` in `host.json` records the build settings that the linker wrote into them. Each process of a driver carries a mark in its environment, and the harness stops each marked process after the call. A child that a driver starts on the store CPUs is found in the same way.

### Resume a session

Run the same command with `--resume-from-round N`, where `N` is the first round to repeat. The harness keeps each clean round and refuses an `N` that names one. It repeats the others in their original order. A round is clean if it finished with no failed block and, in a `standard` session, if its recorded host samples break no limit of the [gate](#qualify-a-session). The results of a round have no influence on this, so you cannot repeat a round because you do not like its numbers. The files of a repeated round move to `superseded/`, so a round cannot disappear: `host.json`, `qualify.py` and the published provenance list each resume and each replaced round with its reason.

A resume uses the copy of the drivers and the image digests of the first run. The copy still runs on the .NET and the Node.js of the host. So a resume is refused if one of these values changed, and the message names it:

- an option, the commit, a driver, the profile, the matrix or a recorded environment variable
- the .NET runtimes (`dotnet --list-runtimes`), the version of Node.js, the kernel or the version of the container runtime
- the CPU model, the number of CPUs or the memory in whole GiB
- the model, the size or the file system of the store disk. The name of its device can change with a restart, so it is recorded and not compared.

Do not upgrade packages on the host between the first and the last round.

A resume first removes the containers and the `store-<session>-*` and `driver-<session>-*` directories that a killed run of the same session left. It does not touch those of another session. Do not start it while the first run still works.

### Read a session

| File | Content |
| --- | --- |
| `suite-cells.csv` | Each row of each round, with `barrier_verified` |
| `suite-summary.csv` | The median, minimum and maximum of each cell |
| `suite-comparisons.csv` | Bifrost against each other engine in the same topology bucket |
| `suite-verdicts.csv` | The number of verdicts, and how many would be wrong by chance if no real difference existed |
| `suite-exclusions.csv` | Each engine without an arm, and the reason |
| `suites/` | The raw rows, logs, cells and PostgreSQL settings of each block |
| `drivers/` | The copy of the drivers that ran |
| `failed/`, `superseded/` | The files of failed blocks, and of rounds that a resume repeated |
| `host.json` | The revision, host, disk, images, driver hashes, order, resumes, failures, the fit of the host at each round, the load before each block, the SHA-256 of each file in `suites/`, preflight verdicts and the settings that a resume must repeat |

In `suite-comparisons.csv` a ratio above 1 means that `arm` is better than `against`, also where a lower value is better. `low` and `high` are the interval of the paired ratios. The verdict is `better` or `worse` only if the interval excludes 1 and the median effect is at least `min_effect`. Five rounds are the minimum, and with five or seven rounds all of them must agree. `no comparison in this bucket` marks an engine that has no rival with the same topology. Inngest is alone in its bucket in each entry, so it has no verdict. `no ratio` marks a pair of an open load in which an arm was saturated, and the verdict names that arm.

Each verdict stands alone. The interval covers 93.75%, so about one verdict in 16 is wrong by chance if no real difference exists. `suite-verdicts.csv` states the number for the session, and so does the site. The real number is lower, because a verdict also needs the median effect.

### Qualify a session

```bash
python3 "$bench/qualify.py" --suites /tmp/suites "$(git rev-parse HEAD)"
```

The gate prints each error and exits with code 1 if there is one. It accepts only a finished session at that clean commit with the `standard` profile, all workloads and engines of its suites, an odd number of at least `min_rounds` rounds and no failed block. It prints each resume and each replaced round. A profile can ask for more than the floors `FLOORS` and `SAMPLE_FLOORS` in `suite_schema.py`, and not for less: a commit that lowers `min_rounds` to 1 has no session that qualifies. The site build applies the same floors. The switches `--wal-compression`, `--wal-segment-mb` and `--warm-wal` need their defaults. It reads `profile.json` and `matrix.json` from the commit, checks each raw row again and rebuilds the reports, which must have the same bytes. Each `suites/<block>.r<round>.csv` must have the SHA-256 in `host.json` and hold exactly the rows of the `*.rows.csv` files in its block directory, for the cells in the `*.cells.json` files beside them. These cells must be those of the matrix and the profile. This finds accidents and simple edits, and not a person who changes all files together. The two Go drivers must have the settings of a plain `go build -trimpath`.

The gate also checks the host: its memory, its state at the start of each round, and its load before each block:

| Check | Limit |
| --- | --- |
| CPU sets | All CPUs exist. The stores and the workers have two physical cores each and share no core. |
| Pinning | Cgroup `cpuset` for each container. The fallback of rootless Podman does not qualify. |
| Memory | At least two times `store_memory_gb` and 8 GB for the drivers and the system, so 24 GiB with this profile. |
| Load | At most 0.5 busy CPUs in the 2 s before the round and in the 2 s before each block. The load average is recorded and not checked, because it still contains the round before. |
| Disk | The median fsync time of the slowest round is at most 1.5 times that of the fastest round. |

In a `standard` session `compare.py` waits up to 60 s longer before a round and before a block until the host is quiet. If the fsync time of a round differs too much from the finished rounds, it measures the disk a second time, and the second result counts. `host.json` keeps the first one as `first_fsync_usecs`. If the times still differ, the round farthest from the middle time is the one to repeat.

`compare.py` prints a warning if the memory or the disk of the host is not sufficient, before round 1, and if a round cannot qualify, as soon as a sample shows it. At the end it names each such round again and exits with code 4. Remove the cause and resume from the first of these rounds. You can stop the session for this or let it finish, because the later clean rounds stay. The gate does not see a program that starts in the middle of a block. The disk is not measured before each block, because the sample writes to the disk that has to recover. A smoke session runs on any host.

### Compare two builds

`ab.py --cells emb-fork4,srv-fork8:1024 --store-data-dir /mnt/bench` runs the same cells for two published builds. `emb-`, `srv-`, `sub-` and `wlv-` name the embedded, server, subsystems and Wolverine bench. `suite-a` to `suite-d` select every Bifrost cell of a suite. Each cell of the profile runs in its own driver call with a new store, in the balanced order from above, and gets its own result with the paired verdict. Suite cells use `wal_compression=off`, as a session does. Baseline cells use `lz4`.

### Suite session on a dedicated host

Use a host that runs nothing else, with at least four physical cores, 32 GB of memory and 60 GB free on a local SSD or NVMe disk. One round of the risky cells ran on 2026-12-27 on a machine with 4 cores and 16 GB, and no cell failed for lack of cores or memory. The largest store container used 4.2 GB without page cache, with a limit of 8 GB, and the processes of the largest driver used 1.5 GB. The gate needs at least 24 GiB. The rest is a reserve, so that the page cache of a store never competes with the driver. A store container gets no swap beside its memory limit. The largest store on disk was the history of `run-search` with 7.6 GB. Each cell deletes its store, so the disk needs the size of one store and the results. The host needs Linux with cgroup `cpuset` support (the RabbitMQ arm has no other way to pin its broker), Docker or Podman, .NET 10, Go 1.26+, Node.js 20+, Python 3.11+ and Git. Do not use the figures of a shared machine or of the `smoke` profile.

1. **Prepare.** Check out the revision to measure and keep the tree clean until the last session is finished. `lscpu -e=CPU,SOCKET,CORE` shows the topology. Choose two CPU sets that share no core. Create an empty directory on the local disk for `--store-data-dir`, and one outside the checkout for the results. Results inside the checkout make the tree dirty, and then the session cannot qualify. Git ignores only `results/` and `bench-results/` at the root, where `azure-gate.sh collect` writes.

   ```bash
   bench=benchmarks/engines/postgres-dispatch
   revision=$(git rev-parse HEAD)
   host=(--engine docker --store-cpus 0,2 --worker-cpus 4,6 --store-data-dir /mnt/bench --block-cooldown-seconds 10)
   sessions=$HOME/bifrost-sessions
   ```

2. **Probe.** Each session starts with `suite-probe` for each driver, and there is no option to run only the probe. A smoke round of all suites gives the probe and one short run of each arm.

   ```bash
   python3 "$bench/compare.py" /tmp/suite-smoke --suites suite-a,suite-b,suite-c,suite-d --profile smoke --repeats 1 "${host[@]}"
   ```

   Continue only if the exit code is 0. `suite_preflight.failures` in `host.json` names each arm without a proven barrier and each driver that applied another limit.

3. **Run the cells that can fail at full size.** The smoke profile does not reach these sizes. Run one round of them with the `standard` profile before you spend hours on a session. The command also runs the smaller cells of the same workloads.

   ```bash
   python3 "$bench/compare.py" /tmp/suite-risk --suites suite-a,suite-b,suite-c --repeats 1 \
     --workloads sleep-timers,noisy-neighbor,fork8,tx-admit-emit,payload-io-matrix,crash-takeover,run-search "${host[@]}"
   ```

   | Workload | What can fail | Longest cell of 2026-12-27, limit 930 s |
   | --- | --- | --- |
   | `noisy-neighbor` | The arms need about two thirds of the time limit. An arm that does not sustain the load is no failure, see step 4. | 626 s |
   | `sleep-timers` at 10,000 | All runs must be parked inside `lead_s`, or the cell fails. | 230 s |
   | `crash-takeover` | All worker processes and the checks share 300 connections of PostgreSQL. | 193 s |
   | `run-search` at 1,000,000 | The search must give `min_samples` pages in the window. The history needs 7.6 GB of disk. | 156 s |
   | `fork8` and `tx-admit-emit` at 1,024 | At least 90% of the depth must stay in flight. Slow start calls make `work_verified` false, and the block fails. | 96 s |
   | `payload-io-matrix` with 32 KB | The connections of embedded Bifrost need more than 4 GB of memory in the store. Random payloads need up to 6 GB of disk. | 46 s |

   The log of the driver in `failed/` has a line with the rule that failed.

   A failure here is a finding about the engine or the driver. Do not lower a value of the profile to pass. Fix the cause, or record an exclusion with its reason in `matrix.json`, and start again from a new commit.

4. **Run the session.** Five rounds are the minimum, and the number must be odd. With the profile of 2026-12-27 the load windows alone take about 90 minutes for each round of the four suites. Warm-ups, drains, seeding, index builds, the cooldown and the start of each new store come on top, and a closed cell with a window of 12 s takes 40 to 70 seconds in total. Plan about 7 hours for five rounds of Suite A, 6 for B, 9 for C and 4 for D, and up to 20 minutes for the probes at the start of each session. These are estimates: one round of the risky cells, `memo-write` and `memo-replay`, and one arm of `vector-search` ran on a small shared machine, and the other cells got the time of a similar one. No complete session of this profile has run yet.

   Some arms of `noisy-neighbor` do not sustain the load at full size. The FIFO, relaxed and keyed-relaxed pools of embedded Bifrost claim one run in each transaction, and a start waits for the same row of the pool, so the start calls are late. A session of Suite C keeps such an arm. It shows as `did not sustain` and has no ratio, the block does not fail, and the session can qualify. The tenant-cap arm of embedded Bifrost, which is ranked, sustained the load on a quiet host and failed once while other programs used the CPUs.

   You can run one suite for each session, because no verdict compares two suites.

   Run it under `tmux` or `nohup`, because it takes hours. If the terminal or the SSH connection of a session in the foreground closes, `compare.py` stops, removes its processes, containers and stores, and you must resume. `nohup` makes it ignore the closed terminal.

   ```bash
   mkdir -p "$sessions"
   nohup python3 "$bench/compare.py" "$sessions/suite-a" --suites suite-a --repeats 5 "${host[@]}" > "$sessions/suite-a.log" 2>&1 &
   tail -f "$sessions/suite-a.log"     # Ctrl-C ends only the tail
   ```

   To stop the session, send SIGTERM to `compare.py`. After SIGKILL its driver and containers can continue. A resume removes the containers and directories.

   Keep the output directory, also if a block fails. See [Resume a session](#resume-a-session).

5. **Qualify.** Exit code 0 is necessary for all further steps.

   ```bash
   python3 "$bench/qualify.py" --suites "$sessions/suite-a" "$revision"
   ```

6. **Publish the site data.** Do this after the last session, because the script changes a tracked file. It runs the same qualification and refuses a session that fails it. It replaces the published results of the suites in the session and keeps the others.

   ```bash
   python3 benchmarks/probes/suite-site-data.py "$sessions/suite-a" "$revision"
   ```

   Commit `benchmarks/site/src/data/suites.json` with a dated report in `docs/architecture/benchmarks/`. Take each statement about a difference from `suite-comparisons.csv`, name the revision and the host, and repeat the notes and exclusions of the workload. State the number of verdicts and how many would be wrong by chance.

After a change of `profile.json` or `matrix.json`, run `python3 benchmarks/probes/suite-site-data.py --plan`. The site then shows the new list of planned workloads. A test fails if the list is old.

### Limits of the suites

- **One host.** All processes and stores share one host and one loopback network. The two cells of Suite D are two processes and two databases on one PostgreSQL server. The entries do not show scaling over hosts.
- **Worker CPU is not equal between topologies.** `worker_cpu_ms_per_unit` contains the CPU of the driver where the driver shares a process with the worker. These are the embedded Bifrost arms (`bifrost-wf-*`, `bifrost-c1-*`, `bifrost-c3-*`, `bifrost-d1-*`, `bifrost-d2-*`, `npgsql-*`, `bifrost-wolverine-*`, `bifrost-rabbitmq-*`), the `dbos-*` arms and the `bifrost-server-*` arms. The Restate, Inngest and multi-cell arms have worker processes without the driver. The Inngest driver accepts each connection of the server and hands it to a worker process, so this part of the work is not in the column. In `crash-takeover` and `memo-replay` every arm has separate worker processes, and the column then has no driver CPU.
- **Placement of a server.** The server of `bifrost-server`, Restate and Inngest shares the store CPUs with its store, so these arms have fewer CPUs for the store and more for the handlers than an embedded engine. The topology buckets keep them apart. Compare the sum of both CPU columns before you explain a difference.
- **Gates in the workers.** The limits of Restate and DBOS also count runs that wait. Their arms keep the vendor default, which is no cap for a queue of DBOS, and a gate of the harness in the worker holds the step bodies at `max_executing_handlers`. A DBOS run of `tx-admit-emit` takes its place at the gate before its transaction begins. Only the queue of `noisy-neighbor` has caps, because they are the workload. In `memo-write` and `memo-replay` the gate holds the workflow code that contains the turns, because this code is the handler. `bifrost` and `bifrost-server` use the limit of the engine, and Inngest uses its concurrency cap.
- **Scope of the limit of 128.** The limit does not cover the same part of a step in each engine. A slot of `bifrost` and `bifrost-server` is held from the claim of a step to the commit of its result, so at most 128 steps are in claim, body and commit together. The gates of DBOS and Restate hold only the body and give the place back when the body returns. Any number of their runs can be in a start, a checkpoint or a commit at the same time. The limit is thus tighter for Bifrost. In a workload with short bodies, all slots can be taken while almost no body runs.
- **Signatures.** `bifrost-server` signs each dispatch and callback, because its production mode requires it. Restate does not require it and does not do it. With a signing key the product also turns off its duplex and fused step sessions. `bifrost-server-wf-fork4-unsigned` runs in development mode and shows the cost of both. `noisy-neighbor` and `drained-cutover` have more than one tenant, so their server also uses mutual TLS. Both are diagnostic.
- **End of a run.** No engine includes the commit that makes its own end timestamp durable, because each one takes the timestamp before that commit. The end of a DBOS run is the begin of its last transaction in whole milliseconds, so its latency can be about 1 ms too low. A difference of 1 ms between engines means nothing.
- **Settings of the stores.** PostgreSQL has settings for the size of the host: `shared_buffers` 1 GB, `max_wal_size` 4 GB and `checkpoint_timeout` 30 min. Restate has the defaults of its vendor, among them 24 partitions and 2 GiB of RocksDB memory, on 2 store CPUs. The diagnostic arm `restate-go-wf-fork4-partitions4` runs the server with 4 partitions, as `restate-go-default-p4` does in the baseline modes. Compare it with `restate-go-wf-fork4` to see whether the number of partitions matters. No arm changes the RocksDB memory.
- **Table statistics.** Each engine with a PostgreSQL store gets one `ANALYZE` of its database after the warm-up and before the clock. This rule was added after a diagnosis of embedded Bifrost, which showed that fresh statistics help Bifrost: its tables are new, and without statistics PostgreSQL can choose a bad plan. The rule was not chosen without a view of the results. All engines with PostgreSQL get it in the same place: both forms of Bifrost, DBOS and Inngest. Restate has no PostgreSQL store. A production database gets its statistics from autovacuum, after a time that a short cell does not have.
- **Compilation in the measured time.** The .NET processes (embedded Bifrost, `Bifrost.Server` and the .NET drivers) compile methods while they run, and they still compile some after the warm-up. The binaries of DBOS and of the Restate worker are Go and are compiled before they start. Node.js of the Inngest worker also compiles while it runs. Each cell is a new process, so this part is in `worker_cpu_ms_per_unit` of each cell, and for `bifrost-server` also in `store_cpu_ms_per_unit`. The warm-up has 1,024 runs in most entries to make it small. It is larger in the entries with a shorter warm-up, and in the entries that start a process while the clock runs. No effect on throughput or latency is proved.
- **An arm that does not sustain an open load.** If slow start calls or unfinished runs show that an arm did not sustain the offered load, its row has `saturated=true`, and the arm gets no ratio in that session. This is also true for a ranked arm, and the verdict names it. In `noisy-neighbor` the control and diagnostic arms `fifo`, `relaxed` and `keyed-relaxed` of embedded Bifrost do not sustain the load at full size, because each of their starts waits for one row of the pool. Do not read their latency as the one of a steady state.
- **Costs of stores.** WAL bytes are never ranked between stores. For Restate they cover the WAL of the log server only.
- **Forks.** An arm of a Restate fork is a child invocation with one durable result. An arm of a DBOS fork is a child workflow that starts directly in the process of its parent. It needs no queue and no poll, so a second worker cannot share the arms of one run. The diagnostic arms `dbos-wf-fork4-queued` and `dbos-wf-fork4-paced-queued` show the form with a queue.
- **Transports.** The Wolverine and RabbitMQ arms are diagnostic and have no verdict. The local queue of Wolverine polls each `client_poll_ms` and not at its default of 5 s. The product has no emitter for its producer outbox, so the RabbitMQ arm uses one of the benchmark.
- **Tenant cap of the server.** The cap for each tenant of `bifrost-server` comes from an internal setting. The product has no public option for it.
- **Takeover and replay are not ranked.** The engines detect a lost worker in different ways. The embedded arms start one process more than there are trials, each with the whole engine.
- **Start in a transaction.** Each start of `bifrost-server` holds a lock on the row of its pool until the transaction of the caller commits, so these transactions run one at a time. An arm of `tx-admit-emit` for DBOS uses the queue of the engine with a 10 ms poll, because a start in a transaction of the caller has no other form. The queue has no cap.
- **Two cells.** The dispatch path does not use the units of `escrow-transfer`, and an internal product call creates its pools. `drained-cutover` moves a drained bucket through an internal product call, so it is not a live migration. `cell-crash` contains the cold start of the new process.
- **Connections.** Each driver opens all connections of a PostgreSQL pool in its own processes before the clock starts: the embedded Bifrost arms with Wolverine, RabbitMQ and the agent, DBOS, and `Bifrost.Server` with the clients of its orders. Npgsql uses its idle connections in turn, and the pool of DBOS uses the last one first. The arms of Bifrost thus use more different connections at a low load, and each one has its own prepared statements. These pools stay unfilled:
  - The crash and replay arms of embedded Bifrost, because their processes run at the same time and share 300 connections. In `crash-takeover`, a DBOS process that starts after a kill does not fill its pool, and in `cell-crash` the new server does not, because the clock runs.
  - `vector-search`, because its one client uses one connection at a time, which the warm-up opens.
  - The pool inside the Inngest server. Its options set the sizes, and the server opens each connection on demand, first in the warm-up. The workers of Restate and Inngest have no PostgreSQL pool.
- **Memory.** Each store container of the suites has a limit of 8 GB (`store_memory_gb`), and each one of the baseline modes has 4 GB. In the suites, Restate has 8 GB for its server, its store and the page cache together. PostgreSQL also has 8 GB, but for `bifrost-server` this covers only the store: the server is a process outside the container and has no limit. The driver writes the peak resident memory of each `Bifrost.Server` process and the peak memory of the Restate container to its log after the drain, and the evidence of a probe has the same values. The two values are not the same measure, because the one of the container includes page cache. The limit is not 4 GB, because the 192 connections of embedded Bifrost need up to 3.8 GB of private memory in PostgreSQL beside up to 1 GB of shared buffers: each connection keeps the plans of the database functions that it called. With 4 GB, Linux killed a PostgreSQL process in `payload-io-matrix` with payloads of 32 KB. The harness names such a kill in the text of the failed block.
- **Garbage collector.** Each .NET process of the drivers uses the server garbage collector, and each project file says so. The web SDK gives this mode to an ASP.NET application by default, and the templates `bifrost-aspire` and `bifrost-aspire-server` use this SDK, as the Restate endpoint in .NET of the baseline modes does. It is thus the mode of a normal host for embedded Bifrost and for `Bifrost.Server`, and no .NET engine gets another one. The server process and the driver report the mode, and another one fails the cell. The baseline drivers `BifrostBench` and `CombinerBench` used the workstation mode before, so do not compare a new baseline session with an older one.
- **Resources.** The two-cell arms need up to 292 of the 300 PostgreSQL connections, and `crash-takeover` runs one worker process more than it has trials. So a worker that is killed writes its handler entries through 16 connections, and the durability checks of a probe use at most 8 in each process. Each `vector-search` cell builds its index again, which can take minutes.
- **Exclusions.** `matrix.json` gives the reason for each engine without an arm, and `suite-exclusions.csv` copies it into the session.

## Inngest

Add `--inngest-modes inngest-live,inngest-workflow,inngest-latency` to a source run for the full randomized matrix. Each mode also works alone. The default is `none`. The harness needs Linux host networking, Node.js 20+ and npm. It copies `InngestBench/` to the output directory and installs the locked dependencies there with lifecycle scripts disabled. Prebuilt bundles omit this worker.

Run just the Inngest smoke test from the repository root with

```bash
python3 benchmarks/engines/postgres-dispatch/compare.py /tmp/inngest-smoke \
  --inngest-modes inngest-live,inngest-workflow --depths 64,128 --repeats 1 \
  --bifrost-modes none --bifrost-server-modes none --external-modes none \
  --restate-modes none --dbos-modes none --latency-rates none --skip-warp
```

Each arm gets a fresh [self-hosted Inngest](https://www.inngest.com/docs/self-hosting) 1.57.0 server, PostgreSQL history store and Redis queue with append-only persistence and `appendfsync always`. They share the store CPUs. The SDK (4.28.0), event producer and HTTP handler share a Node process on the worker CPUs. The shared client sets `checkpointing: false` so the server schedules each step in a separate request. This applies to probes, nested functions and measured workflows. Each depth reuses the warmed process and stores. The harness records the image digests and SDK version in `host.json`.

- `inngest-live` warms up with 200 jobs and measures one handler per event. Compare its timing with `tickerq-live`. Parked backlog arms exclude submission time.
- `inngest-workflow` warms up with 64 runs. Each run increments a value in three sequential `step.run` calls. Like the live Bifrost workflow arms, the timer includes submission and terminal confirmation.
- `inngest-latency` uses the shared 5 ms producer tick and three-second ramp. Each job is due at its original position in the offered stream, including when submission falls behind. The recorded times use SDK handler entry and the matching terminal history row in PostgreSQL. Each measured window defaults to 20 seconds at 100, 1,000 and 4,000 jobs per second. Keep saturated rows in the results. The worker waits for every durable finish.

For the two drain modes, timing begins at the first SDK send after a checkpoint. The producer awaits each batch of up to 100 events. After all handlers return their results, the worker polls PostgreSQL at 5 ms intervals for the exact run IDs, successful status and expected output. Warm-up runs and earlier depths cannot satisfy that check. A failed block appears in `host.json`. Check it before interpreting `summary.csv`. CPU and database cost columns are blank because PostgreSQL alone accounts for only part of the work. These baseline modes do not simulate crashes.

## Full seven-engine qualification

Run on a clean source checkout with four dedicated logical CPUs. Choose CPU sets that match the host's physical cores. Keep other activity off the host for release comparisons. Use a fresh output directory and retain it even if a block fails. For development runs, report any concurrent disk, memory or CPU load.

```sh
bench=benchmarks/engines/postgres-dispatch
revision=$(git rev-parse HEAD)
python3 "$bench/compare.py" /tmp/dispatch-qualification \
  --engine podman --store-cpus 0,2 --worker-cpus 4,6 --seed 587 --repeats 5 \
  --depths 64,2048,20000 --bifrost-modes default,hosted,hosted128,cold,strict4,window32 \
  --bifrost-server-modes default,keyed,workflow \
  --inngest-modes inngest-live,inngest-workflow,inngest-latency
python3 "$bench/qualify.py" /tmp/dispatch-qualification "$revision"
```

The final check requires every selected engine, workload, rate and round. It checks the original sequence of measured Inngest arrivals after each ramp and rebuilds both latency reports from the per-job files for every engine. A saturated round remains in the results. Report the achieved rate and number of saturated rounds alongside the offered load. Do not rank saturated latency as steady-state performance. The check leaves the session and published site unchanged.

## Run

Linux host with Docker or Podman, .NET 10, Go 1.26+, Python 3.11+ and Git, and at least 4 CPUs. Choose CPU sets that share no physical core:

```bash
python3 benchmarks/engines/postgres-dispatch/compare.py /tmp/postgres-dispatch-results \
  --engine docker --repeats 5 --store-cpus 0,2 --worker-cpus 4,6
```

A fast smoke pass at depth 64 without Warp:

```bash
python3 benchmarks/engines/postgres-dispatch/compare.py /tmp/postgres-dispatch-smoke \
  --depths 64 --repeats 1 --skip-warp
```

Skip an engine with `--bifrost-modes none`, `--external-modes none`, `--restate-modes none`, `--dbos-modes none` or `--skip-warp`, and the latency workload with `--latency-rates none`.

A block that fails is logged under its round in `host.json` (`failed_blocks`), its files move to `failed/` and the session continues. The exit code is then 3. To continue an interrupted session, see [Resume a session](#resume-a-session).

To publish a baseline session, copy `summary.csv`, `unified.csv` and `host.json` to `docs/architecture/benchmarks/` and refresh the benchmarks site with `benchmarks/probes/postgres-dispatch-site-data.py <session dir>`.

Results and analysis: [docs/architecture/benchmarks/postgres-dispatch-comparison.md](../../../docs/architecture/benchmarks/postgres-dispatch-comparison.md).

## Run on an Azure VM

[`benchmarks/probes/azure-gate.sh`](../../../benchmarks/probes/azure-gate.sh) creates one VM, ships the current clean commit and runs `compare.py` there. `prepare` puts Docker and the stores on the local NVMe disk. `compare` starts the run on the VM with `nohup` in its own session, so it needs no `tmux` and survives a lost connection. `wait` returns its exit code, and you can repeat it if your own terminal closed.

```bash
benchmarks/probes/azure-gate.sh create Standard_FX8mds_v2
benchmarks/probes/azure-gate.sh prepare
benchmarks/probes/azure-gate.sh source
benchmarks/probes/azure-gate.sh run lscpu -e=CPU,SOCKET,CORE     # choose CPU sets that share no core
cpus=(--store-cpus 0,2 --worker-cpus 4,6 --block-cooldown-seconds 10)
benchmarks/probes/azure-gate.sh compare smoke --suites suite-a,suite-b,suite-c,suite-d --profile smoke --repeats 1 "${cpus[@]}"
benchmarks/probes/azure-gate.sh wait smoke
benchmarks/probes/azure-gate.sh compare risk --suites suite-a,suite-b,suite-c --repeats 1 \
  --workloads sleep-timers,noisy-neighbor,fork8,tx-admit-emit,payload-io-matrix,crash-takeover,run-search "${cpus[@]}"
benchmarks/probes/azure-gate.sh wait risk
benchmarks/probes/azure-gate.sh compare suite-a --suites suite-a --repeats 5 "${cpus[@]}"
benchmarks/probes/azure-gate.sh wait suite-a
benchmarks/probes/azure-gate.sh run python3 bench/source/benchmarks/engines/postgres-dispatch/qualify.py --suites bench/results/suite-a "$(git rev-parse HEAD)"
benchmarks/probes/azure-gate.sh collect suite-a ~/bifrost-sessions
```

These are steps 1 to 5 of [Suite session on a dedicated host](#suite-session-on-a-dedicated-host). `compare` sets `--engine docker` and `--store-data-dir`. Repeat the last four commands for `suite-b`, `suite-c` and `suite-d`. In Suite C an arm of `noisy-neighbor` can show as `did not sustain`, as step 4 says.

Collect a session after `qualify.py` accepted it on the VM. If it refuses the session, resume it there: `collect` leaves out `drivers/`, so the copy on your workstation can never continue. Delete the VM only after `qualify.py` exited with code 0 for each session and you collected them all, because `delete` removes the results:

```bash
benchmarks/probes/azure-gate.sh delete
```

Run step 6 on your workstation with `~/bifrost-sessions/suite-a`. It repeats the qualification. Without a directory, `collect` writes to `./bench-results`. Use `--suites baseline` for the baseline.

The VM shuts down each day at the time that is `AZ_GATE_HOURS` (1 to 23, default 12) after `create` or `start`. `compare` prints the time that is left and refuses to start after the shutdown. Compare it with the estimates of [step 4](#suite-session-on-a-dedicated-host). One suite fits into the default time. For two suites, set `AZ_GATE_HOURS=23` before `create` or `start`. The smoke and risk rounds need a part of the first day.

A shutdown stops the session and empties the local disk with the stores and images. The results are on the OS disk and stay. To continue a session after a shutdown:

```bash
benchmarks/probes/azure-gate.sh start          # a new address and a new shutdown time
benchmarks/probes/azure-gate.sh prepare        # the local disk is empty again
benchmarks/probes/azure-gate.sh compare suite-a --suites suite-a --repeats 5 "${cpus[@]}" --resume-from-round 3
```

The resume pulls the images by the digests in `host.json`, so a tag that moved in the meantime changes nothing. A second `prepare` upgrades no installed package, and the first one turns off the automatic updates of Ubuntu, because a resume needs the same .NET runtime, kernel and Docker.

## Reproduce the Azure qualification

Use an empty results directory per revision. Keep the VM exclusive during measurement, including setup, storage calibration and profiling. The 2026-12-11 host used four physical cores with SMT. Verify the topology against `lscpu -e=CPU,SOCKET,CORE` before using these CPU lists. For Docker use the disposable data disk for Docker's data directory. The root filesystem in `host.json` can differ from that mount.

```bash
python3 benchmarks/engines/postgres-dispatch/compare.py results/candidate \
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

On an isolated Azure VM, `--store-data-dir /mnt/bench` places calibration and every store in separate temporary subdirectories on the chosen disk. Create the parent directory first. Omit the option for container volumes. The dispatch control uses `--wal-compression off`. The kernel comparison uses `lz4`. Keep the same compression and disk across both arms. The harness records the settings and rejects a changed setting on resume.

On the disposable VM, use `wal_probe.py` for the diagnostic timeline. The probe samples PostgreSQL WAL and checkpoint counters, logs the segment at each sample and records the producer clock alongside the job file. For runs longer than two minutes it also samples segment inodes. A continuous run needs enough space for all intents, indexes and the final per-job export.

```bash
python3 benchmarks/engines/postgres-dispatch/wal_probe.py results/sustained \
  --dotnet "$PWD/runtime/dotnet" --dll "$PWD/pkg2/candidate/BifrostBench/BifrostBench.dll" \
  --store-cpus 0,2 --worker-cpus 4,6 --rates 4000 --seconds 5400 --burst \
  --segments 192 --min-mb 4096
```

The reserve check starts at the current WAL insert position and requires full-sized consecutive files. Old files behind the writer do not qualify. The current segment counts as one and may be partly full. The settings above were sufficient for preparation on the Lane A VM. They do not guarantee reuse over the entire run. Check `postgres.txt` for the verified count, actual retained bytes and preparation seconds, then inspect `segments.txt` for reuse across checkpoints.

For short screens use 20 seconds, omit `--burst`, and compare `--rates 4000` with `--rates 1000,4000`. Omit the reserve flags for fresh WAL. Use `--segments 24 --min-mb 512` to reproduce `--warm-wal`. Use `--segment-mb 256` only for a fresh diagnostic cluster. The burst is three seconds at twice the offered rate, followed by drain. Its timestamps and interval summaries are separate from the 90-minute window. A completion timestamp comes from the durable outcome after the run has committed. It can precede the time a client learns of commit.

Run the harness tests with `scripts/ci/dispatch-benchmarks.sh python`, and the tests of the drivers too without the last word. Refresh the baseline data of the site only from a complete session, with `python3 benchmarks/probes/postgres-dispatch-site-data.py results/candidate`.
