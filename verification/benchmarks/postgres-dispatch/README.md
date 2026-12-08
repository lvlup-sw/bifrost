# Durable Dispatch Comparison Suite

Reproducible durable dispatch benchmark driver comparing Bifrost `PostgresWorkDispatcher` (allocator migration 24) against **Restate 1.8.1** (`docker.io/restatedev/restate:1.8.1` + `Restate.Sdk` 0.5.0), upstream **Warp** (`Warp.Comparison`), **TickerQ 10.3.0** (`TickerQ.EntityFrameworkCore`), **Hangfire 1.8.25** (`Hangfire.PostgreSql` 1.21.1), and **DBOS Transact** (official Go SDK `dbos-transact-golang` v1.10.0) under matched server container constraints (`--cpus=2 --memory=4g`, `fsync=on`, `DOTNET_PROCESSOR_COUNT=4` / `GOMAXPROCS=4`).

## Layout

- `BifrostBench/`: Measures `PostgresWorkDispatcher` across all six dispatch policies (`Fifo`, `Exact`, `Relaxed`, `Keyed`, `KeyedExact`, `KeyedRelaxed`) under out-of-the-box `default` (`options: null`) and zero-prefetch `strict4` configurations.
- `ExternalSchedulersBench/`: Stopper-isolated harness outside the library MSBuild tree that runs TickerQ and Hangfire in isolated child OS processes and drives Restate 1.8.1 over HTTP/2 (`restate-strict4`, `restate-w128`, `restate-default`, `restate-keyed-rules`, `restate-virtual-object`, and `restate-live-send`) in fresh 2-vCPU, 4 GiB containers.
- `DbosBench/`: Go module that drains DBOS durable queues on the same PostgreSQL 16 container (fresh database per cell). DBOS has no official .NET SDK (the `Dbos.Transact` NuGet package is a third-party alpha port of the Java SDK), so this arm runs in a Go process with `GOMAXPROCS=4`; Go is the official SDK whose runtime is closest to .NET 10 (compiled, multi-core, garbage-collected). The worker talks to PostgreSQL directly over the pgx wire protocol, as the .NET arms do through Npgsql, so there is no extra network hop; the difference is the language runtime and client library, not the transport. Arms: `dbos-default` (queue with no options), `dbos-keyed` (8 partition keys, `WithGlobalConcurrency(128)` + `WithPartitionConcurrency(32)`, default 1 s polling), `dbos-keyed-poll10` (same caps, 10 ms base polling), and `dbos-keyed-local` (per-process `WithWorkerConcurrency(128)` + `WithPartitionWorkerConcurrency(32)`, 10 ms polling).
- `compare.py`: Launches disposable 2-vCPU, 4 GiB PostgreSQL 16 and Restate 1.8.1 containers, verifies synchronous WAL durability settings, runs all engines serially, and writes `bifrost.csv`, `external.csv`, `restate.csv`, `dbos.csv`, `warp/*.json`, and `unified.csv`. The DBOS arm needs Go 1.26+ on `PATH` (`--go` overrides it; `--dbos-modes none` skips it).

## Run

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

To run a fast smoke pass at depth 64 without cloning Warp:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-smoke \
  --depths 64 --skip-warp
```

Each Bifrost, Restate, and DBOS cell runs `--repeats` times (default 5) and `summary.csv` reports the median drain with its range; at 64 jobs a single run is too noisy to read.

Bifrost modes:

- `default`: the timed drain starts from a warm state, matching Restate, whose clock starts with its deployment registered and its HTTP/2 connections open. The harness reuses the warmed connection pool and calls `PostgresWorkDispatcher.WarmAsync()` before starting the clock.
- `cold`: the earlier behaviour. A new `NpgsqlDataSource` is created and nothing is prepared before the clock starts, so the drain includes opening connections, setting up shards and preparing statements.
- `strict4`, `window20`, `window64`: as before, with a warm pool.
- `asyncgrant`: `default` with `AsynchronousGrantCommit = true`, so grant-only statements commit with `synchronous_commit = off`. It weakens claim durability (see the option's remarks), so `all` leaves it out; name it to run it.

Set `BIFROST_BENCH_WAL=1` to print the WAL that the timed drain wrote, by record type, from `pg_walinspect`. This is the physical WAL. The `wal_b_per_job` column sums `pg_stat_statements.wal_bytes`, which counts a statement inside a function again when `pg_stat_statements.track = all`.

`bifrost.csv` adds `first_handler_s` (time from the start of the drain to the first handler call) and `run`. Set `BIFROST_BENCH_TRACE=1` to print the statements each timed drain ran to stderr, or `BIFROST_BENCH_TRACE_INNER=1` as well to include the statements inside PL/pgSQL functions.

To run only the Restate 1.8.1 suite:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/restate-only \
  --bifrost-modes none --external-modes none --dbos-modes none --skip-warp
```

To run only the DBOS suite:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/dbos-only \
  --bifrost-modes none --external-modes none --restate-modes none --skip-warp
```

Published results, Migration 22 WAL reductions, and cross-engine analysis live in [docs/architecture/benchmarks/postgres-dispatch-comparison.md](../../../docs/architecture/benchmarks/postgres-dispatch-comparison.md).
