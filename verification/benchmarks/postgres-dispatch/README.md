# Durable Dispatch Comparison Suite

Reproducible durable dispatch benchmark driver comparing Bifrost `PostgresWorkDispatcher` (allocator migration 22) against **Restate 1.8.1** (`docker.io/restatedev/restate:1.8.1` + `Restate.Sdk` 0.5.0), upstream **Warp** (`Warp.Comparison`), **TickerQ 10.3.0** (`TickerQ.EntityFrameworkCore`), and **Hangfire 1.8.25** (`Hangfire.PostgreSql` 1.21.1) under matched server container constraints (`--cpus=2 --memory=4g`, `fsync=on`, `DOTNET_PROCESSOR_COUNT=4`).

## Layout

- `BifrostBench/`: Measures `PostgresWorkDispatcher` across all six dispatch policies (`Fifo`, `Exact`, `Relaxed`, `Keyed`, `KeyedExact`, `KeyedRelaxed`) under out-of-the-box `default` (`options: null`) and zero-prefetch `strict4` configurations.
- `ExternalSchedulersBench/`: Stopper-isolated harness outside the library MSBuild tree that runs TickerQ and Hangfire in isolated child OS processes and drives Restate 1.8.1 over HTTP/2 (`restate-strict4`, `restate-w128`, `restate-default`, `restate-keyed-rules`, `restate-virtual-object`, and `restate-live-send`) in fresh 2-vCPU, 4 GiB containers.
- `compare.py`: Launches disposable 2-vCPU, 4 GiB PostgreSQL 16 and Restate 1.8.1 containers, verifies synchronous WAL durability settings, runs all engines serially, and writes `bifrost.csv`, `external.csv`, `restate.csv`, `warp/*.json`, and `unified.csv`.

## Run

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

To run a fast smoke pass at depth 64 without cloning Warp:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-smoke \
  --depths 64 --skip-warp
```

Each Bifrost and Restate cell runs `--repeats` times (default 5) and `summary.csv` reports the median drain with its range; at 64 jobs a single run is too noisy to read.

Bifrost modes:

- `default`: the timed drain starts from a warm state, matching Restate, whose clock starts with its deployment registered and its HTTP/2 connections open. The harness reuses the warmed connection pool and calls `PostgresWorkDispatcher.WarmAsync()` before starting the clock.
- `cold`: the earlier behaviour. A new `NpgsqlDataSource` is created and nothing is prepared before the clock starts, so the drain includes opening connections, setting up shards and preparing statements.
- `strict4`, `window20`, `window64`: as before, with a warm pool.

`bifrost.csv` adds `first_handler_s` (time from the start of the drain to the first handler call) and `run`. Set `BIFROST_BENCH_TRACE=1` to print the statements each timed drain ran to stderr, or `BIFROST_BENCH_TRACE_INNER=1` as well to include the statements inside PL/pgSQL functions.

To run only the Restate 1.8.1 suite:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/restate-only \
  --bifrost-modes none --external-modes none --skip-warp
```

Published results, Migration 22 WAL reductions, and cross-engine analysis live in [docs/architecture/benchmarks/postgres-dispatch-comparison.md](../../../docs/architecture/benchmarks/postgres-dispatch-comparison.md).
