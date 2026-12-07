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

To run only the Restate 1.8.1 suite:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/restate-only \
  --bifrost-modes none --external-modes none --skip-warp
```

Published results, Migration 22 WAL reductions, and cross-engine analysis live in [docs/architecture/benchmarks/postgres-dispatch-comparison.md](../../../docs/architecture/benchmarks/postgres-dispatch-comparison.md).
