# PostgreSQL Dispatch Comparison Suite

Reproducible PostgreSQL 16 benchmark driver comparing `PostgresWorkDispatcher` (allocator migration 21) against upstream **Warp** (`Warp.Comparison`), **TickerQ 10.3.0** (`TickerQ.EntityFrameworkCore`), and **Hangfire 1.8.25** (`Hangfire.PostgreSql` 1.21.1) under matched server constraints (`--cpus=2 --memory=4g`, `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `DOTNET_PROCESSOR_COUNT=4`).

## Layout

- `StrategosBench/`: Measures `PostgresWorkDispatcher` across all six dispatch policies (`Fifo`, `Exact`, `Relaxed`, `Keyed`, `KeyedExact`, `KeyedRelaxed`) under out-of-the-box `default` (`options: null`) and zero-prefetch `strict4` configurations.
- `ExternalSchedulersBench/`: Stopper-isolated harness outside the library MSBuild tree that runs each TickerQ and Hangfire configuration in its own child OS process so static scheduler state cannot leak across runs.
- `compare.py`: Launches a disposable PostgreSQL 16 container, verifies durability settings (`fsync`, `synchronous_commit`, `full_page_writes`), runs Strategos, TickerQ, Hangfire, and pinned Warp (`128ac1bb`) serially, and writes `strategos.csv`, `external.csv`, `warp/*.json`, and `unified.csv`.

## Run

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-results
```

To run a fast smoke pass at depth 64 without cloning Warp:

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/postgres-dispatch-smoke \
  --depths 64 --skip-warp
```

Published results and WAL/commit analysis live in [docs/architecture/benchmarks/postgres-dispatch-comparison.md](../../../docs/architecture/benchmarks/postgres-dispatch-comparison.md).
