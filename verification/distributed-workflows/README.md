# Reproduce the distributed workflow checks

[Revision 14](../../docs/designs/2026-12-17-portable-workflows-dotnet-runtime.md) defines the architecture, guarantees, assumptions and measured results. This directory contains executable protocol models, SQL fixtures and observations. No Bifrost library host, application database or deployment is needed.

## Prerequisites

Run from this directory on Linux. The checked environment used Python 3, Lean 4.36.0, Z3 4.16.0, OpenJDK 25 and TLC 2.19 from [TLA+ tools v1.7.4](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4). Put `java`, `z3` and `lean` on PATH or set `LEAN` to the Lean executable. Supply `TLA2TOOLS_JAR` pointing at the local jar. Its tested SHA-256 is `936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88`.

For live checks set `PG_BIN` to the directory containing PostgreSQL 16 server and client binaries. The recorded runs used 16.10. Use an unprivileged account with temporary storage for private clusters. The drivers initialize disposable data directories, use Unix sockets, interrupt replication, stop their own writers and promote standbys. They do not accept an existing connection string.

## Verify

```sh
sha256sum --quiet -c verification.sha256
python3 -B verify.py --suite all --logs /tmp/bifrost-replay
```

The default suite compiles the entire Lean inventory, audits dependencies, runs Z3, checks positive TLC configurations and requires specific counterexamples and reachability witnesses. It replays saved observations. To capture new PostgreSQL observations for caller transactions, payload and membership, and final-arm recovery, run the following instead.

```sh
python3 -B verify.py --suite all --pg-bin "$PG_BIN" --logs /tmp/bifrost-live
```

`--suite five` selects the five joint guarantees and their supporting replays. `--suite proofs` runs Lean and Z3 without TLC. Use `--suite models` or `--suite controls` to isolate TLC checks. See `python3 -B verify.py --help` for protocol-specific selections. To replay a live capture, replace `--pg-bin "$PG_BIN"` with `--history /tmp/bifrost-live/history.json --capture /tmp/bifrost-live/capture.json --arms /tmp/bifrost-live/arms.json` and use a different log directory. The checked-in inputs stay unchanged.

## Additional physical schedules

These standalone probes add concrete database histories beyond the three live captures. The shared-bucket runs compile a libpq pipeline client using `cc` and the PostgreSQL installation's sibling `include` and `lib` directories.

```sh
python3 -B postgres_probe.py --pg-bin "$PG_BIN" --output /tmp/bifrost-projection
python3 -B cells_probe.py --pg-bin "$PG_BIN" --jar "$TLA2TOOLS_JAR" --output /tmp/bifrost-cells
python3 -B shared_probe.py --pg-bin "$PG_BIN" --jar "$TLA2TOOLS_JAR" --output /tmp/bifrost-combined
python3 -B shared_probe.py --pg-bin "$PG_BIN" --jar "$TLA2TOOLS_JAR" --output /tmp/bifrost-handoff --handoff
python3 -B continuity_probe.py --pg-bin "$PG_BIN"
```

## Terminal-lane benchmark

Recompute the historical comparison without starting a database.

```sh
python3 -B test_compact_report.py
python3 -B compact_report.py
```

For fresh data use the .NET 10 SDK, available NuGet dependencies and PostgreSQL as above. Build the non-publishable fixture. Run serially on an otherwise idle host. Set `CORES` to four available physical cores. The original comparison used `4,6,8,10`. Isolation used the default affinity.

```sh
dotnet build ../benchmarks/postgres-dispatch/CombinerBench -c Release
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode sweep --smoke --output /tmp/bifrost-smoke.csv
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode compare --cursor-only
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode compare --warning-only
python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode isolate --output /tmp/isolate.csv
for mode in compare low-spin timers sweep; do
    taskset -c "$CORES" python3 -B sustained_probe.py --pg-bin "$PG_BIN" --mode "$mode" --output "/tmp/$mode.csv"
done
python3 -B compact_report.py --isolate /tmp/isolate.csv --compare /tmp/compare.csv \
  --low-spin /tmp/low-spin.csv --timers /tmp/timers.csv --sweep /tmp/sweep.csv
```

The report requires matched windows, correct ordering, complete job counts, valid fault outcomes and CPU samples. Smoke data cannot substitute for timed windows. The FIFO control reconstructs revision 13 pacing. The switches that disable individual policies exist only in the isolation experiment.
