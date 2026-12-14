# Issue #528 gate campaign: test and experiment plan

Date: 2026-12-11. Branch: `claude/workflow-group-commit-fusion-a7c947`. Refs #528, #525, and the roadmap in
[`docs/designs/2026-12-10-restate-parity-roadmap.md`](../designs/2026-12-10-restate-parity-roadmap.md).

This plan describes how we measure, change and accept work until every #528 gate passes. It replaces ad hoc
benchmarking with a fixed protocol, a costed cloud test bed, and a ranked experiment backlog.

**Next T-02c work.** Follow the [Lane B implementation plan](2026-12-12-lane-b-unary-and-isolated-batching.md)
for parallel unary optimization, independent-stream batching, fault tests and the
decision on workload selection. The sections below retain the historical measurements
and the acceptance protocol.

## 1. Gates

The gates come from the roadmap and #528. G3 baselines are from `e9d5dd90` (v4.2.0) on the i9-13900K host
(`postgres-dispatch-2026-12-10-g3-host.json`).

| Id | Gate | Target | v4.2.0 baseline | Required ratio |
|---|---|---|---|---|
| G-WFS | 3-step HTTP/2 server workflows, 2,048 runs | ≥ 3,667 runs/s (≥ 11,000 steps/s), spread ≤ 1.45x | 1,590 runs/s | 2.31x |
| G-WFS-WAL | Server workflow WAL | ≤ 5,400 B/run | 12,993 B/run | 0.42x |
| G-WFE | 3-step embedded workflows, 2,048 runs | ≥ 4,667 runs/s (≥ 14,000 steps/s), > G-WFS | 1,004 runs/s | 4.65x |
| G-WFE-STMT | Embedded SQL statements | ≤ 0.20 statements/run | 5.80 statements/run | 0.03x |
| G-LAT | Server HTTP/2 open loop at 1,000/s | p50 ≤ 7.5 ms, p99 ≤ 22 ms, 0/5 saturated | p50 11.56 ms | |
| G-WAL | Server 20k drain WAL | ≤ 900 B/job | 1,525 B/job | 0.59x |

Protocol: `compare.py` runs each engine in one process with a 64-run cell before the measured cell. Runtime
settings recommended for Bifrost hosts apply to v4.2.0 and the candidate alike (decided 2026-12-11).

Guard cells must not regress by more than 3% median: server and embedded drains (20k), latency at 100/s and 4,000/s,
and the embedded `Fifo`, `Relaxed` and `KeyedRelaxed` drains.

## 2. Where we stand

Measured on 2026-12-11 on an Azure `Standard_D8ds_v5`: 3 interleaved rounds, 2,048 runs, store on CPUs 0–1,
workers on CPUs 2–3, `fdatasync` 54–71 µs. Raw CSVs are kept with the session notes.

| Gate | v4.2.0 on the VM | Branch on the VM | Ratio | Still needed |
|---|---|---|---|---|
| G-WFS | 657–672 runs/s | 804–907 runs/s | 1.28x | 1.80x more |
| G-WFS-WAL | 12,955 B/run | 6,082 B/run | 0.47x | −11% |
| G-WFE | 524–533 runs/s | 1,004–1,052 runs/s | 1.96x | 2.37x more |

What limits each path now:

- **Server:** worker CPU, 2.27 ms/run on the VM (2.65 at v4.2.0). Two worker vCPUs cap it near 880 runs/s there.
  Store CPU fell from 1.67 to 0.60 ms/run and is no longer the limit.
- **Embedded:** worker CPU, 1.6 ms/run (3.1 at v4.2.0), with store CPU at 1.2 ms/run close behind.
- **Profiles (local, 20k runs, active samples only):** GC accounts for 39% (server) and 58% (embedded) of active
  CPU, counted as threads parked for collection. Socket send and receive account for 37% and 21%. Monitor
  contention accounts for 14% and 6%. Bifrost code itself is 5–7%. The next gains are allocation, I/O syscalls
  and one contended lock, not algorithms.

Benchmarks on the development workstation are not valid for gates. `/home` is btrfs with `discard=async`, and each
cell creates and drops a database of several hundred MB. That queues gigabytes of TRIM work, and `fdatasync`
drifts from 0.5 ms to 4 ms within an hour. The 16-producer cells are closed-loop, so throughput tracks that
latency. The workstation stays useful for CPU-per-run, profiles and SQL microbenchmarks.

### Update after the first T1 batch (2026-12-11, second session)

Measured on a `Standard_D8ds_v5` with a Xeon Platinum 8573C (a newer CPU than the first session's 8370C), with
`ab.py`, interleaved, on one fresh store per batch. Every ratio is against v4.2.0 run in the same batch with the same
runtime settings. Raw results and the scoreboard rows are in `docs/architecture/benchmarks/528-campaign.csv`.

| Protocol | Server ratio | Embedded ratio |
|---|---|---|
| Gate protocol (64-run warm-up, as `compare.py`), defaults | 1.31x | 1.44x |
| Gate protocol, `TieredPGO=0` on both | 1.56x | 1.28x |
| Warm (3 x 2,048-run warm-up), defaults | 1.60x | 1.30x |
| Warm, `TieredPGO=0` on both | 1.82x | 1.12x |
| Required | 2.31x | 4.65x |

What the profiles (perf on the VM, inside the drain window only) showed:

- **JIT, not GC.** GC settings (S1, E1) changed nothing on T1 and are killed. The local EventPipe "GC 39-58%"
  counted threads parked during collection. On-CPU, the runtime's tiered-compilation thread uses 19-26% of the
  server worker's two CPUs during the measured drain, promoting code that ran earlier (including EF Core schema
  migration from the cell's setup). The server's worker CPU per run falls from 2.1 ms cold to 0.84 ms warm.
  A 2,048-run cell after a 64-run warm-up therefore measures tier-up as much as Bifrost.
- **Embedded is store-bound.** Warm, the worker uses less than one of its two CPUs, and store CPU per run was the
  same on v4.2.0 and the branch (1.57 ms). About a quarter of store CPU was parse and plan of three
  `LANGUAGE sql` allocator functions, which PostgreSQL re-plans on every call. Running them inline as prepared
  statements (`1285f3e1`) cut store CPU by 19% and raised warm embedded throughput by 18.5%.
- **The next embedded limit is the `pool` counter row.** Start lanes lock it (`FOR NO KEY UPDATE`) and carrier
  releases update it; `log_lock_waits` shows waits on both. This is E7.
- **A real server bug.** The step hand-off and continuation flushes returned their connection before disposing
  the reader, so another flush failed with "Connection is busy" (HTTP 500 in 3 of 32 runs). Fixed in
  `9a99f037`; 0 failures in 48 runs after.

Two decisions follow, and section 10's escalation now applies to the embedded path:

1. **Gate protocol (decided 2026-12-11).** The gates keep `compare.py`'s protocol: one process per engine, a
   64-run cell, then the measured cell. JIT settings (`TieredPGO`, ReadyToRun and similar) are part of the
   recommended server host configuration. The v4.2.0 baseline and the candidate run with the same settings, and
   the certification publishes them in host.json.

   **Recommended host setting: `TieredPGO=false`** (`DOTNET_TieredPGO=0`). Measured on T1 under the gate
   protocol, branch over v4.2.0 with the same setting on both sides:

   | Setting | Server ratio | Embedded ratio | Branch server runs/s | Branch embedded runs/s |
   |---|---|---|---|---|
   | Defaults | 1.23x | 1.57x | 1,011 | 1,077 |
   | `TieredPGO=0` | 1.47x | 1.59x | 1,752 | 1,429 |
   | `TieredCompilation=0` | 1.49x | 1.55x | 1,594 | 1,463 |
   | ReadyToRun | 1.28x | 1.87x | 1,087 | 1,365 |
   | ReadyToRun + `TieredPGO=0` | 1.55x | 1.53x | 1,721 | 1,418 |
   | `TC_CallCountingDelayMs=0` | 1.29x | 1.63x | 1,143 | 1,443 |

   `TieredPGO=0` gives the best server throughput and near-best embedded throughput with one runtime setting.
   ReadyToRun adds nothing on top of it, and `TieredCompilation=0` slows the server and startup. All later A/B
   batches and the certification use it: `ab.py` arms carry `DOTNET_TieredPGO=0`, and `compare.py` takes
   `--dotnet-env DOTNET_TieredPGO=0`.

2. **Embedded design.** Warm store CPU is 1.21 ms/run after the inline change; 4.65x needs about 0.35 ms/run and
   0.20 statements/run (now 4.3). Tuning cannot close that. The options are E7 (stripe or hand over the pool
   counter) plus E2-E3 (smaller documents, fewer per step), or moving the embedded fast path onto the server's
   set-based kernel.

### Update after T-00 (2026-12-11, third session)

The embedded design is [`2026-12-11-embedded-workflows-on-the-shared-kernel.md`](../designs/2026-12-11-embedded-workflows-on-the-shared-kernel.md).
Its first task ran the server kernel in process with no HTTP (`ab.py` cell `srvinproc`). On T1 under the gate
protocol it reached 2,399 runs/s (2.88x v4.2.0 embedded; 4.65x is required), with 0.546 ms store CPU and 0.543 ms
worker CPU per run. The design's stop limits were 0.45 and 0.50 ms, so the work after T-00 waits for a decision. The
design records the per-statement costs and an adversarial review that changed 15 points of the first version.

Two things for later sessions:

- `pg_stat_database.xact_commit` lags by up to a second, so `commits_per_job` is wrong for cells shorter than about
  1 s. Use statements per run.
- `DOTNET_TC_CallCountingDelayMs=0` on top of `TieredPGO=0` raised the branch's server cell by 9% and cut embedded
  worker CPU by 37%. It was not run on v4.2.0, so it is a candidate host setting, not a result.

### Update after T-01 (2026-12-11, fourth session)

T-01 made the server kernel cheaper in place and met the design's two limits on the in-process cell: 0.424 ms store
CPU and 0.377 ms worker CPU per run under the gate protocol (limits 0.45 and 0.50), at 0.137 statements per run.

| Gate | v4.2.0 in the batch | Now | Ratio (gate protocol; warm) | Required |
|---|---|---|---|---|
| G-WFS (server over HTTP/2) | 1,002 runs/s | 1,854 runs/s | 1.85x; 2.20x | 2.31x |
| G-WFE (in-process kernel, not yet the embedded path) | 730 runs/s | 2,817 runs/s | 3.86x; 3.20x | 4.65x |
| G-WFE-STMT (in-process kernel) | 5.15 | 0.137 | - | 0.20 |
| G-WFS-WAL | 12,952 B | 6,001 B | 0.46x | 5,400 B |

Kept: one PL/pgSQL function call per lane flush, quiet-period lane pacing, a step lane that waits for a large slot
flush, state parsed once, and pool counters kept by the lane functions (the triggers of migration 0034 changed in
place, because 0034 is not released). Dropped: a return-count pacer and a tuple-id update. A what-if showed that the
row changes of the design's DR-7 save WAL but not store CPU.

Notes for later sessions:

- A development database made on this branch before the 0034 change has a shape the new binaries refuse. Drop its
  `bifrost_*` schemas, or the shared test databases, and let the tests create them again.
- `BIFROST_BENCH_WHATIF` (`nocounters`, `nocounters-nofk`, `fastexit`) in `BifrostServerBench` measures an upper
  bound; its rows are never results.
- Local `auto_explain` runs rank costs well only when plans are logged to a file inside the store container with
  nested statements off. `podman logs` drops lines, and nested logging inflates trigger times.
- `Bifrost.Durable.Tests` `CallerOwnedCompletion_UnsupportedTransaction_IsRefusedBeforeAnyWrite` fails on this
  workstation at `819dcdfe` too, so it is not from T-01.

### Update after the start-latency round (2026-12-11, fifth session)

A bounded round on what limits the kernel after T-01. No product code changed. The VM had a Xeon 8573C, on which the
T-01 commit is at 3.60x (v4.2.0 embedded 881 runs/s, kernel 3,169 runs/s; G-WFE needs 4,095 runs/s there).

| Experiment | In-process kernel | Decision |
|---|---|---|
| Finishes on a third lane | 1.038x | Revert: small, and it inverts the lock order on the pool row |
| Slot lane waits up to 400 us for the starts its last call answered | 1.06x to 1.08x; server over HTTP/2 0.93x | Revert in this form; a caller-aware form goes to the embedded adapter |
| What-if: store on two cores, not two hyperthreads of one | 1.18x, store CPU 0.412 to 0.293 ms | Finding: T1's store is one core |
| What-if: carrier `intent` row without CHECKs, foreign key and triggers | 1.16x, store CPU 0.372 to 0.328 ms | Finding: the largest single cost |
| What-if: no checkpoint rows | 1.005x, WAL 5,967 to 3,994 B | Finding: WAL only |
| Both what-ifs and the 400 us wait | 1.245x = 4,147 runs/s, store CPU 0.292 ms | Finding: about 4.7x |

What this means for the gates:

- **G-WFE** has a measured path: a kernel-owned lease in place of the carrier `intent` row, and the start wait for
  in-process callers. The lanes are not the limit; the store work for each run is. The lease change is a design
  decision for T-03 (see the design's open decision).
- **G-WFS-WAL** needs fewer or smaller checkpoint rows (T-06). The no-checkpoint what-if is at 3,994 B against 5,400.
- **G-WFS** gains from the lease change too, because the server writes the same carrier row.

Notes for later sessions:

- T1's store CPUs (0,1) are two hyperthreads of one core (`lscpu -e=CPU,CORE`). Store CPU per run is inflated when
  two backends run at once, so compare it only within a batch.
- The same commit gives a different ratio on the Xeon 8370C (3.86x) and the Xeon 8573C (3.60x). Record the CPU model
  with every ratio.
- `BIFROST_BENCH_WHATIF` has three more presets: `bare-carrier`, `no-checkpoints` and
  `bare-carrier-no-checkpoints`.
- To profile the store, copy `/usr/lib/postgresql/16/bin/postgres` out of the container and pass its folder to
  `perf report --symfs`; `perf` cannot read the binary inside a rootless container.

### Update after the store half of T-02 (2026-12-11, fifth session)

The server's tables and lane functions are now the versioned `workflow` store (`Bifrost.Schema`, migration
`WorkflowKernel`). The server applies it through `SchemaMigrator`; its ad hoc DDL and the C# builder of the lane
functions are gone. No release contains `Bifrost.Server`, so the store has one digest and no legacy layout. The move
of the persistence code into `Bifrost.Durable` is not started.

Notes for later sessions:

- The lane functions are part of the store's shape digest. Until the first release with the store, change a function
  by editing migration `WorkflowKernel` and replacing its digest in `StoreDefinition.cs` (run one server test with a
  wrong digest; the error prints the right one). After that release, add a migration with a new function name.
- A development database whose `bifrost_server` schema came from code older than T-01 is refused. Drop the schema.
- No performance measurement was needed for this half: the statements are the same text, and the local cells show
  the same statements for each run (0.14 in process, 0.27 over HTTP/2).

### Update: the kernel-owned lease is designed (2026-12-11, fifth session)

The design's DR-10 puts the step lease of a fused run on its `workflow_run` row and marks its pool place with a row
in a new `workflow_slot` table. The carrier `intent` row stays only for a run with an effect permit and for steps
that enter through the allocator. Nothing is built. The order is now T-02b (the lease, in place in the server, with
an exit test of 0.31 ms store CPU and 4,900 B WAL for each run), then T-02c (the move into `Bifrost.Durable`).

### Update: the kernel-owned lease is built (2026-12-11, sixth session)

T-02b built DR-10 in place in `Bifrost.Server` and it met its exit test. One T1 session (Xeon 8573C, one billed
hour), three batches; the rows are in the scoreboard.

| Batch | Cell | Base | With the lease | Ratio |
|---|---|---|---|---|
| `t02b-gate` (gate protocol, against the T-02 build) | In process | 3,257.6 runs/s, store 0.388 ms, WAL 5,975 B | 4,565.8 runs/s, store 0.222 ms, WAL 4,809 B | 1.40x |
| | Server over HTTP/2 | 1,893.3 runs/s, store 0.449 ms, WAL 6,001 B | 2,353.4 runs/s, store 0.295 ms, WAL 4,861 B | 1.24x |
| `t02b-warm` (warm, against the T-02 build) | In process | 3,148.5 | 4,665.7 | 1.48x |
| | Server over HTTP/2 | 2,442.7 | 2,793.1 | 1.14x |
| `t02b-ratio` (gate protocol, against v4.2.0) | Kernel in process against v4.2.0 embedded | 909.8 | 4,579.3 | 5.03x (G-WFE 4.65x) |
| | Server against the v4.2.0 server | 1,094.6 | 2,458.6 | 2.25x (G-WFS 2.31x) |

What this means for the plan:

- **G-WFS-WAL is met** (4,858 B against 5,400), without the checkpoint change of DR-7. That change is now only a
  further saving (about 2,000 B more by the earlier what-if).
- **G-WFS is 3% short** and inside the noise of one batch. Store CPU is now 0.29 ms of a server run and worker CPU
  0.75 ms, so the next server gain is on the worker side (the HTTP/2 hop, S-items), not in the store.
- **The kernel is above G-WFE by itself** (5.03x). The embedded adapter (T-04) has 8% to spend, and the start wait
  for in-process callers (1.06x to 1.08x in the start-latency round) is still unused.
- T-02c follows this measurement. Its combined-stack results are below.

Notes for the next sessions:

- The `Bifrost.Durable.Tests` suite uses the schemas of the database that `BIFROST_ALLOCATION_TEST_CONN` names, not
  a private database. After a migration is changed in place, drop the `bifrost_*` schemas of that database, or the
  suite stops with `Unrecognized allocator schema shape`.
- On a PostgreSQL server that other tests share, page pruning lags and some run-row updates are not HOT. Measure
  the HOT ratio in a bench cell (it was 6,336 of 6,336), not in the suite.
- The local workstation store has two regimes (about 0.01 and 0.15 WAL syncs for each run) and changes between
  them from one cell to the next; both arms see it. Only the T1 batches count.
- The duplicate first step on a full two-host pool is covered by the approved regression from `0ccac0d1`.
  Migration 0036 locks the intent and pending row. The test now submits three starts per place and checks both
  carrier and slot paths at the original capacity.

### T-02c and the dispatch stack (2026-12-11)

The persistence move is in `Bifrost.Durable/Workflow/Kernel/`. The extraction alone is `b1bf7234` on
`713e688c`. The combined layer above `064aed33` rebuilds the unpublished compact-lease migration as 0037.
Historical references above to the kernel's 0034 predate the stack. The dispatch layer owns 0034–0036 and
all subsequent allocator work from 0038. Its 0035 remains in use.

The T1 batch compares the original runtime with the combined runtime at `1f525fe0`. To reproduce the
control, build `713e688c` with that candidate's two workflow bench projects and shared bench helpers.
Each runtime uses its own hosted dispatch bench. Both use the same workflow completion checks.
The old runtime lacks the development-defaults and committed-lease options,
so its harness omits those settings. Each workflow cell verifies terminal state, all three steps, released
places and successful carrier outcomes. The runner rejects missing or mismatched completion counts.
The later recovery change `5cfdae10` restores the active-tenant lookup for unsharded carriers alongside
the shard lookup. It is covered by the tests and is outside this timed comparison.

**Combined results.** Five interleaved rounds per cell on one central US D8ds_v5 (Xeon 8573C), PostgreSQL
16 on the local SSD, store CPUs 0–1, worker CPUs 2–3, two .NET processors, `DOTNET_TieredPGO=0`, 64 warm-up
runs and LZ4 WAL compression. All 60 measurements qualified. The disk check passed with fdatasync moving
from 37 to 38 µs (2.7% drift). Rates are median runs/s for workflows and jobs/s for
dispatch. Spread is maximum divided by minimum. WAL is the median per run or job.
See the [individual rounds](../architecture/benchmarks/528-sync-gate.csv) and
[scoreboard](../architecture/benchmarks/528-campaign.csv).

| Cell | Base rate (range, spread) | Combined rate (range, spread) | Rate change | WAL bytes per unit, base → combined | WAL change |
|---|---:|---:|---:|---:|---:|
| `srv:2048` | 2,399.0 (2,047.8–2,507.3, 1.22×) | 1,773.9 (1,652.4–1,859.4, 1.13×) | -26.1% | 4,859.2 → 4,932.9 | +1.5% |
| `emb:2048` | 1,404.3 (1,369.3–1,455.8, 1.06×) | 906.4 (820.0–969.2, 1.18×) | -35.5% | 10,498.4 → 11,327.9 | +7.9% |
| `drain:hosted:Fifo:20000` | 16,110.4 (15,781.3–16,157.1, 1.02×) | 18,166.5 (18,001.2–18,332.8, 1.02×) | +12.8% | 582.7 → 636.6 | +9.3% |
| `drain:hosted:Relaxed:20000` | 12,167.3 (12,012.1–12,200.0, 1.02×) | 11,456.3 (11,266.3–11,519.5, 1.02×) | -5.8% | 969.2 → 1,276.3 | +31.7% |
| `srv:20000` | 2,501.4 (2,471.1–2,526.8, 1.02×) | 1,858.1 (1,791.4–1,901.8, 1.06×) | -25.7% | 4,902.4 → 4,973.5 | +1.5% |
| `emb:20000` | 1,409.9 (1,334.5–1,515.4, 1.14×) | 522.8 (413.4–1,208.1, 2.92×) | -62.9% | 10,563.1 → 11,104.3 | +5.1% |

**Decision.** Leave the T-02c performance gate open. Server WAL stayed inside the 3% band at both depths.
Throughput fell outside it. The combined server issued about four extra statements per run. The newer base
checks the deployment on start and checks for unconfirmed external effects on each of the three completions.
These checks remain in place. The comparison spans both branches and cannot assign a cost to the extraction
alone. Embedded throughput at 20,000 runs varied widely (2.92× spread). The timed revision also failed
the retained-row scan test before the supervision correction. Its embedded results do not establish the
performance of that correction. FIFO gained throughput at higher WAL cost. Relaxed lost throughput and
wrote more WAL. Only phase 7 of the dispatch plan can certify the combined stack.

**Checks.** Server passed 41/41, including the two-host and waiting-tenant tests. Architecture passed 52/52.
Durable passed 652 of 705, with 52 skipped for separate fixtures and one failure in
`CompletionUpdatesOnIntentExecuteAsHotUpdatesAbovePointNineRatio` (0.238 against 0.90). That test passed
alone. The retained-row scan test passed alone and in the full suite after `5cfdae10`. The Release solution
build and fast gates passed.

**VM use.** Lane B used two T1 sessions, each rounded up to one hour. The first ended during setup before
the sync. The second ran this batch. Both resource groups were deleted. Estimated compute was $0.904 at
$0.452/hour. This excludes storage and network charges.

### T-02c matched controls and recovery (2026-12-12 UTC)

The initial control was `610c0d7f` with the 0038 HOT correction. The final control was `219bae94`
after Lane A handed over 0039 and the lease renewal fix. The acceptance
baseline remains `713e688c`. All rates compare arms in the same batch. The
[summary](../architecture/benchmarks/528-t02c-summary.csv) gives medians, extrema, spread,
variation, CPU, statements, commits and WAL. The [rounds](../architecture/benchmarks/528-t02c-rounds.csv)
include individual statement counts and times. The [compressed CSV](../architecture/benchmarks/528-t02c-telemetry.csv.gz)
retains the statement traces, WAL record groups and completion checks keyed by batch, round, arm and cell.
A zero in a statement column means the trace did not show a separate statement of that shape. A permit
probe inside a function call counts as part of that statement.

Each batch used a dedicated Central US D8ds_v5, PostgreSQL 16 on its local SSD, store CPUs 0–1,
worker CPUs 2–3, two .NET processors, `DOTNET_TieredPGO=0` and LZ4 WAL with all three durability
settings on. The runner reversed arm order on alternate rounds. Every batch included hosted FIFO
and Relaxed at 20,000 jobs. We used the same Release net10.0 drivers from `610c0d7f` with the
embedded trace from `a2eb3f0a`. Pre-sync builds omit the unavailable development-defaults and
committed-lease settings. Workflow checks include 64 internal warm-up runs, all three steps,
zero slots, successful carriers, no pending or open work and zero pool and tenant counts. After
`stages` we also checked dispatch after timing, counting 20,200 successful bench-pool intents
including 200 internal warm-ups, with no pending, open or held rows and zero pool, tenant, shard
and key counts. The pre-sync store has no shard-held table. WAL in the tables is the statement
counter per measured completion. The independent WAL windows include other records and headers.

**Three-round diagnosis at 2,048 runs.** Each row below comes from the `stages` batch. The 0038
control includes the evidence-only commit after the supervision correction.

| Arm | Revision | Server runs/s | Embedded runs/s | Server statements/run | Embedded pending reads | Embedded supervision calls |
|---|---|---:|---:|---:|---:|---:|
| Original | `713e688c` | 2,098.5 | 1,380.7 | 0.329 | 367 | 23 |
| Extraction | `b1bf7234` | 2,276.6 | 1,382.6 | 0.312 | 358 | 22 |
| Sync with dispatch | `1f525fe0` | 1,796.9 | 796.7 | 4.397 | 1,043 | 98 |
| Supervision correction | `5cfdae10` | 1,717.7 | 911.7 | 4.421 | 1,449 | 127 |
| 0038 control | `610c0d7f` | 1,757.9 | 914.2 | 4.413 | 1,475 | 126 |

The extraction alone showed no loss here. The sync added exactly 6,144 effect checks and 2,048
deployment reads. The median number of server recovery sweeps stayed at six between original and
control. Slot and step calls rose from 330 and 334 to 387 and 446. The supervision correction cut
median total embedded supervision time from 984 to 68 ms. It left the extra polling in place.
Migration 0038 fixed HOT behavior under an older snapshot and had little effect on these rates.

In `reads`, grouping just the effect reads (`effect`) cut their median count from 6,144 to 1,057
and raised the server rate from 1,695.5 to 1,886.7 runs/s. Also yielding before the deployment
lookup (`candidate`) gave 2,007.6 runs/s. Only the latter arm changed the embedded pump. It cut
pending reads from 1,517 to 374 and queued grants from 117 to zero. The embedded rate rose from
919.7 to 1,335.8 runs/s. The effect-only arm gave 923.4.

In `fences`, grouping starts behind the previous registry query with batched permit reads
(`barrier`) gave 1,824.8 server runs/s. Moving permit checks into the lane call (`fused`) gave
1,915.2 versus 2,429.3 on the original. The latter prototype still needed to serialize an
already-materialized carrier with a concurrent permit writer. Both used the same embedded pump
and its dispatch binary. All temporary arms in these two batches start from `610c0d7f`.

In `scheduling`, `seal` (`893da7ad`) used a one-millisecond window for identical start lookups
and the carrier locking described in DR-1. Adding a one-millisecond lane delay for queues with
at least two entries (`pace`) reduced server statements from 0.555 to 0.441 per run but reduced
throughput from 1,946.0 to 1,819.5. We discarded that delay. Original server throughput was
2,424.7. Embedded throughput was 1,403.0 on the original and 1,374.8 on `seal`.

**Acceptance batch (`gate`).** Five rounds with a 64-run warm-up qualified 90 of 90 timed cells.
Fdatasync moved from 50 to 47 µs (6%). Each row shows median rates followed by the WAL bytes
per completion on the same three builds. Percentages use unrounded ratios.

| Cell | Original | 0038 control | Lane B | B vs original | B vs control | WAL, original → control → B |
|---|---:|---:|---:|---:|---:|---:|
| Server 2,048 | 2,271.7 | 1,758.4 | 2,002.8 | −11.84% | +13.90% | 4,856.8 → 4,932.4 → 4,925.6 |
| Server 20,000 | 2,357.6 | 1,813.1 | 2,002.7 | −15.05% | +10.46% | 4,901.8 → 4,970.4 → 4,966.2 |
| Embedded 2,048 | 1,404.5 | 960.9 | 1,383.9 | −1.47% | +44.02% | 10,491.3 → 11,351.0 → 10,496.3 |
| Embedded 20,000 | 1,392.2 | 991.9 | 1,350.3 | −3.01% | +36.13% | 10,558.7 → 11,106.8 → 10,568.4 |
| FIFO 20,000 | 15,717.5 | 20,570.5 | 20,599.0 | +31.06% | +0.14% | 583.5 → 638.0 → 637.2 |
| Relaxed 20,000 | 11,793.6 | 11,094.3 | 11,139.6 | −5.55% | +0.41% | 966.2 → 1,281.9 → 1,280.0 |

At 20,000 server runs, statements/run went from 0.294 to 4.386 to 0.529. The candidate issued
2,454 deployment queries and checked permits inside lane calls. The control issued 20,000 and
60,000 separate reads respectively. Store CPU went from 0.294 to 0.569 to 0.371 ms/run, and
worker CPU from 0.791 to 1.055 to 0.920 ms/run. The candidate still made 3,857 slot calls
and 4,075 handoffs versus 3,030 and 2,802 originally. Recovery sweeps were 36, 46 and 42.
Server WAL rose 1.42% and 1.31% over the original. Neither server rate gain over the control
cleared twice the session CV here.

At 20,000 embedded runs the pump change reduced median pending reads from 11,626 to 3,705,
queued grant calls from 704 to zero, and supervision calls from 1,025 to 290. The original made
3,810, zero and 238 respectively. The remaining 3.01% shortfall sits inside the session's
variation. Fused completion execution time was 8.44, 13.74 and 9.38 seconds, direct admission
4.69, 7.41 and 5.01 seconds and supervision 1.25, 4.48 and 1.59 seconds. These totals overlap
and include waits. The combined stack retains its generation and live-lease predicates and
locked capacity checks. Both embedded gains over the control cleared the decision rule. Relaxed
had already lost throughput on the control. Neither guard regressed from the control.

**Adding the checks to the old stack.** In the `attribution` batch we built three temporary
variants of `b1bf7234`. The first (`extracted`) ran unchanged. The second (`guard`) added
the three kernel files containing the permit fence and carrier lock. The third (`routed`)
also backported the one-millisecond grouping and the tenant deployment read for the registered
benchmark tenant, using the older endpoint registration signature. The old runtime kept its
own checks throughout. The fourth arm was `893da7ad`. These were three exploratory rounds
with fdatasync at 43 µs before and after.

| Server 2,048 | Runs/s | Store ms/run | Worker ms/run | Slot calls | Handoffs | Deployment reads |
|---|---:|---:|---:|---:|---:|---:|
| Extraction | 2,478.6 | 0.282 | 0.728 | 311 | 312 | 0 |
| Add permit fence | 2,295.5 | 0.310 | 0.792 | 295 | 306 | 0 |
| Also refresh deployment | 1,947.1 | 0.379 | 0.930 | 406 | 442 | 263 |
| Lane B | 2,052.2 | 0.367 | 0.884 | 413 | 450 | 255 |

The fence alone cost 7.4% by median, inside twice the session CV. Both checks together cost
21.4% and reproduced the increase in lane calls. The registry read changes how starts arrive at
the lanes. More flushes do the same number of transitions. Counting only the time PostgreSQL
spends selecting deployment rows misses this cost. We cannot safely substitute a cached routing
decision or a process-local permit flag. Both the drain and the permit can arrive on another host.

**Stack boundary.** The timed commits precede the 0039 shard change and the renewal fix.
Lane A found a deadlock between batch renewal and fused completion on a separate 0039 build.
The agreed fix in `219bae94` releases peer locks before retrying busy renewals. Lane B kept
its completion lock order. The three commits above `610c0d7f` replayed unchanged on the handoff
as `2d928572`, `26f2ac1c` and `fc7ca024`. The combined tip passed Release with zero warnings,
Server 45/45, Durable 657 with 52 separate-fixture skips, Architecture 52/52, both dedicated
PostgreSQL crash cases and fast gates. The frozen comparisons cannot certify this rebased stack.
Final figures belong to phase 7.

**Rebased acceptance batch (`gate2`).** After timing we found a separate issue during
code review. A successful step with an invalid state could throw before the server checked its
unconfirmed permit. The regression timed out on `fc7ca024`. Commit `7a6878dc` routes that case
through the host permit check first and forces the deployment timer continuation to run asynchronously
so a completed timer cannot remove an unpublished group. The fifth permit test now passes. The
Release build, both crash tests, fast gates, Server 46/46, Durable 657 with 52 fixture skips and
Architecture 52/52 passed on this commit.

On a fresh T1 the original was `713e688c`, the matched handoff was `219bae94` and the final Lane B
build was `7a6878dc`. The same drivers and pins ran five rounds after 64 warm-up runs. Fdatasync
moved from 37 to 40 µs (8%). All 90 timed cells qualified.

| Cell | Original | Handoff | Lane B | B vs original | B vs handoff | WAL, original → handoff → B |
|---|---:|---:|---:|---:|---:|---:|
| Server 2,048 | 2,122.7 | 1,672.9 | 1,892.4 | −10.85% | +13.12% | 4,858.1 → 4,932.7 → 4,924.4 |
| Server 20,000 | 2,411.2 | 1,805.4 | 1,967.3 | −18.41% | +8.97% | 4,907.3 → 4,969.2 → 4,979.4 |
| Embedded 2,048 | 1,384.8 | 891.5 | 1,371.1 | −0.99% | +53.80% | 10,499.5 → 11,414.5 → 10,497.5 |
| Embedded 20,000 | 1,368.1 | 1,084.7 | 1,317.6 | −3.69% | +21.47% | 10,566.7 → 11,071.4 → 10,564.9 |
| FIFO 20,000 | 15,398.8 | 20,511.7 | 20,354.1 | +32.18% | −0.77% | 584.7 → 637.9 → 637.3 |
| Relaxed 20,000 | 11,708.4 | 11,350.2 | 11,394.1 | −2.68% | +0.39% | 966.5 → 1,228.6 → 1,234.7 |

All four workflow gains over the handoff exceeded both 3% and twice the session CV. Both dispatch
guards held. At 20,000 server runs the final build issued 2,550 deployment queries, 3,856 slot calls
and 4,043 handoffs. The original issued zero, 2,974 and 2,763 respectively. The handoff used 4.377
statements/run versus 0.525 after the changes and 0.288 originally. Store CPU dropped from 0.587 to
0.414 ms/run and worker CPU from 1.057 to 0.928, still above the original 0.302 and 0.773 ms/run.

At 20,000 embedded runs, the handoff made 1,071 supervision calls and 12,376 pending reads. The
final build made 291 and 3,722, close to the original 240 and 3,825. Queued grants fell from 639 to
zero. The remaining gap was smaller than the variation in the original arm. Relative to the original,
median completion statement time was 9.69 vs 8.77 seconds, supervision 1.61 vs 1.15 and direct
admission 5.08 vs 4.79. The timing data localize the extra work but cannot separate trigger cost
from lock waits. We kept the live-lease checks and the completion lock order agreed with Lane A.

**Warm repeat.** We verified the frozen binaries against their checksums before uploading. The
five-arm session `warm` failed qualification. In round 1 the original `713e688c` deadlocked
on `intent` at embedded depth 20,000 (SQLSTATE 40P01). The PostgreSQL log showed fused completion
and lease renewal waiting on one another. This build predates the renewal fix. We excluded the
whole session, retained its 149 completed measurements as diagnostics, and left the failed
row's metrics blank. Its last CSV value belonged to a 2,048-run warm-up. We repeated all six
cells from scratch using the three builds from `gate2`.

In `warm2` each timed cell followed three 2,048-run warm-ups. All 90 cells qualified in five
interleaved rounds. Fdatasync moved from 36 to 39 µs (8%).

| Cell | Original | Handoff | Lane B | B vs original | B vs handoff | WAL, original → handoff → B |
|---|---:|---:|---:|---:|---:|---:|
| Server 2,048 | 2,882.3 | 2,124.3 | 2,238.5 | −22.34% | +5.38% | 4,856.7 → 4,915.5 → 4,923.1 |
| Server 20,000 | 2,747.3 | 2,087.6 | 2,215.1 | −19.37% | +6.11% | 4,900.8 → 4,962.2 → 4,968.9 |
| Embedded 2,048 | 1,403.5 | 990.5 | 1,348.1 | −3.95% | +36.10% | 10,496.9 → 11,218.3 → 10,469.1 |
| Embedded 20,000 | 1,280.2 | 1,078.3 | 1,288.7 | +0.66% | +19.51% | 10,567.0 → 10,981.9 → 10,564.3 |
| FIFO 20,000 | 15,504.4 | 20,487.3 | 20,179.2 | +30.15% | −1.50% | 583.1 → 636.8 → 637.3 |
| Relaxed 20,000 | 11,538.0 | 11,329.0 | 11,240.5 | −2.58% | −0.78% | 965.7 → 1,234.3 → 1,235.3 |

**Decision.** Keep the fixes against the matched handoff. Server gains cleared the decision rule
in the gate batch and at 20,000 warm runs. The shallow warm server gain did not clear twice the
session CV. Both embedded improvements cleared the rule in both batches. Neither dispatch guard
lost more than 1.50% relative to the handoff. The original 3% server WAL bound held at both
depths, but the throughput bound failed at both, even warm. The warm 20,000-run server used
3,910 slot calls and 4,162 handoffs versus 2,873 and 2,584 originally. We kept the permit and
deployment safeguards. T-02c stays open and T-03 has not started.

**VM use.** The two dedicated Lane B sessions ran from 06:28:53 to 07:49:06 and from 08:01:02
to 10:23:08 UTC on December 12, including deletion time. Azure reported both resource groups
absent. The script rounded 1.34 and 2.37 hours up to two and three hours respectively, or
$2.260 estimated compute at $0.452/hour. Lane B's cumulative rounded compute including the
earlier sync is $3.164. Billing had not settled. Storage and network charges are separate.
Before provisioning, the lanes reserved $14.504 for previous use and up to $30 each for new
sessions, within the shared $90 cap. These sessions draw from Lane B's $30.

**After timing.** Lane A supplied `13cbfb96` after the last VM was deleted. Its allocator change
is 0040 in `handoff_relaxed_shard_batch`. The Lane B changes replayed unchanged as `04f918ae`,
`5f730c04`, `0cf51cb2` and `69b86bf8`. This handoff is outside the timed comparisons above.
After the rebase, the Release build passed without warnings. With `BIFROST_ALLOCATION_TEST_CONN`
set, Server passed 46/46, Durable passed 658 with 52 fixture-dependent skips, and Architecture
passed 52/52. Both dedicated PostgreSQL crash checks and fast gates passed. Durable has no
reference to `Bifrost.Platform.Contracts`.

### T-02c server CPU and binding batches (2026-12-12 UTC)

**Worker budget.** The T1 benchmark pins the process to two logical CPUs. To reach 97% of
the original median rate, the process can spend at most `2,000,000 / (0.97 × original runs/s)`
microseconds of worker CPU per run, even at full utilization. We used the process CPU time in
`BenchCpu` and the medians in `528-t02c-rounds.csv`. These are necessary limits for the
measured throughput target. Waiting on I/O or running the two threads on sibling hyperthreads
can make the target harder to reach.

| Session | Server depth | Original µs/run | Lane B µs/run | Maximum µs/run | Deployment SELECT execution µs/run |
|---|---:|---:|---:|---:|---:|
| gate2 | 2,048 | 882.7 | 931.4 | 971.3 | 1.47 |
| gate2 | 20,000 | 772.5 | 927.9 | 855.1 | 1.59 |
| warm2 | 2,048 | 630.3 | 769.8 | 715.4 | 1.41 |
| warm2 | 20,000 | 673.5 | 811.7 | 750.5 | 1.55 |

At 20,000 runs the worker would have needed to shed at least 72.8 µs/run in `gate2`
and 61.2 µs/run in `warm2` at those median costs. Optimizing the database execution time of
the registry SELECT alone cannot close that gap. The last column measures PostgreSQL time,
excluding network waits, client work and changes in batch size. At shallow depth in `gate2`
the worker fits this ceiling, so the calculation alone cannot explain that miss.

**Start batching trial on 0040.** We counted binding requests and items in the HTTP/2
pump with two interlocked additions per batch. Both arms used the same temporary binary
from `664ba2dc`. The `current` arm drained the channel immediately. In `yield`, after
`WaitToReadAsync` succeeded, the pump called `Task.Yield()` once if the first item was
a workflow start. We took the difference in counters around the measured workflow run.
Every measured server cell sent 2,048 binding items. The counters show aggregate traffic,
so we cannot tell which individual lookup groups split across requests.

Each session ran three alternating rounds on a centralus D8ds_v5 (Xeon 8573C) with
TieredPGO off. The 64-run warm-up session (`route`) had fdatasync 34 → 35 µs. After three
2,048-run warm-ups (`routewarm`) it was 37 → 34 µs. All 48 measurements passed the work,
residual count and WAL window checks. The table shows medians for 2,048 server workflows.

| Session | Arm | Runs/s | Worker µs/run | Registry reads | Binding requests | Slot calls | Handoffs |
|---|---|---:|---:|---:|---:|---:|---:|
| route | current | 2,016.7 | 897.9 | 232 | 257 | 394 | 420 |
| route | yield | 1,887.4 | 955.4 | 231 | 246 | 386 | 421 |
| routewarm | current | 2,367.0 | 738.0 | 230 | 275 | 390 | 420 |
| routewarm | yield | 2,334.2 | 744.9 | 240 | 267 | 390 | 423 |

**Discard the yield.** Fewer HTTP requests did not translate into fewer handoffs or lower
worker CPU. The server medians fell 6.41% and 1.39%. Neither difference exceeded twice the
session CV. The embedded medians also fell 3.90% and 2.07% with identical embedded code.
Both dispatch guards stayed within 1%. The trace archive includes one `binding-rpc` record
per measured server cell. This trial tests scheduling at one depth. The acceptance comparison
against `713e688c` remains open. We made no product change.

**VM use.** Azure creation completed at 10:37:32 UTC and resource-group deletion was verified
at 10:56:56 UTC on December 12. This was 0.32 hours including teardown, rounded to one hour
($0.452 estimated compute). Lane B now totals $3.616 including sync, with $2.712 charged
against its $30 reservation by this estimate. Storage, network and settled billing remain separate.

### T-02c attempt isolation and supervision handoff (2026-12-12 UTC)

At `37ddca46`, a deterministic HTTP/2 reproduction delivered the response for attempt 2,
then the late response for attempt 1 on the same work ID with a different lease. Reading the
continuation for attempt 2 returned `attempt-1`. The regression now holds the first HTTP
request open while the recovered lease finishes. It verifies both continuations, a third
attempt's independent HTTP 503 retry flag and public executor lookup. We keep the correction
for lease isolation regardless of performance.

Lane A supplied `fd7e431a` on `13cbfb96`, bounding the recent carrier search with a fallback
for older work. All seven commits replayed unchanged. The combined control is `93dacdbc`
and the correction is `740603d1`. Release built with zero warnings. In the first Server run,
one terminal permit test timed out waiting for a blocked SQL statement. Without changing
the timeout or assertions, all five permit cases passed three consecutive times and the
full PostgreSQL rerun passed 47/47. Durable passed 660 with 52 fixture skips, Architecture
passed 52/52 and both dedicated crash tests passed. We moved the regression's comment to
its declaration to clear the only fast-gate finding. No cause was established for the timeout.

**Matched T1 gate after the handoff.** We verified the frozen original against the previous
checksums. Both new Release builds used Lane A's dispatch census. We ran five interleaved
rounds per session on a dedicated Xeon 8370C D8ds_v5 in centralus with the section 3 pins,
LZ4 WAL compression and `DOTNET_TieredPGO=0`. With a 64-run warm-up fdatasync went from 57
to 61 µs. With three 2,048-run warm-ups it went from 59 to 52 µs. All 180 measurements
qualified, including completion, residual count and WAL window checks.

| Session | Cell | Original 713e688c | Control 93dacdbc | Attempt 740603d1 | vs original | vs control |
|---|---|---:|---:|---:|---:|---:|
| attempt64 | Server 2,048 | 2,247.7 | 1,793.9 | 1,711.2 | −23.87% | −4.61% |
| attempt64 | Server 20,000 | 2,176.6 | 1,878.8 | 1,884.7 | −13.41% | +0.31% |
| attempt64 | Embedded 2,048 | 1,391.4 | 1,398.7 | 1,375.3 | −1.16% | −1.67% |
| attempt64 | Embedded 20,000 | 1,387.3 | 1,447.5 | 1,345.0 | −3.05% | −7.08% |
| attempt64 | FIFO 20,000 | 15,783.2 | 20,097.6 | 19,943.8 | +26.36% | −0.77% |
| attempt64 | Relaxed 20,000 | 10,688.4 | 10,907.5 | 10,973.4 | +2.67% | +0.60% |
| attemptwarm | Server 2,048 | 2,562.8 | 2,205.6 | 2,175.5 | −15.11% | −1.36% |
| attemptwarm | Server 20,000 | 2,446.4 | 2,092.0 | 2,084.2 | −14.81% | −0.37% |
| attemptwarm | Embedded 2,048 | 1,431.3 | 1,463.3 | 1,431.8 | +0.03% | −2.15% |
| attemptwarm | Embedded 20,000 | 1,318.3 | 1,386.2 | 1,489.3 | +12.97% | +7.44% |
| attemptwarm | FIFO 20,000 | 15,921.8 | 20,193.0 | 20,423.1 | +28.27% | +1.14% |
| attemptwarm | Relaxed 20,000 | 10,747.4 | 10,928.9 | 10,692.7 | −0.51% | −2.16% |

The server WAL increases over the original were 1.37% and 1.36% with 64 warm-up runs,
1.23% and 1.33% warm. Both dispatch guards held against the control. Server throughput
missed the 3% bound at both depths in both sessions. The attempt fix did not produce a
reliable server speedup. We retained it to prevent a stale continuation from being applied
under a recovered lease.

At 20,000 warm runs the original and corrected server used 0.775 and 0.879 ms of worker CPU
per run. Even with two fully utilized workers the 97% target allows 0.843 ms. The corrected
server made 2,562 fresh deployment reads, 4,056 slot calls and 4,223 handoffs versus zero,
3,230 and 2,991 originally. The control already made 2,643, 4,058 and 4,309. The extra work
predates the attempt correction and agrees with the additive routing and permit trials above.

The embedded benchmark has no dependency on Bifrost.Server. The two combined arms used
identical embedded source. At 20,000 runs the 7.08% drop against control reversed to a 7.44%
gain warm, both below twice the respective CV. Completion statement time moved from 7.21
to 9.99 seconds, then from 8.72 to 7.56 warm. Supervision took 0.13 seconds on the corrected
arm versus 1.11 originally, and 0.22 versus 1.11 warm. Completion time includes waits. These
measurements do not establish a causal embedded regression from the server fix. Final
performance claims remain with phase 7.

**VM use.** The VM ran from 11:23:10 to 12:37:38 UTC on December 12, including teardown.
Azure confirmed the group was absent. The session used 1.24 hours, rounded to two hours
($0.904). Lane B cumulative estimated compute is $4.520 including sync, with $3.616 inside
the new $30 reservation. This excludes network and storage charges pending billing.

### T-02c payload lifetime, stream isolation and pacing (2026-12-12 UTC)

We froze the combined branch at `8469a795`. A sampled .NET thread trace on the T1 host
showed contention in the resident payload dictionary. Each handoff published the same
payload to the current worker and to the initial dispatch cache. The next step ran on the
same worker and never consumed the cached copy. The three-step integration test found
24 retained payloads after 24 completed workflows. Removing the second write (`15e02218`)
reduced this to zero. The retention fix stands on the memory regression. We found no
reliable throughput gain from it.

The executor also removed active streams by work ID alone. In the new overlapping-lease
test, cancelling the older HTTP request left the operator unable to cancel the newer one
(0 streams instead of 1). With per-stream ownership (`8ce7fc2f`), the recovered lease's
heartbeat survived, the operator stopped its stream and the last heartbeat disappeared.
The new test passed three consecutive times. Release built without warnings. Server passed
48/48, Server SDK 6/6, Architecture 52/52, Durable 660 with 52 skips, both dedicated
PostgreSQL crash tests and fast gates passed. The suites used a disposable PostgreSQL 16
database with `BIFROST_ALLOCATION_TEST_CONN` set.

**Exploratory runs.** Three interleaved rounds on a dedicated Central US D8ds_v5
(Xeon 8370C), warm-up 64, TieredPGO off and section 3 pins. All 63 cells qualified,
including hosted FIFO and Relaxed at 20,000 jobs. Fdatasync was 53 → 53 µs for
`paceprobe` and 53 → 58 µs for `retention`. The table gives medians for 2,048 HTTP workflows.

| Session | Arm | Runs/s | Worker µs/run | Deployment reads | Slot calls | Handoffs |
|---|---|---:|---:|---:|---:|---:|
| paceprobe | frozen | 1,761.9 | 1,043 | 258 | 411 | 432 |
| paceprobe | round | 1,822.7 | 1,026 | 256 | 404 | 417 |
| paceprobe | cheap | 1,718.7 | 1,071 | 258 | 432 | 447 |
| retention | frozen | 1,802.7 | 1,029 | 248 | 412 | 445 |
| retention | fresh | 1,769.6 | 1,056 | 247 | 411 | 448 |
| retention | wire | 1,838.2 | 1,015 | 253 | 413 | 444 |
| retention | wave | 1,796.9 | 1,040 | 378 | 466 | 526 |

`round` lowered the handoff wait threshold from eight starts to four. `cheap` also
shortened the quiet period from 50 to 10 µs. Neither cleared twice the 5.72% CV.
`fresh` removed the redundant cache write. On that arm, `wire` used the HTTP request
pipe and buffered a single terminal frame until request completion. `wave` replaced
the deployment timer with a yield and forced an asynchronous continuation in the
lane pacer. The latter increased deployment reads 53% over `fresh`. None cleared
twice the 3.08% session CV. We kept the cache correction and left the pacing,
deployment and HTTP defaults unchanged. These comparisons are exploratory.

### T-02c HTTP frames and deployment groups (2026-12-12 UTC)

We sampled the server benchmark process on the same T1 VM in separate diagnostic runs.
After three 2,048-run warm-ups, we attached Linux perf to that process during the
20,000-run cell and matched instruction addresses to .NET method maps. In the 6.4 seconds
ending 600 ms before the last sample for `8ce7fc2f`, the first recognized component in
2,812 of 9,206 stacks was System.Text.Json. This classification counts one component
per stack. It does not estimate the time saved by a particular change.

All 81 measurements in the next two exploratory sessions passed the completion,
residual and WAL checks, including both hosted dispatch controls. We used section 3
pins with TieredPGO off and three interleaved rounds per session. Fdatasync moved
from 59 to 55 µs in `burstwarm` and 55 to 58 µs in `frames`. These are 2,048-run
HTTP medians. The full ranges and dispatch medians are in `528-t02c-summary.csv`.

| Session | Arm | Runs/s | Worker µs/run | WAL B/run | Deployment reads | Handoffs |
|---|---|---:|---:|---:|---:|---:|
| burstwarm | original | 2,532.3 | 730 | 4,861 | 0 | 334 |
| burstwarm | frozen | 2,184.3 | 825 | 4,922 | 256 | 455 |
| burstwarm | streams | 2,226.3 | 807 | 4,927 | 256 | 461 |
| burstwarm | combined | 2,337.1 | 799 | 4,920 | 353 | 376 |
| frames | original | 2,065.1 | 906 | 4,865 | 0 | 335 |
| frames | frozen | 1,764.0 | 1,063 | 4,931 | 266 | 435 |
| frames | stacked | 2,049.2 | 940 | 4,919 | 368 | 400 |
| frames | stackedfair | 2,038.5 | 942 | 4,926 | 370 | 402 |
| frames | bound | 2,050.1 | 908 | 4,922 | 324 | 422 |

`original` is `713e688c`, `frozen` is `8469a795` and `streams` is `8ce7fc2f`.
After three 2,048-run warm-ups, `combined` gained 7.0% over frozen but remained
7.7% behind original. It used the HTTP request and response pipes, reused the step
URI per resolved endpoint, enlarged the response reader buffer and deferred result
text until needed. The step lane waited for slot groups with four starts. Eight
waiters could release a deployment group before its 1 ms timer. The group closed
before its database snapshot, so later starts still issued a fresh lookup.

After a 64-run warm-up, `stacked` read complete UTF-8 frames directly, kept the text
reader for fragmented or alternate input, and allocated memo storage on first use.
`stackedfair` also yielded to the global queue while pacing. `bound` instead raised
the eight-waiter threshold to twelve. The original ranged from 1,954.2 to 2,534.2
runs/s. The 16.2% gain of `stacked` over frozen fell short of twice the 11.5% session
CV. These trials leave the acceptance gate open.

**Request parsing.** In `spans` all 54 measurements qualified after three 2,048-run
warm-ups. Fdatasync went from 55 to 53 µs. The three-round HTTP medians at depth 2,048
were 2,529.8 for original, 2,203.1 for frozen and 2,373.8 for `stacked`. The `span`
arm deserialized a complete, contiguous request directly with the same contract options.
For split bodies and preambles it kept the streaming serializer. It reached 2,403.7 runs/s,
up 9.1% over frozen and down 5.0% from original. WAL was 4,918.5 versus 4,858.7 B/run.
The 1.3% difference from `stacked` was below the 3.41% decision threshold. The unchanged
Relaxed dispatch control on `stacked` also fell 4.8% relative to frozen.

We tried waiting for 16 callers or 2 ms (`wide`) and 12 callers or 3 ms (`cohort`).
Deployment reads fell from 353 with `span` to 180 and 237. Throughput fell to 2,261.9
and 2,331.6 runs/s. We dropped both longer waits. The five-round candidate keeps the
eight-caller window, checks cancellation before parsing a buffered request, and sets
the four-start threshold in the kernel so all three benchmarks use the same defaults.

### T-02c five-round HTTP comparison (2026-12-12 UTC)

`trialspan` combines the request and frame changes with lazy per-attempt memo storage,
the eight-waiter deployment window and the four-start handoff threshold. It preserves
the deployment read before routing, the fenced effect checks, and the timeout on
sparse queues. We built all three benchmarks from this source. Each session alternated
them with `713e688c` and frozen `8469a795` on the same Central US D8ds_v5, with the
section 3 pins and TieredPGO off.

Discard `pipe64` in full. The original hit PostgreSQL 40P01 in
`TryRecordAndLeaseDirectBatchAsync` during the first embedded 20,000-run cell.
We retained the other 89 rows for diagnosis and left the failed metrics blank.
Fdatasync moved from 53 to 57 µs. We repeated all six cells with unchanged binaries.

All 90 rows qualified in `pipewarm` (three 2,048-run warm-ups, 57 → 56 µs) and all
90 in `piperepeat` (64-run warm-up, 53 → 56 µs). The table shows median rates.
See `528-t02c-summary.csv` for ranges and `528-t02c-rounds.csv` for each round.

| Warm-up | Cell | Original | Frozen | Trial | Trial vs original | Trial vs frozen |
|---|---|---:|---:|---:|---:|---:|
| 64 | Server 2,048 | 2,120.9 | 1,787.8 | 1,998.3 | −5.78% | +11.77% |
| 64 | Server 20,000 | 2,218.1 | 1,953.7 | 2,180.1 | −1.71% | +11.59% |
| 64 | Embedded 2,048 | 1,430.0 | 1,415.3 | 1,406.6 | −1.64% | −0.61% |
| 64 | Embedded 20,000 | 1,331.0 | 1,361.4 | 1,388.2 | +4.30% | +1.97% |
| 64 | FIFO 20,000 | 15,966.9 | 20,327.5 | 20,277.1 | +26.99% | −0.25% |
| 64 | Relaxed 20,000 | 10,856.5 | 11,019.4 | 11,073.4 | +2.00% | +0.49% |
| Extended | Server 2,048 | 2,595.3 | 2,285.2 | 2,440.7 | −5.96% | +6.80% |
| Extended | Server 20,000 | 2,486.1 | 2,125.5 | 2,482.3 | −0.15% | +16.79% |
| Extended | Embedded 2,048 | 1,448.2 | 1,453.4 | 1,460.0 | +0.81% | +0.45% |
| Extended | Embedded 20,000 | 1,457.3 | 1,388.4 | 1,337.7 | −8.21% | −3.65% |
| Extended | FIFO 20,000 | 16,075.6 | 20,447.7 | 20,156.8 | +25.39% | −1.42% |
| Extended | Relaxed 20,000 | 10,535.3 | 11,023.0 | 11,071.1 | +5.09% | +0.44% |

**Decision.** Keep T-02c open. Server WAL rose by 0.95–1.19% over original. At
20,000 both server throughput gains cleared twice the session CV. At 2,048 the gain
over frozen after 64 warm-ups fell short of twice the 8.15% CV. The extended embedded
20,000 control also crossed the 3% guard. Its session CV was 6.80%, so this
comparison does not establish a cause. At shallow depth after extended warm-up
the server needs 2,517.4 runs/s to pass. The trial spent 772 µs of worker CPU
per run compared with 717 µs for original.

Release built without warnings. With PostgreSQL configured, Server passed 53/53,
SDK 10/10, Architecture 52/52, Durable 660 with 52 skips. Both crash checks and
fast gates passed. Coverage includes fragmented input, cancellation, trailing JSON,
frame order, preambles, Unicode, memo publication and deployment group isolation.

### T-02c state encoding and binding queue (2026-12-12 UTC)

Two further exploratory comparisons with three extended warm-ups and three rounds
each qualified 126/126 cells. In `digests` (52 → 53 µs), hashing raw UTF-8 and sizing
the state directly (`raw`) raised the HTTP 2,048 median from 2,453.2 to 2,492.2 runs/s.
The 1.59% gain fell below twice the 4.24% session CV. Writing each signed token
into one string (`token`) gave 2,444.2. Setting the deployment threshold to four
(`early`) or ten (`late`) on that version gave 2,389.0 and 2,492.1. Neither the
digest nor token bytes changed in the reference examples.

In `bindingq` (51 → 52 µs), `raw` reached 2,468.6 runs/s versus 2,598.7 original.
The binding request pipe and pre-sized collections (`compact`) gave 2,420.9, or
2,432.0 with a ten-request threshold (`aligned`). Inline start continuations
(`inline`) gave 2,417.8, or 2,403.7 with the collection changes (`serial`).
We dropped these experiments and kept the HTTP changes isolated.

**Test attribution.** The empty standalone admission test counted an unrelated
`grant_workflow_batch` query. We reproduced it in isolation with a different
activity parent. `ff8bb7a5` limits the listener to the admission execution context.
Injecting a SELECT inside that context failed the zero-SQL assertion. After removing
the probe, five consecutive isolated runs and the branch's 48 Server tests passed.

**First VM.** From provisioning at 20:02:43 UTC until verified deletion at
23:42:08 UTC on December 12, we reserved 3.66 hours, rounded to four at $0.452/hour.
The estimated $1.808 brings Lane B to $5.424 of $30, excluding the earlier $0.904
sync already counted in the shared ledger. This estimate covers compute only.

### T-02c isolated HTTP/2 batch prototype (2026-12-13 UTC)

The maintainer approved a prototype with the existing gates. It lives on the local
branch `codex/528-duplex-prototype`. Only the benchmark and tests can turn it on.
The normal SDK advertises no new capability. The HTTP tests cover an unadvertised
endpoint, malformed correlation without inline replay, cancellation before dispatch
and cancellation of just one of two overlapping attempts for the same work ID.

The first version failed the workflow soak with an HTTP/2 ENHANCE_YOUR_CALM reset.
The client was closing the response before it finished the upload. After adding a
clean end-of-stream exchange the soak passed three times. The test hosts opt in
explicitly. On `78d0ae2c` the Release build had no warnings, Server passed 54/54,
SDK 12/12, Architecture 52/52, Durable 660 with 52 fixture skips, both crash checks
and fast gates passed.

**Exploratory results.** On a second Central US Xeon 8370C D8ds_v5, 99/99 cells
qualified. Each session used three rounds, three 2,048-run warm-ups, section 3
pins, TieredPGO off and both hosted controls. In `duplexq` (60 → 54 µs) immediate
dispatch gave a median 5,787 requests for 6,144 steps. It reached 2,198.1 runs/s,
below 2,436.3 for `trialspan`. In `duplexwindows` (58 → 60 µs) we waited until the
batch filled or the 1 ms timer fired. The table shows median HTTP rates at 2,048.

| Arm | Maximum steps per request | Median requests | Runs/s | Worker µs/run |
|---|---:|---:|---:|---:|
| original | 1 | 6,144 | 2,583.6 | 726 |
| frozen | 1 | 6,144 | 2,220.5 | 815 |
| trialspan | 1 | 6,144 | 2,459.5 | 768 |
| four | 4 | 1,623 | 2,494.6 | 770 |
| eight | 8 | 874 | 2,503.0 | 754 |
| flush | 8 | 877 | 2,543.1 | 742 |
| sixteen | 16 | 531 | 2,654.0 | 708 |

`flush` and `sixteen` also buffered immediately available terminal frames until
the worker had scheduled every item. Heartbeat and memo frames still flushed
immediately. The 16-item version gained 7.91% over `trialspan` with 1.11% more
WAL than original. For the formal runs we removed already cancelled members
before sending, bounded the closing exchange and restricted the opt-in to test hosts.

### Five-round gate for the isolated endpoint (2026-12-13 UTC)

We measured the two prototype commits separately. Both sessions for each commit ran
five interleaved rounds against original `713e688c` and frozen `8469a795`. Every
session included embedded workflows at both depths and hosted FIFO and Relaxed
at 20,000. All 360 cells passed the completion and residual checks. We also
reconciled all 6,144 or 60,000 timed HTTP steps with negotiated group counts.
Warm-up was 64 for the sessions ending in `64` and three times 2,048 for those
ending in `warm`. Fdatasync in table order was 53 → 59, 53 → 58, 53 → 62 and
53 → 55 µs. Max drift was 17%. Rates are server medians in workflows/s.

| Batch | Depth | Original | Frozen | Prototype | vs original | vs frozen | Session CV | WAL B/run, original → prototype |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| duplex64 | 2,048 | 2,249.7 | 1,887.8 | 2,104.7 | -6.45% | +11.49% | 6.60% | 4,866.5 → 4,916.2 |
| duplex64 | 20,000 | 2,191.6 | 1,899.5 | 2,311.1 | +5.45% | +21.67% | 1.68% | 4,928.5 → 4,960.0 |
| duplexwarm | 2,048 | 2,561.0 | 2,214.2 | 2,660.1 | +3.87% | +20.14% | 2.59% | 4,864.2 → 4,914.6 |
| duplexwarm | 20,000 | 2,426.7 | 2,121.1 | 2,731.1 | +12.54% | +28.76% | 1.80% | 4,920.9 → 4,958.6 |
| reuse64 | 2,048 | 2,172.4 | 1,788.7 | 2,032.5 | -6.44% | +13.63% | 8.37% | 4,860.7 → 4,914.8 |
| reuse64 | 20,000 | 2,103.3 | 1,841.1 | 2,366.1 | +12.49% | +28.52% | 4.04% | 4,908.5 → 4,959.0 |
| reusewarm | 2,048 | 2,562.1 | 2,226.9 | 2,662.1 | +3.90% | +19.54% | 5.67% | 4,865.8 → 4,917.7 |
| reusewarm | 20,000 | 2,406.7 | 2,102.6 | 2,736.5 | +13.70% | +30.15% | 4.48% | 4,909.1 → 4,954.5 |

**First prototype.** Commit `78d0ae2c` used 5,357 and 5,207 median requests at
20,000. The 2,048 rate after 64 warm-ups missed the throughput requirement. After
extended warm-up the embedded 2,048 median fell 5.93% versus frozen, outside the
guard. Dispatch throughput stayed within 1.2% of frozen in both sessions.

**Allocation trials.** In `allocq` all 63 cells qualified at 64 warm-ups and
fdatasync was 57 → 54 µs. With three rounds, original, frozen and the first prototype
reached 2,325.7, 1,787.6 and 2,010.4 runs/s at 2,048. Deferring construction
of unary HTTP requests (`deferred`) gave 2,206.8. Allocating a queue only on a
nonterminal first frame (`first`) gave 2,245.1. Reusing a buffer for sequential
frames (`buffer`) gave 2,312.9. Adding raw state digest processing (`tight`) gave
2,016.5. Session CV was 11.9%. We chose `buffer` for independent verification.
The overlapping-lease test now checks a heartbeat before the terminal frame.

**Second prototype.** Commit `a788e691` used 5,327 and 5,178 median requests
at 20,000. All guards against frozen passed. The largest drop was 2.07% for
Relaxed in `reusewarm`. At 2,048 after 64 warm-ups, worker CPU was 922 µs/run
against 859 for original. It fell to 704 versus 726 after extended warm-up.
The short-warm-up gain over frozen was below twice the 8.37% session CV. The
required 97% of original was 2,107.2 runs/s. We measured 2,032.5. Both prototypes
missed this cell by nearly the same percentage. Neither qualified for adoption.
A gain in another cell does not offset the shortfall.

Both commits passed a clean Release build, 54 Server tests, 12 SDK tests, 52
Architecture tests, 660 Durable tests with 52 fixture skips, two dedicated
crash checks and fast gates. The second Durable run was interrupted and we
repeated it in full from the same build. These are isolated T1 measurements.
No new endpoint is enabled on the campaign branch.

**Compilation diagnostic.** All 54 measurements qualified in `tierdiag`. Three
rounds covered the 2,048 server case and both dispatch controls after 64 warm-ups.
Fdatasync was 59 → 58 µs. With the campaign settings, original, frozen and
`a788e691` reached 2,321.3, 1,878.3 and 2,227.9 workflows/s. The gap to original
was 4.02%. With tiered compilation disabled for all three they reached 1,536.3,
1,368.9 and 1,755.7. Changing compilation reversed the ranking while slowing
all three builds. This comparison cannot isolate compilation from changes to
batch size and scheduling. The prototype used 548 median requests under the
normal settings and 634 with tiering disabled. Keep the campaign settings.

**Evidence and verification.** The 18 sessions on these two VMs produced 1,170
measurements. All 1,169 individually qualified samples have matching WAL windows.
The full `pipe64` session stays excluded. We verified the exported CSVs and
session manifests against the local copies in `artifacts/bifrost-528/t02c-streams/`.
The tracked rounds, summaries and compressed telemetry retain the failed sample
and its context. The campaign branch passed a clean Release build, 48 Server,
6 SDK, 52 Architecture and 660 Durable tests with 52 fixture skips, both crash
checks and fast gates. No negotiated transport code was merged.

**Second VM.** Provisioning began at 23:47:55 UTC on December 12. We verified
resource group deletion at 03:21:10 UTC on December 13. The 3.55 hours round
up to four at $0.452/hour. The two VMs used an estimated $3.616 of compute,
bringing the Lane B reservation to $7.232 of $30. Including the earlier $0.904
sync in the shared ledger gives $8.136 attributable to Lane B. These figures
exclude storage and network charges.

### Zero-dwell kernel and unary hot-path closure (2026-12-13, T-02c closed)

Commits `da7b0df2` and `d28c2cd8` on `perf/528-zero-dwell-unary-kernel` closed T-02c on the existing HTTP/2 unary wire contract with no new endpoint and no durability change:

- Scoped `CheckedLeases` permit probes to carrier SQL only (`hand_off_v1`, `finish_carriers_v1`) so kernel lease lanes (`hand_off_lease_v1`, `advance_leases_v1`) run zero `bifrost_effects.review_case` probes, skipped carrier fallback calls when all kernel rows apply, and cached carrier stub JSON per workflow key.
- Added internal source-generated `JsonSerializerContext` metadata (`SdkWireJsonContext`, `ServerExecuteJsonContext`), span `PipeReader` request and NDJSON response readers with stream fallbacks, lazy `SemaphoreSlim` write gates on unary SDK steps, single-pass `StateEnvelopeV1` `SHA-256` verification over raw UTF-8, and single-allocation `ServerLeaseTokenCodec.Mint`.
- Replaced the 1 ms binding dwell with work-conserving singleflight deployment sync backed by a prepared 64-bit PostgreSQL count-and-XOR tenant fingerprint, attached pre-hydrated kernel step payloads directly on `AllocatedWorkGrant` (removing `ConcurrentDictionary.Count` full-table lock acquisitions), tracked kernel attempt counts locally across fused steps, and replaced unbounded string-keyed run/waiter maps with 64-way striped tuple dictionaries.

We ran two five-round interleaved acceptance sessions (`zerodwell64` with `--warmup 64` and `zerodwellwarm` with `--warmup 2048,2048,2048`) on a Central US `Standard_D8ds_v5` (Xeon 8573C) under section 3 pins with `DOTNET_TieredPGO=0`, comparing `original` (`713e688c`), `frozen` (`8469a795`) and `zerodwell` (`d28c2cd8`). All 180 measurements qualified and matched WAL windows (`fdatasync` 44 → 37 µs in `zerodwell64`, 39 → 38 µs in `zerodwellwarm`):

| Session | Cell | Original `713e688c` | Frozen `8469a795` | Candidate `d28c2cd8` | vs original | vs frozen | WAL B/unit (`orig` → `cand`) |
|---|---|---:|---:|---:|---:|---:|---:|
| `zerodwell64` (`--warmup 64`) | `srv:2048` | 2,047.1 | 1,747.2 | 2,233.8 | 1.091x | 1.279x | 4,855.5 → 4,916.9 (+1.3%) |
| `zerodwell64` (`--warmup 64`) | `srv:20000` | 2,285.8 | 1,921.1 | 2,434.1 | 1.065x | 1.267x | 4,902.1 → 4,958.0 (+1.1%) |
| `zerodwell64` (`--warmup 64`) | `emb:2048` | 1,326.3 | 1,287.0 | 1,273.9 | 0.960x | 0.990x | 10,500.9 → 10,496.2 (-0.0%) |
| `zerodwell64` (`--warmup 64`) | `emb:20000` | 1,317.2 | 1,332.9 | 1,292.7 | 0.981x | 0.970x | 10,564.6 → 10,559.3 (-0.1%) |
| `zerodwell64` (`--warmup 64`) | `drain:hosted:Fifo:20000` | 14,489.0 | 19,170.8 | 19,219.7 | 1.327x | 1.003x | 583.2 → 638.2 |
| `zerodwell64` (`--warmup 64`) | `drain:hosted:Relaxed:20000` | 11,185.1 | 11,317.2 | 11,294.6 | 1.010x | 0.998x | 970.0 → 1,236.5 |
| `zerodwellwarm` (`2048x3`) | `srv:2048` | 2,758.2 | 2,192.3 | 2,717.3 | 0.985x | 1.240x | 4,855.3 → 4,912.9 (+1.2%) |
| `zerodwellwarm` (`2048x3`) | `srv:20000` | 2,657.2 | 2,139.5 | 2,720.6 | 1.024x | 1.272x | 4,900.8 → 4,957.7 (+1.2%) |
| `zerodwellwarm` (`2048x3`) | `emb:2048` | 1,341.0 | 1,356.6 | 1,335.9 | 0.996x | 0.985x | 10,479.5 → 10,491.4 (+0.1%) |
| `zerodwellwarm` (`2048x3`) | `emb:20000` | 1,331.4 | 1,426.0 | 1,311.1 | 0.985x | 0.919x | 10,561.1 → 10,558.8 (-0.0%) |
| `zerodwellwarm` (`2048x3`) | `drain:hosted:Fifo:20000` | 14,611.3 | 18,841.0 | 19,352.8 | 1.325x | 1.027x | 580.8 → 637.0 |
| `zerodwellwarm` (`2048x3`) | `drain:hosted:Relaxed:20000` | 11,156.4 | 11,130.3 | 11,190.6 | 1.003x | 1.005x | 970.0 → 1,236.0 |

Every server throughput cell cleared the 97% floor against `713e688c` (`1.091x` and `1.065x` at 64 warm-ups; `0.985x` and `1.024x` after extended warm-up, `+24%` to `+28%` over `8469a795`) and every server WAL cell stayed within `+1.3%` (`<= 103%`). Warm server worker CPU matched `713e688c` (`0.660 ms/run` at 2,048 and `0.661 ms/run` versus `0.701 ms/run` at 20,000).

**Third VM (`rg-bifrost-bench-528-laneb`).** Provisioning began at 06:51:05 UTC on December 13 and we verified resource group deletion (`az group exists` returned `false`) at 09:16:57 UTC on December 13. The 2.43 hours round up to 3 hours at $0.452/hour ($1.356), bringing Lane B's compute total to $8.588 of its $30 cap ($9.492 including the shared sync).

### T-07 shared-kernel T1 and T2 certification (2026-12-14 UTC)

Commits `339a5d8b` through `25fe4c34` above `perf/534-compact-kernel-rows` (`1ee75fa3`) closed the store-CPU, cold tier-up, and deferred standalone job group-commit gaps on the shared workflow kernel while keeping `DurableWorkflowOptions.UseWorkflowKernel` `false` by default (DR-9, bench opt-in `BIFROST_BENCH_WORKFLOW_KERNEL=1`):

- **Store CPU (`339a5d8b`):** Removed `plan_cache_mode = force_generic_plan` from the workflow lane PL/pgSQL functions (preventing generic full-index scans on `workflow_run` and `workflow_queue`), added `workflow_queue_by_pool_idx (pool, queued_at, ord)`, probed existing `generation` rows before insert, and dropped unused `advance_leases_v1` return columns. On T1 (`Xeon 8573C`), embedded kernel store CPU dropped from `0.336` to `0.229 ms/run` (`2,993.4 → 3,740.8 runs/s`) and in-process server kernel dropped from `0.389` to `0.249 ms/run` (`3,097.2 → 4,210.8 runs/s`).
- **Worker CPU and cold tier-up (`e8dc473c`, `fce9c9a0`, `e7e8c17e`):** Cut embedded and HTTP/2 per-step allocations, cached compiled `SchemaMigrator` DDL scripts per process, wrote wire frames directly to `PipeWriter`, and parsed contiguous `/steps:execute` and `/bindings:evaluate` JSON payloads with `Utf8JsonReader`. On T1 (`--warmup 64`), `e8dc473c` cleared `G-WFE` (`4,526.2 runs/s`, `4.935x` `v4.2.0`), `G-WFE-STMT` (`0.176`), `G-WFS` (`2,515.7 runs/s`, `2.316x` `v4.2.0`), and `G-WFS-WAL` (`4,109.0 B/run`).
- **Deferred standalone job group commit (`25fe4c34`):** Restored group-commit batching for `POST /jobs:start` (`deferLocalWorkerDispatch: true`) above the sparse window (`<= 6`) via `StartAndClaimWithDeferredOutcomesAsync`, removing an HTTP `500` (`40P01`) pool deadlock at `4,000` jobs/s that `1f525fe0` had introduced.

We ran the full five-round T2 certification session at `25fe4c34` on a Central US `Standard_FX8mds_v2` (Xeon Platinum 8573C, local NVMe `/mnt/nvme`, Docker `29.1.3` with `cgroup-cpuset`), applying `DOTNET_TieredPGO=0` and `DOTNET_TC_CallCountingDelayMs=0` equally to `v4.2.0` (`e9d5dd90`), stack base `1ee75fa3`, and `25fe4c34`. Every block (`55/55` in `compare.py`, `120/120` in each 3-arm A/B) succeeded (`fdatasync` `49 → 44 µs` gate, `44 → 44 µs` warm and `compare.py`). Full multi-engine tables and `pg_walinspect` records are in [`2026-12-14-t2-kernel-certification.md`](../architecture/benchmarks/2026-12-14-t2-kernel-certification.md):

| Gate / guard | Target | `v4.2.0` (`e9d5dd90`) | Stack base (`1ee75fa3`) | `25fe4c34` | Ratio vs `v4.2.0` | Status |
|---|---|---:|---:|---:|---:|---|
| `G-WFE` (`emb:2048`, warmup 64) | `>= 4,667/s`, `>= 4.65x`, `> G-WFS` | `1,270.8/s` | `4,724.9/s` | `6,138.5/s` (`1.05x`) | `4.830x` (`5.013x` warm) | Pass |
| `G-WFE-STMT` (`emb:2048`) | `<= 0.20` statements/run | `5.085` | `0.174` | `0.160` (`0.155` warm) | `0.031x` | Pass |
| `G-WFS` (`srv:2048`, warmup 64) | `>= 2.31x`, spread `<= 1.45x` | `1,472.7/s` | `2,937.8/s` | `3,388.4/s` (`1.03x`) | `2.301x` (`2.710x` warm) | Borderline (`-0.40%` on `44 µs` NVMe; `2.322x` on `23 µs` NVMe at `e7e8c17e`; `2.631x` at `20,000`) |
| `G-WFS-WAL` (`srv:2048`) | `<= 5,400 B/run` | `12,984.0 B` | `4,302.4 B` | `4,098.8 B` | `0.316x` | Pass (`pg_walinspect`: `4,125.7 B` server, `4,315.7 B` embedded) |
| `G-LAT` (`srv` `1,000/s`) | `p50 <= 7.5 ms`, `p99 <= 22 ms`, `0/5` sat | `6.371 / 11.838 ms` | `14.65 ms` `p50` | `5.924 / 10.166 ms` (`0/5`) | `0.930x` `p50` | Pass (`4,000/s`: `10.127 / 52.347 ms`, `0/5` sat vs Restate `44.163 / 129.698 ms`) |
| `G-WAL` (`srvdrain:20000`) | `<= 900 B/job` | `1,524.6 B` | `918.3 B` | `920.1 B` (`11,840.7/s`) | `0.604x` (`1.240x` rate) | Open (`+20.1 B` above `900 B`) |
| `Fifo` / `Relaxed` / `KeyedRelaxed` `20k` | No `> 3%` drop | `19,844 / 16,598 / 13,694` | `28,134 / 16,254 / 11,452` | `28,116 / 16,130 / 11,410` | `1.417x / 0.972x / 0.833x` | Pass / Pass / Fail vs `v4.2.0` (`0.999x / 0.992x / 0.9963x` vs `1ee75fa3`; `KeyedRelaxed` `0.8332x` inherited from `#525` `0038-0040`) |

**Decision.** Keep T-07 open for maintainer sign-off and leave `DurableWorkflowOptions.UseWorkflowKernel` `false` by default (DR-9). `G-WFE`, `G-WFE-STMT`, `G-WFS-WAL`, and `G-LAT` pass cleanly, while `G-WFS` at `--warmup 64` spans the `2.31x` line across the two T2 NVMe allocations (`2.322x` at `23 µs` vs `2.301x` at `44 µs`, `-0.40%`, inside `1.6%` CV), `srvdrain:20000` WAL is `920.1 B/job` (`+20.1 B` over `G-WAL`), and `KeyedRelaxed:20000` misses the `v4.2.0` guard (`0.8332x`, inherited from `#525` migrations `0038-0040`; `0.9963x` vs `1ee75fa3`).

**T-07 VM use (`rg-bifrost-bench-528-t07`).** Across all T-07 sessions (2026-12-13 through 2026-12-14 UTC), ten 1-hour `Standard_D8ds_v5` T1 runs (`$4.520` at `$0.452/h`) and five `Standard_FX8mds_v2` T2 runs totaling 9 billed hours (`1h + 1h + 1h + 3h + 3h = $11.124` at `$1.236/h`) used `$15.644` of Lane B's remaining `~$22.77` compute budget, leaving `~$7.13`. Every `rg-bifrost-bench-528-t07` deployment was deleted immediately after collection and verified absent (`az group exists` returned `false`).

## 3. Measurement protocol

Every performance claim follows these rules. A result that breaks one is not reported.

1. **A/B, never before/after.** Run the candidate and its baseline alternately on the same fresh store in the same
   session: base, candidate, base, candidate. Never compare against a number from another session.
2. **Fresh pinned store.** Use `compare.py`'s `Postgres` class: PostgreSQL 16, `fsync=on`,
   `synchronous_commit=on`, `full_page_writes=on`, `wal_compression=lz4`. Pin the store to CPUs 0,1. Put data on
   local SSD or NVMe with `--store-data-dir`.
3. **Worker pinning as G3.** `taskset -c 2,3` with `DOTNET_PROCESSOR_COUNT=2`.
4. **Record the disk.** Run `pg_test_fsync` (fdatasync) before and after each session. Discard the session if the
   median moves by more than 25%.
5. **Rounds.** Exploratory: 3 rounds at 2,048 runs. Acceptance: 5 rounds at 2,048 and 20,000 runs. Report
   median, minimum, maximum and spread. Run each batch twice: with `--warmup 64` (the gate protocol) and with
   `--warmup 2048,2048,2048` (warm), because a change can help one and not the other.
6. **Decision rule.** Keep a change when its median gain is at least 3% and at least twice the session's
   run-to-run coefficient of variation, with no guard-cell regression above 3%. Otherwise revert it, and record
   the result either way.
7. **Telemetry with every cell.** Commits/run, statements/run, WAL B/run, store CPU ms/run, worker CPU ms/run,
   and `pg_stat_statements` top 10. For any WAL change, also a `pg_walinspect` breakdown taken inside the run
   window (before the cell's `DROP DATABASE` recycles WAL).
8. **Ratios, not absolutes, until certification.** Gates are judged as speedup over v4.2.0 on the same machine
   until the certification run (section 6).

## 4. Test beds and budget

| Tier | Where | Use | Cost |
|---|---|---|---|
| T0 | Workstation | Build, unit and integration tests, CPU profiles, allocation profiles, pgbench SQL microbenchmarks | Free |
| T1 | Azure `Standard_D8ds_v5`, regular, `centralus` (8 vCPU Xeon 8370C, 300 GB local SSD) | Daily A/B batches for candidates | $0.452/h |
| T2 | Azure `Standard_FX8mds_v2`, regular (high-frequency cores, local NVMe) | Gate certification and the full `compare.py` engine session | $1.236/h |

The subscription is the Visual Studio Enterprise subscription with $100 of credit. Spot capacity is refused for
this subscription in every allowed region, so we plan on regular prices. It has 20 cores of quota per family per
region (Ddsv5, FXmdsv2).

Budget, with a hard stop at $90:

| Item | Hours | Cost |
|---|---|---|
| T1 A/B batches: about 15 sessions of 2.5 h | 38 | $17 |
| T2 baseline calibration: v4.2.0 and Restate on the same VM | 4 | $5 |
| T2 certification runs: 3 full 5-round sessions of 5 h | 15 | $19 |
| T2 exploratory checks on fast cores | 10 | $12 |
| OS disks, public IPs, egress | | $5 |
| Reserve | | $32 |
| **Total** | | **≤ $90** |

Every VM is created by one script, carries the tags `purpose` and `delete-after`, has SSH open only to the
workstation's IP and an 08:00 UTC auto-shutdown, and is deleted by the same script when the batch ends. A
leftover resource group is a bug. Check `az group list --tag purpose=bifrost-528-gate-bench` at the start of each
day.

## 5. Automation to build first

1. **`scripts/bench/azure-gate.sh`** (new): `create <sku> <region>`, `prepare` (podman,
   `aspnetcore-runtime-10.0`, data directory on the local disk), `push <bin-dir>...`, `ab <mode> <runs> <rounds>`,
   `compare` (full `compare.py` session), `collect`, `delete`. It falls back across regions on `SkuNotAvailable`.
2. **`verification/benchmarks/postgres-dispatch/ab.py`** (new): drives a fresh store and alternates any number of
   bench binaries, records `pg_test_fsync`, and writes one CSV plus a median/spread summary that applies the
   section 3 decision rule.
3. **Scoreboard:** `docs/architecture/benchmarks/528-campaign.csv` with one row per experiment: id, commit, test
   bed, cells, base median, candidate median, ratio, decision. This is the record of what was tried.
4. **Allocation profiler:** extend the EventPipe sampler (CPU samples now) with `GCAllocationTick`, to rank
   allocation sites per run.

## 6. Certification run

Run when the T1 ratios project to all of G-WFS, G-WFE and G-WFS-WAL with 10% margin. Use T2 with a full
`compare.py` session, `--repeats 5`, `--worker-cpus 2,3`, `--store-data-dir` on local NVMe,
`--dotnet-env DOTNET_TieredPGO=0`, and all engines
(Bifrost server and embedded, Restate, DBOS), so parity is judged on one machine. A gate passes when its
5-round median meets the ratio from section 1 against v4.2.0 run in the same session, and its absolute target
after scaling by the measured v4.2.0 ratio between T2 and the G3 host. Publish the session's host.json, CSVs and
summary under `docs/architecture/benchmarks/` with the immutable commit.

## 7. Correctness gates for every change

A performance change lands only with:

- `dotnet build bifrost.slnx` clean (warnings are errors) and `bash scripts/ci/fast-gates.sh`.
- `Bifrost.Server.Tests` (22) and `Bifrost.Durable.Tests` (673: 52 skip without the recovery-cluster fixtures)
  with `BIFROST_ALLOCATION_TEST_CONN` set, plus `Bifrost.Architecture.Tests` and any project the change touches.
  Without the variable the server's 14 database tests now report as skipped; before 2026-12-11 they returned early
  and counted as passed. The HOT-ratio, wake-notifier and archived-journal tests can time out under the full
  parallel run; rerun them alone before calling a failure.
- For allocator SQL or migration 0037: `PostgresAllocatorTests`, `StoreMigrationModelTests`,
  `SchemaLineEndingTests`, and an updated `StoreShape.sql` digest.
- PublicAPI baselines unchanged unless the change is intentionally public (U-9).

Tests for work already on the branch. Added on 2026-12-11 (`WorkflowCoordinatorTests.CarrierLifecycle.cs`, the
three-step test in `BifrostServerTests`) except the mixed completion batch: a carried and a slow completion cannot be
put in one batch reliably through public flows, so that row stays open with the follow-up below.

| Area | Test |
|---|---|
| Embedded carrier hand-off | A step hand-off refuses an expired or reclaimed carrier lease and a bumped scope generation, and falls back cleanly |
| Deferred carrier release | A crash between run settlement and slot release ends with the slot released (`Superseded`, `RunSettled`), and the step does not run again |
| Carrier recovery | A host restart at step 2 and at step 3 of a carried run resumes the current step with the same effect id |
| Mixed completion batch | A batch with carried and slow entries settles both in one transaction |
| Server checkpoint rows | Rewind and step history read state from `workflow_checkpoint` rows. This covers the reader-key bug the inline compact entries had |
| Start lanes | Two lanes with queued releases never over-admit a pool at capacity |

Open follow-up: a carried step settles only through the fused completion batch, and a completion that brings an
effect, inference result or recovery fence gets no fast completion. Prove that a carried step can never carry one,
or make that case fail loudly instead of returning `UnknownWork`.

Fixed on 2026-12-11 (`76a1aad2`). These failures predated the session and came from the inherited T-01 to T-03
commits:

- `Bifrost.Architecture.Tests` `PooledPostgresConnectionsNeverMutateSessionScopedState`. The server's prepared
  lanes (`ServerWorkflowRuntime.GroupCommit.cs`) and `PostgresWorkDispatcher.cs` run session-level
  `SET enable_seqscan = off; SET jit = off` on pooled connections that use `NoResetOnClose=true`, so the settings
  leak to the connection's next user. Move them to function attributes or `set_config(..., true)` per
  transaction, and A/B the change, because benchmark plans may depend on them today.
- `GrantAuthorizedWorkflowAndInspectDeferredWorkflowPreserveStatusOrderingAndSharedPoolCaps` and
  `PreparedShardSessionAndStripeShardedSqlInvariantsPreserveRankAssignedShardAndSentinels` ("different priority
  topology"). Both fail on a fresh database at `5311abec` too.

## 8. Experiment backlog

Ordered by expected gain per hour. Each experiment states its hypothesis, metric and kill rule. Run cheap
configuration experiments first, then allocation, then structure.

### Server workflows: worker CPU 2.27 → ≤ 1.0 ms/run (VM), WAL 6,082 → ≤ 5,400 B/run

| Id | Hypothesis | Change | Metric | Kill rule |
|---|---|---|---|---|
| S1 | GC parks threads 39% of active time | GC mode A/B: workstation concurrent (today), `gcServer=1`, DATAS, gen0 budget 32–128 MB | Worker CPU ms/run | Less than 5% gain on T1 |
| S2 | One monitor costs 14% of active CPU | Attribute `Monitor.Enter_Slowpath` callers, then remove the shared lock (likely `ConcurrentDictionary.Count`, or a channel or dispatcher gate) | Contention share, worker CPU | Lock not in Bifrost code |
| S3 | Per-run allocations dominate GC | Allocation profile; move state envelope, checkpoint, grant payload and NDJSON frame serialization to source-generated contexts with pooled buffers | Allocated bytes/run, worker CPU | Less than 10% allocation drop |
| S4 | Sockets cost 37% of active CPU | Coalesce HTTP/2 NDJSON pushes per flush; let the start evaluate RPC batch across lanes; check Npgsql write coalescing for the three fused statements | Syscalls/run (`strace -c`), worker CPU | Less than 5% gain |
| S5 | A start's evaluate RPC adds a hop per run | Evaluate `WorkflowStart` speculatively in the producer request when the evaluator is pure, keeping the RPC as fallback | Start p50, runs/s | Changes start semantics; needs design review first |
| S6 | Lane cycle is still about 6 ms | Instrument cycle phases on T1; move post-commit dispatch off the lane; try two pool-slot lanes with net-zero counter deltas | Cycle ms, runs/s | Lock waits appear on the `pool` row |
| W1 | Checkpoint rows repeat the run row | Write a compact checkpoint row (no state copy when the run row holds it; staged dispatch only when it changes) | WAL B/run | Rewind or history test fails |
| W2 | `visited_nodes` grows the hot row | Derive visited nodes from checkpoint rows | WAL B/run | Reader cost rises |

### Embedded workflows: worker 1.6 → ≤ 0.6, store 1.2 → ≤ 0.5 ms/run (VM)

| Id | Hypothesis | Change | Metric | Kill rule |
|---|---|---|---|---|
| E1 | GC parks threads 58% of active time | gen0 budget (64 MB cut worker CPU 16% locally), Server GC, DATAS | Worker CPU | Less than 5% gain on T1 |
| E2 | Marten documents dominate allocation and WAL | Serialize Marten documents without nulls and defaults; drop the route copy from deferred visit documents (1.9 KB each, 2.9 KB WAL/run) | WAL B/run, store CPU, worker CPU | Any Marten query reads a removed field |
| E3 | Result documents per step are redundant on the fast path | Keep step results in the cursor checkpoint; write result documents at settlement | Statements/run, WAL | Inspection reads result documents mid-run |
| E4 | Start costs five round trips | One pipelined batch per start: generation, admission with releases, run, cursor and delivery rows guarded on admission | Start latency, statements/run | Admission failures exceed 1% at capacity |
| E5 | Small batches waste trigger fixed cost | Size start and completion batches adaptively (dwell only while a lane is busy) | Rows/statement, store CPU | Start p50 rises above 2x commit latency |
| E6 | The counter trigger's guards are measurable | One-pass `log_admitted_work`. Measured −7% per completion statement, parked | Store CPU | Not worth a migration change alone; bundle with E7 |
| E7 | The counter writes still serialize starts and settlements | Release striping (decrements to stripe rows, folded by the admitter) or terminal-to-start slot hand-over in the start lane | Lock waits, runs/s | Exact-count tests or capacity semantics change |
| E8 | Statements/run is far from 0.20 | Fuse each completion batch (cursor, result, visit rows) into one statement; set planner options once per session, not per batch | Statements/run | No throughput gain |

### Latency and drain gates

| Id | Gate | Change | Metric |
|---|---|---|---|
| L1 | G-LAT | Work-conserving claim lanes with no dwell when a lane is idle (#525 §5) | p50 and p99 at 100, 1,000 and 4,000/s |
| L2 | G-WAL | Lease state in place on `intent` with no `open_work` row on the hot path (roadmap analysis 2), measured with `pg_walinspect` | B/job at 20k |

## 9. Loop and cadence

Each working day:

1. **Morning (T0):** profile the current branch, pick the top two or three backlog items, write their hypothesis
   rows in the scoreboard.
2. **Implement on T0:** run the correctness gates in section 7, and check CPU-per-run or SQL microbenchmarks
   locally.
3. **Afternoon (T1):** one A/B batch: create, push the candidate and branch-head binaries, 3 rounds per mode,
   collect, delete. About 2.5 h, about $1.20.
4. **Decide** with the section 3 rule. Commit kept changes with the A/B numbers in the commit message. Revert the
   rest. Record both in the scoreboard.
5. **Re-plan:** when a path's limiting resource changes (for example worker CPU to store CPU), re-profile and
   re-rank its backlog.

Weekly, or when the projections show 10% margin on all gates, run a T2 certification session.

## 10. Exit and escalation

- **Done:** one T2 certification session passes every gate in section 1 with no guard regression, all section 7
  gates are green, and results are published.
- **Escalate:** if after S1–S4 the server's worker CPU is still above 1.5 ms/run on T1, the HTTP/2 hop design
  (RPC per start, NDJSON per step) needs a design review before more tuning. The same applies to embedded after
  E1–E4 if store CPU is still above 0.8 ms/run: the Marten projection per run is then the limit, and moving the
  fast path to the server's set-based kernel (#525 §4) becomes the next design step.
- **Budget:** stop at $90 of the $100 credit. Past that, ask before any further cloud spend.
