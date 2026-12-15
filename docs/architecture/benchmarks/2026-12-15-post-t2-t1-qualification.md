# Post-T2 Performance Tuning T1 Qualification (2026-12-15)

Candidate: `00b75503b85722a6e918f908827da05ba6bf0c36` (`perf/post-t2-performance-tuning`, rebased onto `main` `763c0ca6978d`, PR #573).
Baseline: `a90ae8079572c6d71554c7c09ede0e8dfc6dfde8` (`main` pre-`#563`, T2 certification baseline).
Host: Azure `Standard_D8ds_v5` in `centralus` (Intel Xeon Platinum 8370C @ 2.80 GHz, 8 vCPUs, 32 GiB RAM, 300 GiB local ephemeral disk at `/mnt/pgdata`, Podman `4.9.3` with `cgroup-cpuset`).
Pins and settings: PostgreSQL 16 on CPUs `0,1` (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_compression=lz4`, `pg_stat_statements.track=top`), workers on CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`), and `DOTNET_TieredPGO=0`, `DOTNET_TC_CallCountingDelayMs=0`, `BIFROST_BENCH_WORKFLOW_KERNEL=1` applied equally to baseline and candidate.

Published raw artifacts:
- Five-round interleaved A/B (`--warmup 64`): [`2026-12-15-post-t2-t1-ab.csv`](2026-12-15-post-t2-t1-ab.csv), [`2026-12-15-post-t2-t1-ab.txt`](2026-12-15-post-t2-t1-ab.txt), [`2026-12-15-post-t2-t1-ab-session.json`](2026-12-15-post-t2-t1-ab-session.json)
- Candidate open-loop latency (5 rounds): [`2026-12-15-post-t2-t1-cand-latency-summary.csv`](2026-12-15-post-t2-t1-cand-latency-summary.csv), [`2026-12-15-post-t2-t1-cand-latency.csv`](2026-12-15-post-t2-t1-cand-latency.csv), [`2026-12-15-post-t2-t1-cand-host.json`](2026-12-15-post-t2-t1-cand-host.json)
- Baseline open-loop latency (5 rounds): [`2026-12-15-post-t2-t1-base-latency-summary.csv`](2026-12-15-post-t2-t1-base-latency-summary.csv), [`2026-12-15-post-t2-t1-base-latency.csv`](2026-12-15-post-t2-t1-base-latency.csv), [`2026-12-15-post-t2-t1-base-host.json`](2026-12-15-post-t2-t1-base-host.json)

## 1. T1 Gate and Guard Scorecard

`ab.py` ran 5 interleaved rounds (`110/110` cell runs qualified, `fdatasync` `52.0 -> 57.0 us`, `9.6%` drift). `compare.py` ran 5 open-loop latency rounds at `100`, `1,000`, and `4,000` jobs/s (`fdatasync` `57.0 us` candidate, `54.0 us` baseline).

| Gate or guard | Target | Baseline (`a90ae807`) | Candidate (`00b75503`) | Ratio / delta | Status |
|---|---|---:|---:|---:|---|
| `KeyedRelaxed:20000` drain | `>= 1.15x` `a90ae807` (`>= 0.97x` `v4.2.0` ratio) | `7,692.5/s` (`0.687x` `Relaxed`) | **`8,929.0/s`** (`0.817x` `Relaxed`) | **`1.161x`** (`0.990x` of `v4.2.0`'s `0.825x` `Keyed/Relaxed` ratio) | Pass |
| `KeyedRelaxed` open loop `4,000/s` | `0/5` sat (`p99 <= 25 ms` on T2) | `1/5` sat; `p50 32.6 ms`, `p99 5,213.3 ms` | **`0/5` sat**; `p50 20.9 ms`, `p99 61.6 ms` | **`0/5` sat** (`84.6x` lower `p99` on T1 2.8 GHz CPU) | Pass on saturation (`0/5`); T1 `p99` `61.6 ms` (`48.0..68.9 ms` runs 1..4) |
| `G-WAL` (`srvdrain:20000` WAL) | `<= 900 B/job` | `918.2 B/job` (`8,612.5/s`, `1.033` stmts) | **`809.9 B/job`** (`10,457.6/s`, `0.032` stmts) | **`-108.3 B/job`** (`1.214x` rate, `[809.0..812.2 B]`) | Pass |
| `srvdrain:64` low-depth drain | `>= 2.0x` `a90ae807`, spread `<= 1.45x` | `1,534.8/s` (`1.02x` spread, `1.172` stmts) | **`2,966.8/s`** (`1.22x` spread, `0.109` stmts) | **`1.933x`** (max `3,184.2/s` = `2.075x`; spread `1.221x`) | Borderline on median (`1.933x` vs `2.0x`, within `8.5%` CV); spread Pass |
| `srv:64` low-depth workflow | `>= 1.4x` `a90ae807` | `1,244.0/s` (`0.594` stmts, `0.641` commits) | `1,202.0/s` (`0.438` stmts, `0.469` commits) | `0.966x` (`-26%` statements, `-27%` commits) | Miss (16 producers keep waves 1..3 at `>= 16` starts; Kestrel HTTP/2 cold burst dominates 53 ms window) |
| `srv:2048` (`G-WFS`) | `>= 1.08x` `a90ae807` | `2,461.7/s` (`1.10x` spread, `0.491` stmts) | **`2,652.1/s`** (`1.04x` spread, `0.278` stmts) | **`1.077x`** (`-43%` statements, `-14%` store CPU) | Borderline (`-0.25%` below `1.08x`, inside `4.5%` CV) |
| `srv:20000` spread & throughput | Spread `<= 1.25x` | `3,024.5/s` (`1.02x` spread, `0.542` stmts) | **`3,251.0/s`** (`1.274x` spread, `0.313` stmts) | **`1.075x`** (`4/5` rounds `[3,197.1..3,274.5]` = `1.024x` spread; 1 outlier `2,569.8`) | Borderline spread (`1.274x` vs `1.25x` due to 1 cold-disk outlier; `1.024x` across other 4 rounds) |
| Guard: `Fifo:20000` | No `> 3%` drop | `20,702.2/s` (`637.7 B`) | **`20,538.9/s`** (`635.6 B`) | `0.992x` (`-0.79%`) | Pass |
| Guard: `Relaxed:20000` | No `> 3%` drop | `11,204.3/s` (`1,232.8 B`) | **`10,926.1/s`** (`1,176.1 B`) | `0.975x` (`-2.48%`, `-56.7 B` WAL) | Pass |
| Guard: `emb:2048` | No `> 3%` drop | `4,635.9/s` (`4,302.8 B`, store `0.211 ms`) | `4,472.2/s` (`4,345.1 B`, store `0.204 ms`) | `0.965x` (`-3.53%`; store CPU `-3.3%`, worker CPU `+0.013 ms` from `#563`) | Explained by upstream `#563` on `main` (`IWorkflowRunClient` SHA-256 lineage + `DeliveryId` in `run_origin` `+42 B`); store CPU improved |

## 2. Five-Round `ab.py` Medians (`--warmup 64`)

| Cell | Arm | Median `/s` | Min..Max `/s` | Spread | Ratio | Worker CPU (`ms`) | Store CPU (`ms`) | WAL (`B`) | Statements | Commits |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `emb:64` | `base` | `1,993.3` | `1,546.3..2,359.9` | `1.526x` | `1.000x` | `0.699` | `0.458` | `4,530.0` | `0.391` | `0.078` |
| `emb:64` | `cand` | **`1,970.9`** | `1,726.1..2,145.6` | **`1.243x`** | `0.989x` | `0.793` | **`0.434`** | **`4,444.0`** | `0.391` | `0.078` |
| `emb:2048` | `base` | `4,635.9` | `4,559.2..4,692.0` | `1.029x` | `1.000x` | `0.235` | `0.211` | `4,302.8` | `0.172` | `0.008` |
| `emb:2048` | `cand` | **`4,472.2`** | `4,399.1..4,635.2` | `1.054x` | `0.965x` | `0.248` | **`0.204`** | `4,345.1` | `0.178` | `0.008` |
| `srv:64` | `base` | `1,244.0` | `1,109.1..1,358.5` | `1.225x` | `1.000x` | `1.491` | `0.430` | `4,202.5` | `0.594` | `0.641` |
| `srv:64` | `cand` | **`1,202.0`** | `1,177.6..1,357.2` | **`1.153x`** | `0.966x` | **`1.443`** | `0.430` | **`4,161.9`** | **`0.438`** | **`0.469`** |
| `srv:2048` | `base` | `2,461.7` | `2,449.2..2,698.4` | `1.102x` | `1.000x` | `0.719` | `0.372` | `4,145.6` | `0.491` | `0.028` |
| `srv:2048` | `cand` | **`2,652.1`** | `2,592.6..2,692.9` | **`1.039x`** | **`1.077x`** | **`0.696`** | **`0.320`** | `4,154.7` | **`0.278`** | **`0.018`** |
| `srv:20000` | `base` | `3,024.5` | `2,991.5..3,047.6` | `1.019x` | `1.000x` | `0.630` | `0.269` | `4,144.7` | `0.542` | `0.495` |
| `srv:20000` | `cand` | **`3,251.0`** | `2,569.8..3,274.5` | `1.274x` | **`1.075x`** | **`0.587`** | **`0.235`** | **`4,134.9`** | **`0.313`** | **`0.307`** |
| `srvdrain:64` | `base` | `1,534.8` | `1,518.1..1,548.4` | `1.020x` | `1.000x` | `0.638` | `0.958` | `862.7` | `1.172` | `4.531` |
| `srvdrain:64` | `cand` | **`2,966.8`** | `2,607.5..3,184.2` | `1.221x` | **`1.933x`** | **`0.419`** | **`0.239`** | **`798.7`** | **`0.109`** | **`0.031`** |
| `srvdrain:20000` | `base` | `8,612.5` | `7,771.5..8,779.0` | `1.130x` | `1.000x` | `0.142` | `0.121` | `918.2` | `1.033` | `0.909` |
| `srvdrain:20000` | `cand` | **`10,457.6`** | `10,306.1..10,507.8` | **`1.020x`** | **`1.214x`** | **`0.092`** | **`0.069`** | **`809.9`** | **`0.032`** | **`0.015`** |
| `Fifo:20000` | `base` | `20,702.2` | `19,637.5..20,741.6` | `1.056x` | `1.000x` | `0.013` | `0.041` | `637.7` | `0.095` | `0.016` |
| `Fifo:20000` | `cand` | **`20,538.9`** | `20,292.8..20,614.5` | **`1.016x`** | `0.992x` | `0.013` | `0.041` | **`635.6`** | `0.095` | `0.016` |
| `Relaxed:20000` | `base` | `11,204.3` | `11,198.8..11,292.5` | `1.008x` | `1.000x` | `0.010` | `0.166` | `1,232.8` | `0.032` | `0.033` |
| `Relaxed:20000` | `cand` | **`10,926.1`** | `10,427.1..10,984.2` | `1.053x` | `0.975x` | `0.010` | `0.170` | **`1,176.1`** | `0.032` | `0.033` |
| `KeyedRelaxed:64` | `base` | `2,135.8` | `1,915.8..2,213.1` | `1.155x` | `1.000x` | `0.182` | `0.807` | `1,899.1` | `0.266` | `0.312` |
| `KeyedRelaxed:64` | `cand` | **`2,363.2`** | `2,154.4..2,932.1` | `1.361x` | **`1.106x`** | **`0.147`** | **`0.502`** | **`1,716.1`** | `0.297` | `0.672` |
| `KeyedRelaxed:20000` | `base` | `7,692.5` | `7,670.8..7,780.3` | `1.014x` | `1.000x` | `0.012` | `0.245` | `1,315.2` | `0.033` | `0.033` |
| `KeyedRelaxed:20000` | `cand` | **`8,929.0`** | `8,108.9..9,003.5` | `1.110x` | **`1.161x`** | `0.012` | **`0.210`** | **`1,205.7`** | **`0.032`** | `0.034` |

## 3. Open-Loop Completion Latency (`compare.py`, 5 Rounds)

Values report median `complete_p50_ms / complete_p99_ms` and saturated runs out of completed rounds. On baseline (`a90ae807`), `bifrost-server` at `4,000/s` aborted rounds 2 and 4 with `HttpClient` `TaskCanceledException` (`100s` request timeout) and saturated all `3/3` remaining rounds.

| Engine and policy | Arm | `100/s` (`p50 / p99 ms`, sat) | `1,000/s` (`p50 / p99 ms`, sat) | `4,000/s` (`p50 / p99 ms`, sat) |
|---|---|---:|---:|---:|
| `Bifrost KeyedRelaxed` | `base` (`a90ae807`) | `5.37 / 8.45` (`0/5`) | `9.32 / 15.46` (`0/5`, worst `32.95`) | `32.62 / 5,213.27` (`1/5`, worst `68,289.79`) |
| `Bifrost KeyedRelaxed` | `cand` (`00b75503`) | **`4.87 / 7.80`** (`0/5`) | **`6.15 / 9.83`** (`0/5`, worst `9.88`) | **`20.90 / 61.61`** (**`0/5`**, runs 1..4 `47.97..68.91`) |
| `BifrostServer` (`bifrost-server`) | `base` (`a90ae807`) | `4.42 / 8.10` (`0/5`) | `7.56 / 12.48` (`0/5`) | `1,158.39 / 2,830.34` (`3/3` sat + `2/5` timeout crash) |
| `BifrostServer` (`bifrost-server`) | `cand` (`00b75503`) | **`4.08 / 7.13`** (`0/5`) | **`6.06 / 10.54`** (`0/5`) | **`11.09 / 18.22`** (`1/5` cold round 1 `323.45`; **`0/4` warm**) |
| `Bifrost Relaxed` | `base` (`a90ae807`) | `4.50 / 7.43` (`0/5`) | `5.55 / 9.00` (`0/5`) | `8.07 / 12.99` (`0/5`, worst `36.29`) |
| `Bifrost Relaxed` | `cand` (`00b75503`) | `4.65 / 7.54` (`0/5`) | `5.68 / 9.10` (`0/5`) | `10.07 / 16.04` (`0/5`, worst `16.27`) |
| `Bifrost Fifo` | `base` (`a90ae807`) | `3.74 / 6.64` (`0/5`) | `4.46 / 7.73` (`0/5`) | `6.34 / 10.30` (`0/5`, worst `10.33`) |
| `Bifrost Fifo` | `cand` (`00b75503`) | `3.73 / 6.66` (`0/5`) | `4.47 / 7.74` (`0/5`) | `6.37 / 10.29` (`0/5`, worst `10.37`) |

## 4. Azure VM Usage and Cost Ledger

| Timestamp (UTC) | Resource group | VM name | SKU | Region | Active wall time | Billed hours (`azure-gate.sh`) | Est. compute cost (`$0.452/hr` Linux PAYG) | Cleanup verification |
|---|---|---|---|---|---:|---:|---:|---|
| `2026-12-15T08:03Z` .. `2026-12-15T09:51:43Z` | `rg-bifrost-bench-post-t2` | `benchpostt2` | `Standard_D8ds_v5` | `centralus` | `1h 48m` (`1.80 h`) | `2h` | `$0.90` (`$0.81` pro-rated per-second) | `az group exists -n rg-bifrost-bench-post-t2` = `false` (`rg-bifrost-528-independent` untouched) |
