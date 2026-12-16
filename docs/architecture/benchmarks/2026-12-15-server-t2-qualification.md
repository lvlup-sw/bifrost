# Reusable Step Sessions, Keyed Server Pool & Index-Pinned Workflow Plans T2 Qualification (2026-12-15)

Candidate (`pr582`): `e7350e51baebc8c632da5de9648356d62b3ec32a` (`perf/server-reusable-sessions-and-keyed-pool`, PR #582, based on `main` `03f3437f`; open-loop standalone job arrival latency measured at `7559ec930bd88161ec45109c4f2ef6f8d4f1d481` prior to workflow-only migration `0003`).
Previous T2 Baseline (`pr580`): `b1e00f21f80bbecf71f507811abbadca78ba5f85` (published December 15 T2 dataset prior to PR #582).
Host: Azure `Standard_FX8mds_v2` in `centralus` (Intel Xeon Platinum 8573C @ 4.00 GHz turbo, 8 vCPUs, 165 GiB RAM, 440 GiB NVMe Direct Disk v2 mounted at `/mnt`, Podman `4.9.3`, ASP.NET Core `10.0.16`).
Pins and settings: PostgreSQL 16 on CPUs `0,1` (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_compression=off`, `pg_stat_statements.track=top`), workers on CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`), and `DOTNET_TieredPGO=0`, `DOTNET_TC_CallCountingDelayMs=0`, `BIFROST_BENCH_WORKFLOW_KERNEL=1`.

Published raw artifacts:
- Five-round throughput summary and rounds (`105/105` Bifrost and `Bifrost.Server` cell runs at `e7350e51`): [`2026-12-15-server-t2-summary.csv`](2026-12-15-server-t2-summary.csv), [`2026-12-15-server-t2-unified.csv`](2026-12-15-server-t2-unified.csv)
- Five-round open-loop latency summary and rounds (`60/60` runs across `100`, `1,000`, and `4,000` jobs/s at `7559ec93`): [`2026-12-15-server-t2-latency-summary.csv`](2026-12-15-server-t2-latency-summary.csv), [`2026-12-15-server-t2-latency.csv`](2026-12-15-server-t2-latency.csv)

## 1. T2 Gate and Guard Scorecard

All `105/105` throughput runs and `60/60` open-loop arrival runs exited cleanly and passed terminal census checks with zero allocator carrier spills (`Carriers = 0`). `pg_test_fsync` single 8 KiB `fdatasync` on `/mnt/pgdata` measured `23.0 us/op` (`42,758.1 ops/s`).

| Gate or guard | Target | Prior T2 (`b1e00f21`) | `pr582` (`e7350e51`) | Ratio vs. Prior | Same-tier Restate 1.8.1 | Status |
|---|---|---:|---:|---:|---:|---|
| **`bifrost-server` (`64` unkeyed)** | `>= 3,600/s` | `2,935.8/s` | **`4,413.8/s`** (`4,050.6..4,571.4`, `1.13x` spread) | **`1.503x`** | `3,575.4/s` (Go), `3,333.3/s` (`.NET`) | **Pass** (`1.23x` Restate Go, `1.32x` Restate `.NET`) |
| **`bifrost-server` (`2,048` unkeyed)** | `>= 10,800/s` | `10,000.0/s` | **`13,221.4/s`** (`12,921.1..13,772.7`, `1.07x` spread) | **`1.322x`** | `7,382.8/s` (`.NET`), `5,692.1/s` (Go) | **Pass** (`1.79x` Restate `.NET`, `2.32x` Restate Go) |
| **`bifrost-server` (`20,000` unkeyed)** | `WAL <= 900 B/job` | `10,614.0/s` (`811.3 B`) | **`14,682.1/s`** (**`812.1 B/job`**, `1.01x` spread) | **`1.383x`** | `5,706.0/s` (Go), `4,858.3/s` (`.NET`) | **Pass** (`2.57x` Restate Go, `3.02x` Restate `.NET`) |
| **`bifrost-server-keyed` (`64` keyed)** | `>= 3,000/s` | `1,787.7/s` (`4.45` commits) | **`3,575.4/s`** (`0.031` commits, `1.14x` spread) | **`2.000x`** | `3,809.5/s` (`.NET` bimodal `1.76x`) | **Pass** (`3.08x` DBOS Go `1,161.5/s`) |
| **`bifrost-server-keyed` (`2,048` keyed)** | `>= 9,500/s` | `5,907.1/s` (`1.035` stmts) | **`11,467.0/s`** (`0.025` stmts, `1.07x` spread) | **`1.941x`** | `7,707.9/s` (`.NET`) | **Pass** (`1.49x` Restate `.NET`, `3.29x` DBOS Go) |
| **`bifrost-server-keyed` (`20,000` keyed)** | `>= 10,500/s` | `6,620.8/s` (`1.031` stmts) | **`12,849.3/s`** (`0.019` stmts, `1.02x` spread) | **`1.941x`** | `2,270.7/s` (`.NET`) | **Pass** (`5.66x` Restate `.NET`, `3.07x` DBOS Go) |
| **`bifrost-server-workflow` (`64` HTTP/2)** | Low-depth parity | `2,206.9/s` (`1.47x` spread) | **`2,077.9/s`** (`1,916.2..2,162.2`, `1.13x` spread) | `0.942x` | `2,169.5/s` (`.NET`), `2,105.3/s` (Go) | **Pass** (`98.7%` Restate Go, `95.8%` Restate `.NET`) |
| **`bifrost-server-workflow` (`2,048` HTTP/2)** | `>= 4,300/s` | `3,619.0/s` | **`4,708.0/s`** (`4,539.0..4,989.0`, `1.10x` spread) | **`1.301x`** | `3,681.5/s` (`.NET`), `2,209.0/s` (Go) | **Pass** (`1.28x` Restate `.NET`, `2.13x` Restate Go) |
| **`bifrost-server-workflow` (`20,000` HTTP/2)** | `spread <= 1.25x` | `4,168.1/s` | **`5,244.1/s`** (`5,206.0..5,280.5`, **`1.01x` spread**) | **`1.258x`** | `3,573.1/s` (`.NET`), `1,979.8/s` (Go) | **Pass** (`1.47x` Restate `.NET`, `2.65x` Restate Go, `3.14x` DBOS Go) |
| **`bifrost-workflow` (`2,048` embedded)** | `stmts <= 0.20` | `6,084.4/s` (`0.163` stmts) | **`5,415.1/s`** (`5,354.2..5,486.2`, **`0.166` stmts**) | `0.890x` | — | **Pass** (`1.02x` spread, `5,899.5/s` at `20,000` `1.01x`) |
| **Hosted drains (`20,000`)** | No drop over 3% | `26,423.6` / `15,715.9` / `11,435.8` | **`25,980.8`** / **`14,992.5`** / **`12,658.2/s`** | `0.983x` / `0.954x` / **`1.107x`** | — | **Fail** (Relaxed fell 4.6%) (`1.01x..1.02x` spread) |
| **Open-loop latency (`100..4,000/s`)** at `7559ec93` | `0/5` saturated | `0/5` saturated | **`0/5` saturated** across all 12 cells | — | Restate `4,000/s`: `5/5` saturated | **Pass** (`bifrost-server` `4,000/s` `p99 = 28.78 ms`) |

## 2. Five-Round T2 Throughput Medians (`e7350e51`)

| Arm | Jobs | Median (`/s`) | Min..Max (`/s`) | Spread | Worker CPU (`ms`) | Store CPU (`ms`) | WAL (`B`) | Stmts | Commits | WAL Syncs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Bifrost Fifo` | `64` | `5,765.8` | `4,238.4..5,981.3` | `1.41x` | `0.235` | `0.036` | `1,422.9` | `0.266` | `0.141` | `0.031` |
| `Bifrost Fifo` | `2,048` | `24,824.2` | `24,497.6..25,346.5` | `1.03x` | `0.020` | `0.031` | `655.2` | `0.099` | `0.020` | `0.017` |
| `Bifrost Fifo` | `20,000` | `25,980.8` | `25,730.1..26,079.0` | `1.01x` | `0.009` | `0.032` | `637.9` | `0.095` | `0.016` | `0.016` |
| `Bifrost Relaxed` | `64` | `4,539.0` | `3,555.6..5,289.3` | `1.49x` | `0.078` | `0.257` | `2,258.3` | `0.266` | `0.609` | `0.203` |
| `Bifrost Relaxed` | `2,048` | `14,095.0` | `13,960.5..14,432.7` | `1.03x` | `0.012` | `0.124` | `1,184.3` | `0.039` | `0.049` | `0.037` |
| `Bifrost Relaxed` | `20,000` | `14,992.5` | `14,922.0..15,006.0` | `1.01x` | `0.007` | `0.122` | `1,185.4` | `0.032` | `0.033` | `0.028` |
| `Bifrost KeyedRelaxed` | `64` | `3,184.1` | `3,018.9..4,183.0` | `1.39x` | `0.081` | `0.363` | `2,305.9` | `0.297` | `0.672` | `0.266` |
| `Bifrost KeyedRelaxed` | `2,048` | `11,851.9` | `11,499.2..12,004.7` | `1.04x` | `0.009` | `0.155` | `1,210.7` | `0.040` | `0.051` | `0.038` |
| `Bifrost KeyedRelaxed` | `20,000` | `12,658.2` | `12,568.3..12,793.4` | `1.02x` | `0.006` | `0.149` | `1,207.1` | `0.032` | `0.034` | `0.029` |
| `bifrost-workflow` | `64` | `2,169.5` | `1,945.3..2,758.6` | `1.42x` | `0.501` | `0.431` | `4,966.5` | `0.469` | `1.078` | `0.078` |
| `bifrost-workflow` | `2,048` | `5,415.1` | `5,354.2..5,486.2` | `1.02x` | `0.175` | `0.215` | `4,519.8` | `0.166` | `0.026` | `0.011` |
| `bifrost-workflow` | `20,000` | `5,899.5` | `5,866.5..5,941.1` | `1.01x` | `0.142` | `0.214` | `4,533.5` | `0.162` | `0.125` | `0.102` |
| `bifrost-server` | `64` | **`4,413.8`** | `4,050.6..4,571.4` | `1.13x` | `0.219` | `0.156` | `836.8` | `0.109` | `0.031` | `0.016` |
| `bifrost-server` | `2,048` | **`13,221.4`** | `12,921.1..13,772.7` | `1.07x` | `0.069` | `0.053` | `816.2` | `0.028` | `0.018` | `0.010` |
| `bifrost-server` | `20,000` | **`14,682.1`** | `14,511.7..14,716.7` | `1.01x` | `0.044` | `0.049` | `812.1` | `0.023` | `0.010` | `0.010` |
| `bifrost-server-keyed` | `64` | **`3,575.4`** | `3,497.3..3,975.2` | `1.14x` | `0.215` | `0.195` | `1,194.3` | `0.141` | `0.031` | `0.016` |
| `bifrost-server-keyed` | `2,048` | **`11,467.0`** | `10,796.0..11,544.5` | `1.07x` | `0.073` | `0.129` | `1,202.8` | `0.025` | `0.006` | `0.004` |
| `bifrost-server-keyed` | `20,000` | **`12,849.3`** | `12,595.3..12,895.7` | `1.02x` | `0.055` | `0.119` | `1,199.5` | `0.019` | `0.012` | `0.011` |
| `bifrost-server-workflow` | `64` | **`2,077.9`** | `1,916.2..2,162.2` | `1.13x` | `0.864` | `0.312` | `4,763.5` | `0.328` | `0.453` | `0.406` |
| `bifrost-server-workflow` | `2,048` | **`4,708.0`** | `4,539.0..4,989.0` | `1.10x` | `0.367` | `0.201` | `4,277.9` | `0.253` | `0.015` | `0.010` |
| `bifrost-server-workflow` | `20,000` | **`5,244.1`** | `5,206.0..5,280.5` | **`1.01x`** | `0.321` | `0.194` | `4,281.4` | `0.239` | `0.190` | `0.189` |

## 3. Five-Round Open-Loop Arrival Latency Medians (`7559ec93`)

| Arm | Offered (`/s`) | Saturated | Achieved (`/s`) | Complete `p50` (`ms`) | Complete `p90` (`ms`) | Complete `p99` (`ms`) | Worst `p99` (`ms`) | Handler `p50` (`ms`) | Handler `p99` (`ms`) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Bifrost Fifo` | `100` | `0/5` | `100.0` | `3.389` | `5.459` | `6.122` | `7.552` | `3.276` | `6.022` |
| `Bifrost Relaxed` | `100` | `0/5` | `100.0` | `4.127` | `6.200` | `6.841` | `7.266` | `4.031` | `6.733` |
| `Bifrost KeyedRelaxed` | `100` | `0/5` | `100.0` | `4.422` | `6.537` | `7.528` | `7.793` | `4.330` | `7.353` |
| `bifrost-server` | `100` | `0/5` | `100.0` | `3.570` | `5.744` | `6.391` | `6.596` | `3.342` | `6.153` |
| `Bifrost Fifo` | `1,000` | `0/5` | `1,000.0` | `3.912` | `6.198` | `6.784` | `6.799` | `3.648` | `6.474` |
| `Bifrost Relaxed` | `1,000` | `0/5` | `1,000.0` | `4.774` | `7.179` | `7.702` | `7.757` | `4.680` | `7.605` |
| `Bifrost KeyedRelaxed` | `1,000` | `0/5` | `999.9` | `5.175` | `7.578` | `8.227` | `8.446` | `5.071` | `8.088` |
| `bifrost-server` | `1,000` | `0/5` | `999.9` | `4.987` | `7.816` | `8.921` | `8.998` | `4.683` | `8.557` |
| `Bifrost Fifo` | `4,000` | `0/5` | `3,999.4` | `5.255` | `7.744` | `22.842` | `23.325` | `4.565` | `21.631` |
| `Bifrost Relaxed` | `4,000` | `0/5` | `4,000.0` | `6.330` | `8.932` | `11.975` | `12.384` | `6.215` | `10.989` |
| `Bifrost KeyedRelaxed` | `4,000` | `0/5` | `4,000.1` | `7.141` | `9.888` | `28.189` | `37.076` | `7.022` | `26.506` |
| `bifrost-server` | `4,000` | `0/5` | `4,000.6` | `7.587` | `11.096` | `28.776` | `29.525` | `7.115` | `26.317` |

## 4. Azure VM Usage and Cost Ledger

| Timestamp (UTC) | Resource group | VM name | SKU | Region | Total wall time | Billed hours (`azure-gate.sh`) | Est. compute cost (`$1.584/hr` Linux PAYG) | Cleanup verification |
|---|---|---|---|---|---:|---:|---:|---|
| `2026-12-15T22:33:37Z` .. `2026-12-16T05:09:12Z` | `rg-bifrost-bench-server-t2` | `benchsrvt2` | `Standard_FX8mds_v2` | `centralus` | `6h 35m 35s` (`6.59 h`, incl. idle wait before collection) | `7h` | `$11.09` (`$10.44` pro-rated) | `az group exists -n rg-bifrost-bench-server-t2` = `false` |
| `2026-12-16T05:58:12Z` .. `2026-12-16T06:13:39Z` | `rg-bifrost-bench-server-t2` | `benchsrvt2` | `Standard_FX8mds_v2` | `centralus` | `15m 27s` (`0.26 h`, OS-disk diagnostic pass) | `1h` | `$1.58` (`$0.41` pro-rated) | `az group exists -n rg-bifrost-bench-server-t2` = `false` |
| `2026-12-16T06:13:59Z` .. `2026-12-16T06:27:30Z` | `rg-bifrost-bench-server-t2` | `benchsrvt2` | `Standard_FX8mds_v2` | `centralus` | `13m 31s` (`0.23 h`, NVMe-mounted 5-round confirmation) | `1h` | `$1.58` (`$0.36` pro-rated) | `az group exists -n rg-bifrost-bench-server-t2` = `false` (`rg-bifrost-528-independent` untouched) |
