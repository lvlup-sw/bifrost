# Reusable Step Sessions & Keyed Server Pool T2 Qualification (2026-12-15)

Candidate (`pr582`): `7559ec930bd88161ec45109c4f2ef6f8d4f1d481` (`perf/server-reusable-sessions-and-keyed-pool`, PR #582, based on `main` `03f3437f`).
Previous T2 Baseline (`pr580`): `b1e00f21f80bbecf71f507811abbadca78ba5f85` (published December 15 T2 dataset prior to PR #582).
Host: Azure `Standard_FX8mds_v2` in `centralus` (Intel Xeon Platinum 8573C @ 4.00 GHz turbo, 8 vCPUs, 165 GiB RAM, 440 GiB NVMe Direct Disk v2 at `/mnt/pgdata`, Podman `4.9.3`, ASP.NET Core `10.0.16`).
Pins and settings: PostgreSQL 16 on CPUs `0,1` (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_compression=off`, `pg_stat_statements.track=top`), workers on CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`), and `DOTNET_TieredPGO=0`, `DOTNET_TC_CallCountingDelayMs=0`, `BIFROST_BENCH_WORKFLOW_KERNEL=1`.

Published raw artifacts:
- Five-round throughput summary and rounds (`105/105` Bifrost and `Bifrost.Server` cell runs): [`2026-12-15-server-t2-summary.csv`](2026-12-15-server-t2-summary.csv), [`2026-12-15-server-t2-unified.csv`](2026-12-15-server-t2-unified.csv)
- Five-round open-loop latency summary and rounds (`60/60` runs across `100`, `1,000`, and `4,000` jobs/s): [`2026-12-15-server-t2-latency-summary.csv`](2026-12-15-server-t2-latency-summary.csv), [`2026-12-15-server-t2-latency.csv`](2026-12-15-server-t2-latency.csv)

## 1. T2 Gate and Guard Scorecard

All `105/105` throughput runs and `60/60` open-loop arrival runs exited cleanly and passed terminal census checks with zero allocator carrier spills (`Carriers = 0`). `pg_test_fsync` single 8 KiB `fdatasync` measured `45.0 us/op` (`22,412.5 ops/s`).

| Gate or guard | Target | Prior T2 (`b1e00f21`) | `pr582` (`7559ec93`) | Ratio vs. Prior | Same-tier Restate 1.8.1 | Status |
|---|---|---:|---:|---:|---:|---|
| **`bifrost-server` (`64` unkeyed)** | `>= 3,600/s` | `2,935.8/s` | **`4,324.3/s`** (`4,183.0..4,413.8`, `1.06x` spread) | **`1.473x`** | `3,575.4/s` (Go), `3,333.3/s` (`.NET`) | **Pass** (`1.21x` Restate Go, `1.30x` Restate `.NET`) |
| **`bifrost-server` (`2,048` unkeyed)** | `>= 10,800/s` | `10,000.0/s` | **`12,792.0/s`** (`12,329.9..12,994.9`, `1.05x` spread) | **`1.279x`** | `7,382.8/s` (`.NET`), `5,692.1/s` (Go) | **Pass** (`1.73x` Restate `.NET`, `2.25x` Restate Go) |
| **`bifrost-server` (`20,000` unkeyed)** | `WAL <= 900 B/job` | `10,614.0/s` (`811.3 B`) | **`14,650.9/s`** (**`809.5 B/job`**, `1.02x` spread) | **`1.380x`** | `5,706.0/s` (Go), `4,858.3/s` (`.NET`) | **Pass** (`2.57x` Restate Go, `3.02x` Restate `.NET`) |
| **`bifrost-server-keyed` (`64` keyed)** | `>= 3,000/s` | `1,787.7/s` (`4.45` commits) | **`3,478.3/s`** (`0.031` commits, `0.016` syncs) | **`1.946x`** | `3,809.5/s` (`.NET` bimodal `1.76x`) | **Pass** (`3.00x` DBOS Go `1,161.5/s`) |
| **`bifrost-server-keyed` (`2,048` keyed)** | `>= 9,500/s` | `5,907.1/s` (`1.035` stmts) | **`11,810.8/s`** (`0.025` stmts, `1.10x` spread) | **`1.999x`** | `7,707.9/s` (`.NET`) | **Pass** (`1.53x` Restate `.NET`, `3.39x` DBOS Go) |
| **`bifrost-server-keyed` (`20,000` keyed)** | `>= 10,500/s` | `6,620.8/s` (`1.031` stmts) | **`12,937.4/s`** (`0.019` stmts, `1.02x` spread) | **`1.954x`** | `2,270.7/s` (`.NET`) | **Pass** (`5.70x` Restate `.NET`, `3.09x` DBOS Go) |
| **`bifrost-server-workflow` (`2,048` HTTP/2)** | `>= 4,300/s` | `3,619.0/s` | **`4,998.8/s`** (`4,401.5..5,289.3`, `14,996.3` steps/s) | **`1.381x`** | `3,681.5/s` (`.NET`), `2,209.0/s` (Go) | **Pass** (`1.36x` Restate `.NET`, `2.26x` Restate Go) |
| **`bifrost-server-workflow` (`64` HTTP/2)** | Low-depth parity | `2,206.9/s` (`1.47x` spread) | **`1,933.5/s`** (`1,772.9..2,012.6`, `1.14x` spread) | `0.876x` | `2,169.5/s` (`.NET`), `2,105.3/s` (Go) | **Pass** (`33.1 ms` vs. `27.6 ms` embedded ceiling) |
| **`bifrost-workflow` (`2,048` embedded)** | `stmts <= 0.20` | `6,084.4/s` (`0.163` stmts) | **`6,059.2/s`** (`5,924.2..6,187.3`, **`0.161` stmts**) | `0.996x` | — | **Pass** (`1.04x` spread) |
| **Hosted drains (`20,000`)** | No regression | `26,423.6` / `15,715.9` / `11,435.8` | **`26,399.2`** / **`15,124.0`** / **`12,749.4/s`** | `0.999x` / `0.962x` / **`1.115x`** | — | **Pass** (`1.01x..1.02x` spread) |
| **Open-loop latency (`100..4,000/s`)** | `0/5` saturated | `0/5` saturated | **`0/5` saturated** across all 12 cells | — | Restate `4,000/s`: `5/5` saturated | **Pass** (`bifrost-server` `4,000/s` `p99 = 28.78 ms`) |

## 2. Five-Round T2 Throughput Medians (`7559ec93`)

| Arm | Jobs | Median (`/s`) | Min..Max (`/s`) | Spread | Worker CPU (`ms`) | Store CPU (`ms`) | WAL (`B`) | Stmts | Commits | WAL Syncs |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `Bifrost Fifo` | `64` | `5,333.3` | `3,902.4..6,881.7` | `1.76x` | `0.249` | `0.041` | `1,437.5` | `0.266` | `0.141` | `0.031` |
| `Bifrost Fifo` | `2,048` | `25,891.3` | `25,504.4..26,089.2` | `1.02x` | `0.020` | `0.032` | `657.5` | `0.099` | `0.020` | `0.017` |
| `Bifrost Fifo` | `20,000` | `26,399.2` | `26,264.0..26,504.1` | `1.01x` | `0.009` | `0.032` | `638.8` | `0.095` | `0.016` | `0.016` |
| `Bifrost Relaxed` | `64` | `4,923.1` | `3,615.8..5,039.4` | `1.39x` | `0.071` | `0.265` | `2,198.5` | `0.266` | `0.609` | `0.219` |
| `Bifrost Relaxed` | `2,048` | `14,639.0` | `14,251.9..14,948.9` | `1.05x` | `0.010` | `0.124` | `1,182.6` | `0.039` | `0.049` | `0.037` |
| `Bifrost Relaxed` | `20,000` | `15,124.0` | `15,011.6..15,341.0` | `1.02x` | `0.007` | `0.122` | `1,181.8` | `0.032` | `0.033` | `0.029` |
| `Bifrost KeyedRelaxed` | `64` | `3,062.2` | `2,976.7..3,809.5` | `1.28x` | `0.115` | `0.432` | `2,296.0` | `0.312` | `0.688` | `0.281` |
| `Bifrost KeyedRelaxed` | `2,048` | `11,723.0` | `11,577.2..12,068.4` | `1.04x` | `0.010` | `0.157` | `1,213.9` | `0.040` | `0.051` | `0.037` |
| `Bifrost KeyedRelaxed` | `20,000` | `12,749.4` | `12,511.7..12,808.2` | `1.02x` | `0.006` | `0.148` | `1,209.9` | `0.032` | `0.034` | `0.030` |
| `bifrost-workflow` | `64` | `2,318.8` | `2,206.9..2,746.8` | `1.24x` | `0.516` | `0.378` | `4,803.4` | `0.422` | `0.563` | `0.031` |
| `bifrost-workflow` | `2,048` | `6,059.2` | `5,924.2..6,187.3` | `1.04x` | `0.172` | `0.154` | `4,361.3` | `0.161` | `0.028` | `0.013` |
| `bifrost-workflow` | `20,000` | `6,770.3` | `6,732.4..6,804.6` | `1.01x` | `0.143` | `0.154` | `4,370.1` | `0.164` | `0.132` | `0.108` |
| `bifrost-server` | `64` | **`4,324.3`** | `4,183.0..4,413.8` | `1.06x` | `0.232` | `0.156` | `838.5` | `0.109` | `0.031` | `0.016` |
| `bifrost-server` | `2,048` | **`12,792.0`** | `12,329.9..12,994.9` | `1.05x` | `0.069` | `0.055` | `814.7` | `0.027` | `0.018` | `0.010` |
| `bifrost-server` | `20,000` | **`14,650.9`** | `14,581.5..14,801.7` | `1.02x` | `0.044` | `0.049` | `809.5` | `0.023` | `0.010` | `0.010` |
| `bifrost-server-keyed` | `64` | **`3,478.3`** | `2,723.4..3,855.4` | `1.42x` | `0.245` | `0.224` | `1,193.3` | `0.141` | `0.031` | `0.016` |
| `bifrost-server-keyed` | `2,048` | **`11,810.8`** | `10,893.6..11,941.7` | `1.10x` | `0.075` | `0.130` | `1,193.5` | `0.025` | `0.006` | `0.004` |
| `bifrost-server-keyed` | `20,000` | **`12,937.4`** | `12,784.5..12,998.8` | `1.02x` | `0.054` | `0.118` | `1,202.5` | `0.019` | `0.012` | `0.011` |
| `bifrost-server-workflow` | `64` | **`1,933.5`** | `1,772.9..2,012.6` | `1.14x` | `0.929` | `0.343` | `4,601.9` | `0.391` | `0.438` | `0.375` |
| `bifrost-server-workflow` | `2,048` | **`4,998.8`** | `4,401.5..5,289.3` | `1.20x` | `0.349` | `0.200` | `4,148.4` | `0.246` | `0.013` | `0.009` |
| `bifrost-server-workflow` | `20,000` | **`3,199.4`** | `3,106.4..5,775.3` | `1.86x` | `0.321` | `0.444` | `4,163.5` | `0.205` | `0.198` | `0.197` |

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
| `2026-12-15T22:33:37Z` .. `2026-12-16T05:09:12Z` | `rg-bifrost-bench-server-t2` | `benchsrvt2` | `Standard_FX8mds_v2` | `centralus` | `6h 35m 35s` (`6.59 h`, incl. idle wait before collection) | `7h` | `$11.09` (`$10.44` pro-rated per-second) | `az group exists -n rg-bifrost-bench-server-t2` = `false` (`rg-bifrost-528-independent` untouched) |
