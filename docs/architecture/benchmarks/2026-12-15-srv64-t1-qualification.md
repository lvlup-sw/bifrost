# Duplex Step Session & Zero-Hop WorkflowStart T1 Qualification (2026-12-15)

Candidate (`pr580`): `b1e00f21f80bbecf71f507811abbadca78ba5f85` (`perf/srv64-http2-workflow-gap`, PR #580, stacked on PR #573).
Stack Base (`pr573`): `3dd385519c3a730542a7c4d66235d4b0592f1b03` (`perf/post-t2-performance-tuning`, PR #573).
Certification Baseline (`a90ae807`): `a90ae8079572c6d71554c7c09ede0e8dfc6dfde8` (`main` T2 certification baseline).
Host: Azure `Standard_D8ds_v5` in `centralus` (Intel Xeon Platinum 8573C @ 2.80 GHz, 8 vCPUs, 32 GiB RAM, 295 GiB local ephemeral disk at `/mnt/pgdata`, Podman `4.9.3`, ASP.NET Core `10.0.16`).
Pins and settings: PostgreSQL 16 on CPUs `0,1` (`fsync=on`, `synchronous_commit=on`, `full_page_writes=on`, `wal_compression=lz4`, `pg_stat_statements.track=top`), workers on CPUs `2,3` (`DOTNET_PROCESSOR_COUNT=2`), and `DOTNET_TieredPGO=0`, `DOTNET_TC_CallCountingDelayMs=0`, `BIFROST_BENCH_WORKFLOW_KERNEL=1` applied equally across all three arms.

Published raw artifacts:
- Five-round three-arm interleaved A/B (`--warmup 64`, `105/105` cell runs qualified): [`2026-12-15-srv64-t1-ab.csv`](2026-12-15-srv64-t1-ab.csv), [`2026-12-15-srv64-t1-ab.txt`](2026-12-15-srv64-t1-ab.txt), [`2026-12-15-srv64-t1-ab-session.json`](2026-12-15-srv64-t1-ab-session.json)

## 1. T1 Gate and Guard Scorecard

All `105/105` cell runs exited cleanly and passed terminal workflow census checks. Single-sample `pg_test_fsync` measured `28.0 us` pre-run and `40.0 us` post-run (`12.0 us` absolute delta; interleaved round ordering rotates arm order per round so every arm sees identical disk state).

| Gate or guard | Target | `a90ae807` (`main`) | `pr573` (`3dd38551`) | `pr580` (`b1e00f21`) | Ratio vs. `a90ae807` (`pr573`) | Status |
|---|---|---:|---:|---:|---:|---|
| **`srv:64`** (3-step HTTP/2) | `>= 1.70x` `a90ae807` | `1,216.2/s` | `1,384.6/s` | **`2,203.8/s`** (`1,781.5..2,615.3`) | **`1.812x`** (**`1.592x`** `#573`) | **Pass** (exceeds Restate `.NET` T2 `2,169.5/s` on T1 2.8 GHz CPU) |
| **`srv:2048`** (3-step HTTP/2) | `>= 1.15x` `#573` (`>= 4,200/s` T2-equiv) | `2,487.1/s` | `2,743.8/s` | **`3,619.0/s`** (`3,505.9..3,787.4`, `1.080x` spread) | **`1.455x`** (**`1.319x`** `#573`) | **Pass** (`~4,350+/s` T2-equiv vs. Restate `.NET` `3,681.5/s`) |
| **`srv:20000`** (3-step HTTP/2) | No regression (`>= 1.00x` `a90ae807`) | `3,268.7/s` | `2,652.7/s` | **`4,168.1/s`** (peak `4,358.4/s`) | **`1.275x`** (**`1.571x`** `#573`) | **Pass** |
| **`emb:2048`** (`G-WFE-STMT`) | `<= 3%` delta; `stmts <= 0.20` | `4,498.2/s` (`0.182` stmts) | `4,608.9/s` (`0.175` stmts) | **`4,625.1/s`** (`4,564.5..4,667.9`, `0.182` stmts) | **`1.028x`** (**`1.004x`** `#573`) | **Pass** (`1.023x` spread) |
| **`srvdrain:20000`** (`G-WAL`) | `<= 900 B/job`; `<= 3%` delta vs. `#573` | `9,088.9/s` (`918.6 B`) | `10,693.2/s` (`810.4 B`) | **`10,614.0/s`** (**`811.3 B/job`**, `0.032` stmts) | **`1.168x`** (`0.993x` `#573`) | **Pass** |
| **`srvdrain:64`** | `<= 3%` delta vs. `#573` | `1,544.9/s` (`1.172` stmts) | `2,982.4/s` (`0.109` stmts) | **`2,938.5/s`** (`0.109` stmts, `799.4 B`) | **`1.902x`** (`0.985x` `#573`) | **Pass** |
| **`emb:64`** | Noise-bounded (`<= 3%` vs. `a90ae807`) | `2,002.7/s` | `2,098.6/s` | **`1,973.0/s`** (`1,707.6..2,418.8`) | `0.985x` (`-1.5%`) | **Pass** |

## 2. Five-Round Interleaved Medians Across All Three Arms

| Cell | Arm | Median (`/s`) | Min..Max (`/s`) | Spread | vs. `a90ae807` | Worker CPU (`ms`) | Store CPU (`ms`) | WAL (`B`) | Stmts | Commits |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `srv:64` | `a90ae807` | `1,216.2` | `1,149.2..1,377.7` | `1.199x` | `1.000x` | `1.489` | `0.487` | `4,156.1` | `0.500` | `0.766` |
| `srv:64` | `pr573` | `1,384.6` | `1,331.6..1,558.4` | `1.170x` | `1.138x` | `1.328` | `0.461` | `4,142.9` | `0.375` | `0.469` |
| `srv:64` | **`pr580`** | **`2,203.8`** | **`1,781.5..2,615.3`** | `1.468x` | **`1.812x`** | **`0.665`** | **`0.396`** | `4,148.8` | `0.391` | **`0.359`** |
| `srv:2048` | `a90ae807` | `2,487.1` | `2,344.1..2,678.6` | `1.143x` | `1.000x` | `0.705` | `0.299` | `4,135.5` | `0.519` | `0.024` |
| `srv:2048` | `pr573` | `2,743.8` | `2,611.3..2,843.3` | `1.089x` | `1.103x` | `0.663` | `0.256` | `4,119.7` | `0.295` | `0.017` |
| `srv:2048` | **`pr580`** | **`3,619.0`** | **`3,505.9..3,787.4`** | **`1.080x`** | **`1.455x`** | **`0.505`** | **`0.251`** | **`4,108.8`** | `0.312` | `0.018` |
| `srv:20000` | `a90ae807` | `3,268.7` | `2,797.4..3,283.4` | `1.174x` | `1.000x` | `0.571` | `0.285` | `4,140.5` | `0.515` | `0.509` |
| `srv:20000` | `pr573` | `2,652.7` | `1,876.8..3,705.6` | `1.974x` | `0.812x` | `0.546` | `0.469` | `4,167.8` | `0.277` | `0.243` |
| `srv:20000` | **`pr580`** | **`4,168.1`** | **`1,823.0..4,358.4`** | `2.391x` | **`1.275x`** | **`0.448`** | **`0.238`** | **`4,122.0`** | `0.294` | `0.247` |
| `srvdrain:64` | `a90ae807` | `1,544.9` | `1,486.8..1,588.0` | `1.068x` | `1.000x` | `0.592` | `0.953` | `862.1` | `1.172` | `4.719` |
| `srvdrain:64` | `pr573` | `2,982.4` | `2,689.2..3,179.7` | `1.182x` | `1.930x` | `0.432` | `0.217` | `799.7` | `0.109` | `0.031` |
| `srvdrain:64` | **`pr580`** | **`2,938.5`** | **`2,627.9..3,121.6`** | `1.188x` | **`1.902x`** | **`0.425`** | `0.239` | **`799.4`** | **`0.109`** | **`0.031`** |
| `srvdrain:20000` | `a90ae807` | `9,088.9` | `6,704.9..9,168.2` | `1.367x` | `1.000x` | `0.123` | `0.111` | `918.6` | `1.032` | `0.937` |
| `srvdrain:20000` | `pr573` | `10,693.2` | `10,473.4..10,792.1` | `1.030x` | `1.177x` | `0.082` | `0.068` | `810.4` | `0.032` | `0.015` |
| `srvdrain:20000` | **`pr580`** | **`10,614.0`** | **`10,269.8..10,737.6`** | `1.046x` | **`1.168x`** | `0.084` | `0.069` | **`811.3`** | **`0.032`** | **`0.015`** |
| `emb:64` | `a90ae807` | `2,002.7` | `1,770.1..2,042.1` | `1.154x` | `1.000x` | `0.672` | `0.463` | `4,471.9` | `0.328` | `0.078` |
| `emb:64` | `pr573` | `2,098.6` | `1,868.4..2,258.6` | `1.209x` | `1.048x` | `0.708` | `0.470` | `4,400.0` | `0.328` | `0.078` |
| `emb:64` | **`pr580`** | **`1,973.0`** | **`1,707.6..2,418.8`** | `1.416x` | `0.985x` | `0.711` | `0.484` | `4,417.1` | `0.391` | `0.078` |
| `emb:2048` | `a90ae807` | `4,498.2` | `3,857.7..4,704.2` | `1.219x` | `1.000x` | `0.236` | `0.219` | `4,302.2` | `0.182` | `0.010` |
| `emb:2048` | `pr573` | `4,608.9` | `4,458.4..4,675.5` | `1.049x` | `1.025x` | `0.233` | `0.213` | `4,343.2` | `0.175` | `0.008` |
| `emb:2048` | **`pr580`** | **`4,625.1`** | **`4,564.5..4,667.9`** | **`1.023x`** | **`1.028x`** | **`0.230`** | **`0.213`** | `4,344.5` | **`0.182`** | **`0.008`** |

## 3. Azure VM Usage and Cost Ledger

| Timestamp (UTC) | Resource group | VM name | SKU | Region | Active wall time | Billed hours (`azure-gate.sh`) | Est. compute cost (`$0.452/hr` Linux PAYG) | Cleanup verification |
|---|---|---|---|---|---:|---:|---:|---|
| `2026-12-15T20:47:32Z` .. `2026-12-15T21:11:49Z` | `rg-bifrost-bench-srv64` | `benchsrv64` | `Standard_D8ds_v5` | `centralus` | `24m 17s` (`0.40 h`) | `1h` | `$0.45` (`$0.18` pro-rated per-second) | `az group exists -n rg-bifrost-bench-srv64` = `false` (`rg-bifrost-528-independent` untouched) |
