# Dispatch bounds on Azure

[PR 541](https://github.com/lvlup-sw/bifrost/pull/541) implements items 1, 2, 3 and 6 of [issue 525](https://github.com/lvlup-sw/bifrost/issues/525). The throughput targets assume a window of 128 leases. On two worker CPUs, the default dispatcher uses two worker tasks and prefetches 31 leases per task. It can hold 64 leases even with a pool limit of 128.

**Pre-sync results.** These figures use the historical PR snapshot `f38aacb8`. See the [stock-WAL follow-up](2026-12-11-fixed-windows.md) before choosing a window. The revised dispatcher clears the hosted throughput targets with 128 leases. Strict FIFO meets its throughput and CPU targets. Relaxed clears the paced targets with recycled 16 MiB WAL segments. A fresh 16 MiB store still misses the 25 ms p99 target at 4,000/s. These are separate tests of throughput and latency. The default configuration does not clear every gate.

## What changed

- **FIFO.** The original limited window checked the pending index twice and could sort the rest of the backlog after a blocked head. Migration 36 walks the position index once and locks eligible intents as it goes. This costs one ordered scan through the requested number of eligible rows plus the rows skipped. A long ineligible prefix still costs a scan on each call. The dispatcher retains the pool lock, generation fences, lease checks and commit boundary. Work IDs keep the ordered UUID format. Lease tokens use independent random UUIDs.
- **Completion.** Inline success uses a cached plan with point lookups and returns a count. The strict handoff computes one timestamp and one accepted count for the batch. The fast transition trigger maintains the recovery tables directly for unkeyed first leases and their completions. Other transitions keep the general path.
- **Relaxed.** Watching plain grants alone missed sustained handoffs. Both paths now watch for low yield. Parked pumps finish their existing leases, and the owner expands at a full batch, a full local window or a failed fallback probe with pending work. The single-tenant SQL looks up each selected reservation by invocation and uses the row locations locked in the same statement for the update and deletion.
- **Validation.** A warm-up plan can scan all work IDs that are null for a tenant. During one stalled round the work-ID index fetched over 450 million rows. A fresh-database regression also exposed a 512-row update scan for 16 reservations. The test now counts rows fetched by the grant and handoff on a new backend. The admission session has separate counters.

## Five-round comparison

Raw [drain measurements](2026-12-11-dispatch-bifrost.csv) and [paced measurements](2026-12-11-dispatch-latency.csv) include all five rounds of each reported cell. Rates follow the harness summary and divide jobs by the recorded drain seconds for each round. Rounding of the recorded time can give a slightly different rate from the raw rate column. Spread is the maximum divided by the minimum. CPU is the PostgreSQL container's CPU milliseconds per job. Each throughput cell has 20,000 jobs unless noted.

At **128 leases** the revised build passed both median gates, the FIFO minimum and both spread limits. Compared with PR 541 at the same window, FIFO improved **19.0%** and Relaxed **30.5%**. At **64 leases** they improved **17.0%** and **15.0%** respectively. Neither default median reached the 128-lease target. To use the measured configuration, set `WorkerCount = 4` and `PrefetchPerWorker = 31` on a pool allowing 128 leases. The model assumes short handlers. Raising concurrency or buffering leases for slow handlers needs separate validation.

| Build and window | Policy | Jobs/s | Min | Max | Spread | Store CPU | Commits/job |
|---|---|---:|---:|---:|---:|---:|---:|
| PR 541 · 64 | Fifo | 17,053.2 | 16,726.6 | 17,155.6 | 1.03× | 0.0486 | 0.0161 |
| Revised · 64 | Fifo | 19,950.1 | 19,598.2 | 20,249.1 | 1.03× | 0.0399 | 0.0161 |
| PR 541 · 64 | Relaxed | 16,146.0 | 16,069.4 | 16,277.4 | 1.01× | 0.1138 | 0.0332 |
| Revised · 64 | Relaxed | 18,568.4 | 17,587.1 | 18,737.1 | 1.07× | 0.0987 | 0.0331 |
| PR 541 · 128 | Fifo | 21,523.9 | 21,347.0 | 21,682.6 | 1.02× | 0.0436 | 0.0083 |
| Revised · 128 | Fifo | 25,608.2 | 25,316.5 | 26,208.9 | 1.04× | 0.0362 | 0.0083 |
| PR 541 · 128 | Relaxed | 16,871.9 | 16,341.2 | 16,950.6 | 1.04× | 0.1127 | 0.0166 |
| Revised · 128 | Relaxed | 22,021.6 | 21,889.0 | 22,328.9 | 1.02× | 0.0852 | 0.0175 |
| Revised · 4 (2,048 jobs) | Fifo | 4,708.0 | 4,616.8 | 4,750.6 | 1.03× | 0.1615 | 0.2842 |
| Revised · 4 (20,000 jobs) | Fifo | 4,942.8 | 4,873.5 | 5,010.8 | 1.03× | 0.1714 | 0.2539 |

The hosted comparison used 256 MiB WAL segments for both builds. The strict four-lease test used stock 16 MiB segments and ran before the final Relaxed-only SQL update and the adjustment to when the dispatcher publishes completions. It cleared 3,400 jobs/s and 0.180 ms/job. The 20,000-job rate exceeded the 2,048-job rate with 6.1% more CPU per job.

A FIFO wake can finish in its claim transaction. A Relaxed handoff completes one batch and leases the next. With 128 leases and two active Relaxed shards, the steady-state commit floors are 1/128 for FIFO and 1/64 for Relaxed. The strict four-lease floor is 1/4. The measurements exceed those three floors by 6.2%, 12.0% and 1.6% respectively. Initial grants, partial batches and other database transactions add to those figures. See the [model](theoretical-performance-bounds.md).

## Paced arrivals and WAL

The paced workload uses the default two worker tasks, a 3-second ramp and a 20-second measurement. Latency includes admission, queueing and durable completion. The percentiles are medians of the five per-round percentiles.

| Store | Offered/s | Saturated | p50 ms | p99 ms | Worst round p99 ms | Handler p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| Fresh 16 MiB | 4,000 | 0/5 | 6.86 | 34.80 | 36.83 | 34.35 |
| Fresh 256 MiB | 1,000 | 0/5 | 4.83 | 7.81 | 8.03 | 7.70 |
| Fresh 256 MiB | 4,000 | 0/5 | 6.96 | 488.58 | 496.97 | 488.00 |
| Recycled 16 MiB | 1,000 | 0/5 | 4.83 | 7.79 | 9.40 | 7.69 |
| Recycled 16 MiB | 4,000 | 0/5 | 6.73 | 10.09 | 20.47 | 9.96 |

An early build had a saturated run even on separate physical cores. Its four unsaturated 4,000/s rounds had completion p99 between 34 and 38 ms. Handler entry showed spikes roughly every 6,160 jobs. Five diagnostic runs with 256 MiB segments and only the 4,000/s cell looked promising at 10.68 ms median p99. Running 1,000/s first moved a segment rollover into the following measurement and raised the 4,000/s p99 to 488.58 ms. A larger segment can defer a stall and make it worse. We do not recommend that change for latency.

The warm-store control retains the usual 16 MiB segments. On a disposable cluster the driver sets `min_wal_size=512MB`, forces 24 segment switches, checkpoints and verifies that at least 24 segments are available before starting the workload. The cost of preparing this reserve is outside the latency clock. Both the warm store and the large-segment control run 1,000/s before 4,000/s. The fresh 16 MiB control runs 4,000/s alone. These measurements do not establish a long-running tail bound. Segment size is an initialization choice for a PostgreSQL cluster. The library changes no database durability or deployment settings.

## Correctness checks

The initial experimental dispatcher passed 132 allocator tests. The dedicated crash driver also passed the recovery case on a separate container before the final change to publish completions after returning local slots. The 183 ledger tests include the allocation limit of less than 200 bytes per append and explicit null-hash checks. The architecture suite passed 52 tests.

## Reproduction

The test VM was an Azure Standard_D8ads_v6 in West US 2 with Ubuntu 24.04, AMD EPYC 9V74, local NVMe and ext4. PostgreSQL 16.16 ran in a 4 GiB container with 1 GiB of shared buffers. The .NET 10.0.11 Release worker used `DOTNET_PROCESSOR_COUNT=2`. PostgreSQL used CPUs 0 and 2 and the worker used 4 and 6. These are four distinct physical cores. An initial 0,1 / 2,3 test placed each process on two hardware threads of a single core and is excluded from the comparison. The 8 KiB `pg_test_fsync` calibration measured 24,634 single-write `fdatasync` operations/s. The original qualification host measured 1,858 to 2,238/s.

The Azure driver used the repository's `compare.py` PostgreSQL setup, CSV writers and `BifrostBench` Release binaries directly. Each block started a new container. Each cell used a fresh database. The two builds ran in separate blocks on the same VM. The baseline is PR head `f38aacb8` with the same benchmark executable as the revised build. Only the harness adds the explicit window arm. The library defaults stay unchanged. All runs used `fsync=on`, `synchronous_commit=on` and `full_page_writes=on`.

To exercise the same cells through the full harness, run from the repository root on an isolated host. The normal latency block also covers FIFO and KeyedRelaxed. The Azure driver selected only Relaxed for latency.

```bash
python3 verification/benchmarks/postgres-dispatch/compare.py /tmp/dispatch-128 \
  --engine docker --store-cpus 0,2 --worker-cpus 4,6 --repeats 5 \
  --depths 20000 --bifrost-modes hosted,hosted128 --bifrost-policies Fifo,Relaxed \
  --wal-segment-mb 256 --latency-rates 1000,4000 --latency-seconds 20 \
  --bifrost-server-modes workflow --bifrost-server-workflow-depths 2048,20000 \
  --bifrost-workflow-depths 2048,20000 --external-modes none --restate-modes none \
  --dbos-modes none --skip-warp
```

Use a new output directory and `--wal-segment-mb 16 --latency-rates 4000` for the cold storage control. Use `--wal-segment-mb 16 --warm-wal --latency-rates 1000,4000` for the warm store. For strict FIFO use `--wal-segment-mb 16 --depths 2048,20000 --bifrost-modes strict4 --bifrost-policies Fifo --latency-rates none`.
