# Hosted windows and mixed handlers on allocator 0039

Keep the fixed defaults. The adaptive prototype allowed more short jobs to run between commits. It also increased the time already leased jobs spent waiting when handlers slowed down. The default still allows at most 64 leases with two workers and 31 prefetched jobs each on the test host. For a pool with at least 128 places and consistently short independent jobs, compare four workers with 31 prefetched jobs each against the existing configuration. Monitor lease age and capacity left for other dispatchers.

## Handler slowdown

In one held-out [mixed workload](2026-12-12-mixed-handlers.csv), each arm had two workers. The second quarter of the jobs began with 120 consecutive 5 ms waits, then one 5 ms wait in every eight jobs through the end of that quarter. Every other handler completed synchronously. All 12 cells drained with no remaining leases or reservations, no duplicate invocation and at most two handlers executing at once. These are handler-entry observations, separate from paced completion latency.

| Policy and jobs | Fixed 64 p99 lease age | Adaptive p99 | Fixed 128 p99 | Fixed 64 worst | Adaptive worst |
|---|---:|---:|---:|---:|---:|
| FIFO 2,048 | 167.0 ms | 274.3 ms | 296.0 ms | 173.3 ms | 309.8 ms |
| FIFO 20,000 | 23.4 ms | 22.8 ms | 78.1 ms | 165.6 ms | 305.3 ms |
| Relaxed 2,048 | 311.2 ms | 331.7 ms | 388.1 ms | 355.7 ms | 441.9 ms |
| Relaxed 20,000 | 81.9 ms | 81.6 ms | 179.8 ms | 308.0 ms | 449.2 ms |

The prototype started at 64. It required four full observations of at least half a window and 64 fast handler observations before growing to 128. It withheld new grants on slow service or lease pressure and used a 100 ms cooldown. At 20,000 FIFO jobs the observed target rose to 128 at handler index 256, returned to 64 at 5,001 and rose again at 11,783. The slow interval began at 5,000. The controller cannot retract leases that have already been granted. This prototype remains outside the product.

## Larger capacity diagnostic

A [separate sweep](2026-12-12-window-sweep.csv) used a 256-place pool, four workers, two store cores and a maximum SQL batch of 128. FIFO peaked at 128 leases at every setting. Relaxed reached peaks of 128, 192 and 256. Its store CPU per job fell from 75.8 to 68.9 to 68.5 µs. The corresponding rates were 23,475, 27,257 and 27,464 jobs/s. The larger windows amortized each commit over more jobs, from about 57 to 82 to 105. None of these cells qualifies the 128-place pool.

## Order check

The original driver filtered a fixed list of modes, even when given a reversed list. The [five fixed-order rounds](2026-12-12-window-screen.csv) therefore serve only as a screen. Each round includes 32 dispatch cells and four workflow cells. The unconfigured arm always ran first. Differences between that arm and its equivalent explicit configuration cannot establish a benefit.

Use the [0039 environment](2026-12-12-shard-recovery.md) and a fresh database per cell. The window and handler diagnostics used local experimental patches against `446f8cfe`. The SHA-256 digests are `e42b186e54bc3f3287a21fe3f41b70b9cd7eaf3b318a5ddfb78a10687f89c2ce` for adaptive prefetch and `72da90523ee421a854ce7a8ee2d1f5c5a49c2b95d945dc001cf0b05dfc2c11ac` for the additional handler trace. The archive digest is `513f43908ee92dd2d1fbe3120b8122e3bd87f24a604a19a055b633e3ff5fa3ff`. The post-run 8 KiB fdatasync probe took 24 µs.

The SQL screen, reserve verification and window diagnostics shared the Lane A VM from 06:59 through 07:20:30 UTC on December 12. This interval adds 0.358 VM hours, about $0.16 estimated compute. It is part of the same session as the preceding control and migration runs.

## Alternating order

In [five alternating rounds](2026-12-12-window-ordered.csv) the 128-lease configurations cleared the issue's median and spread thresholds. Neither met the CPU or throughput objectives. Keep the fixed default for general use. For consistently short handlers, try 2 × 63 alongside 4 × 31. The 20,000-job medians differed by less than 2% between those two settings. The 64-lease controls varied more than that even with identical settings. These results do not justify preferring one worker count.

The first two columns of rates cover 2,048 jobs. The remaining columns cover 20,000. Rates are jobs/s, CPU is store µs/job and spread is maximum divided by minimum.

| Mode | FIFO 2k | Relaxed 2k | FIFO median | Min | Spread | CPU | Relaxed median | Min | Spread | CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| hosted | 20,052 | 16,403 | 21,574 | 21,011 | 1.087× | 38.7 | 17,462 | 17,443 | 1.011× | 102.6 |
| hostedDI | 23,573 | 17,882 | 22,474 | 22,288 | 1.035× | 39.4 | 17,775 | 17,415 | 1.058× | 101.4 |
| hosted2x31 | 23,710 | 17,396 | 22,892 | 22,521 | 1.033× | 38.7 | 18,201 | 17,985 | 1.024× | 100.7 |
| hosted4x15 | 23,759 | 16,699 | 22,712 | 20,886 | 1.140× | 38.8 | 17,558 | 16,826 | 1.113× | 102.7 |
| hosted2x63 | 27,863 | 19,024 | 26,380 | 25,950 | 1.034× | 35.1 | 21,080 | 20,029 | 1.082× | 88.9 |
| hosted128 | 27,587 | 20,292 | 25,947 | 24,129 | 1.126× | 35.4 | 20,893 | 19,742 | 1.121× | 90.2 |
| adaptive | 26,676 | 20,385 | 26,708 | 26,223 | 1.039× | 34.7 | 21,785 | 20,899 | 1.110× | 85.4 |
| early | 23,286 | 17,159 | 22,303 | 21,642 | 1.134× | 38.7 | 17,635 | 16,929 | 1.130× | 104.1 |

At 4 × 31, Relaxed wrote 1,238.4 WAL bytes/job. Its 90.2 µs/job implies about 22,173 jobs/s on two fully occupied store cores at the measured cost. The single ordered FIFO lane at 35.4 µs/job implies about 28,249 jobs/s. Both need lower costs. A 500 µs flush interval (`early`) left Relaxed commits per job unchanged at 0.0332 to four decimal places and raised store CPU per job from 102.6 to 104.1 µs. The adaptive mode still fails the mixed-handler check above.

The diagnostic used the same `446f8cfe` prototype and the explicit-order fix in `c7351657`. Run the modes in table order and reverse on even rounds, with FIFO and Relaxed at both depths. Every round used the original A39 workflow binaries as controls. At 2,048 and 20,000 runs their medians were 1,078 and 1,154 embedded and 1,050 and 1,743 HTTP/2 completed workflows/s. These controls predate the kernel fixes. The raw order matched the requested order on every round. All 160 dispatch cells passed the warm-up, outcome, outstanding work and lease checks. All 20 workflow cells passed the terminal and residual checks.

The 8 KiB fdatasync probe moved from 25 to 24 µs. The Lane A interval from 07:43:36 to 07:58:18 UTC on December 12 adds 0.245 VM hours, about $0.11 estimated compute. The local archive SHA-256 is `a79bbdacdbd008cb77fc0c5ec62f85641f7aa175f20ff2d26c0f858d1eb0a76d`.
