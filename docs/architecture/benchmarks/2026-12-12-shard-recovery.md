# Shard recovery writes in allocator migration 0039

In [five paired Azure rounds](2026-12-12-shard-recovery.csv), every Relaxed comparison used less WAL on 0039. All ten candidate samples were below the 1,250 bytes/job objective, ranging from 1,214.6 to 1,231.2. Keep the change for the verified write reduction. At each window the candidate was faster in four pairs. Treat the speed gain as provisional.

Both default dispatch medians still miss the [issue thresholds](../../plans/2026-12-11-postgres-dispatch-optimization.md). The 128-lease configuration meets the issue medians and spread bounds. Both configurations miss 30,000 FIFO and 28,000 Relaxed jobs/s. Neither workflow transport has recovered to within 3% of [pre-sync throughput](2026-12-11-post-sync-controls.md) at either depth. This test isolates the migration and does not include the kernel recovery experiments.

| Cell | Depth | 0038 median/s | 0039 median/s | Change | 0039 range/s | Spread | Store CPU µs/unit | 0038 WAL B/unit | 0039 WAL B/unit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HTTP/2 workflows | 2,048 | 1,145.3 | 1,136.7 | -0.8% | 1,110.1–1,167.0 | 1.051× | 638.0 | 4,983.5 | 4,976.8 |
| HTTP/2 workflows | 20,000 | 1,850.0 | 1,909.0 | +3.2% | 1,714.1–2,022.5 | 1.180× | 530.6 | 4,972.4 | 4,970.5 |
| Embedded workflows | 2,048 | 1,129.2 | 1,172.9 | +3.9% | 1,111.4–1,316.9 | 1.185× | 1,154.8 | 11,579.7 | 11,269.4 |
| Embedded workflows | 20,000 | 1,332.3 | 1,345.9 | +1.0% | 1,291.5–1,431.1 | 1.108× | 1,297.5 | 11,025.8 | 10,991.7 |
| FIFO jobs, default | 20,000 | 20,754.2 | 20,833.5 | +0.4% | 20,519.7–21,432.6 | 1.044× | 36.1 | 638.4 | 638.6 |
| Relaxed jobs, default | 20,000 | 18,978.0 | 19,448.4 | +2.5% | 18,256.5–19,876.6 | 1.089× | 91.3 | 1,273.3 | 1,223.5 |
| FIFO jobs, 4 × 31 | 20,000 | 29,127.7 | 29,267.5 | +0.5% | 27,315.0–29,531.4 | 1.081× | 31.2 | 637.8 | 638.8 |
| Relaxed jobs, 4 × 31 | 20,000 | 23,393.7 | 24,303.8 | +3.9% | 23,406.0–24,738.7 | 1.057× | 77.4 | 1,278.9 | 1,224.5 |

The tuned FIFO owner used 31.2 µs/job. A continuously busy owner at that cost could process about 32,051 jobs/s. Two continuously busy Relaxed cores at 77.4 µs/job could process about 25,840 jobs/s. At the measured utilization, reaching 28,000 jobs/s needs about 67.2 µs/job. These are estimates at the current cost per job. The final comparison requires the stabilized combined stack.

## Why the write can be removed

A separate instrumented drain on the 0038 control recorded 20,000 speculative insert confirmations on the shard recovery heap. The equivalent plain insert removed all 20,000 confirmations, saving 960,000 record bytes or 48 bytes/job. Both traces contained 19,583 ordinary inserts, 417 inserts initializing a page and 20,000 deletes. Index splits and page images vary between runs. The table uses top-level WAL deltas from the uninstrumented comparison.

In the [guarded branch](../../../src/Bifrost.Schema/Allocator/Migrations/20261204000039_NewShardRecoveryRows.cs), a completion clears its shard. The remaining sharded rows are first leases, each with a new work ID. An existing recovery row for that ID indicates an inconsistency. The claim now aborts on a conflict. The general path for retries and moves is unchanged.

The conflict test reproduced the silent collision on 0038. On 0039 it checked the exact unique constraint, rolled back and successfully claimed the work with a matching recovery row. The upgrade test drained queues created at 0034 and 0035 through 0039. With PostgreSQL enabled, Server passed 41 tests, Durable passed 654 with 52 skips and Architecture passed 52. Both dedicated crash tests passed separately.

## Reproduction

Use the [same host and protocol](2026-12-11-post-sync-controls.md#reproduction). Build A38 from `3a94e2d6` and A39 from `446f8cfe`. The drivers include the post-timing checks from `525915e1`. Start with A38 in odd rounds and A39 in even rounds. All 40 dispatch cells verified 20,200 successful intents including warm-up, no outstanding leases or reservations and no remaining active counters. All 40 workflow cells verified the full terminal count, 64 additional warm-ups and zero residuals. Each workflow unit is a completed three-step run.

The 8 KiB single-write fdatasync probe took 23 µs before and 25 µs after the block. The same Lane A VM ran from 06:44 through 06:59 UTC on December 12 for this comparison and its diagnostics. That adds 0.25 VM hours, about $0.11 compute at $0.452/hour. Count this interval once within the full session.

| Local archive | SHA-256 |
|---|---|
| Paired runs and post-run calibration | `a32364cc304a809f92bb7d48c1e8b27d1827bb17982b75a2d2ab73f13d350daf` |
| Diagnostic traces including control and plain insert | `05e7a7a543e9df2c6091827237882dd4407137982fc44c83d3ce0b34fceee2af` |
