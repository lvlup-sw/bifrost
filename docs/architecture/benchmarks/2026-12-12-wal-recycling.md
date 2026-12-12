# WAL segment allocation and paced Relaxed latency

On the [Lane A Azure host](2026-12-12-shard-recovery.md), a fresh stock cluster missed the 25 ms p99 gate at 4,000 jobs/s in both sequences. Recycled 16 MiB segments brought median p99 below 12 ms. Two individual rounds exceeded 12 ms across the two sequences. Keep the stock segment size. A fresh 256 MiB segment gave a misleading result when the measured window fit inside the first file.

## Five rounds per sequence

All times are milliseconds. Columns give medians across rounds except for the worst round p99. All 50 cells completed every job with zero saturated rounds. See the [completion and handler percentiles](2026-12-12-wal-paced.csv), [timeline samples around the worst arrivals](2026-12-12-wal-timeline.csv) and [dispatch and workflow controls](2026-12-12-wal-controls.csv).

| Segment state | Rate/s | Preceded by 1,000/s | Completion p50 | Handler p99 | Completion p99 | Worst p99 |
|---|---:|:---:|---:|---:|---:|---:|
| Fresh 16 MiB | 1,000 | No, standalone | 5.010 | 8.620 | 8.793 | 9.053 |
| Fresh 16 MiB | 4,000 | No | 7.019 | 38.126 | 38.616 | 39.824 |
| Fresh 16 MiB | 4,000 | Yes | 6.963 | 36.294 | 36.788 | 37.827 |
| Recycled 16 MiB | 4,000 | No | 6.921 | 10.341 | 10.507 | 13.067 |
| Recycled 16 MiB | 4,000 | Yes | 6.881 | 10.400 | 10.559 | 12.322 |
| Fresh 256 MiB | 4,000 | No | 6.887 | 10.450 | 10.625 | 13.553 |
| Fresh 256 MiB | 4,000 | Yes | 6.794 | 496.720 | 496.857 | 501.703 |

At 4,000/s the measured 20 seconds generated about 178 MiB of WAL, including admission. The largest delay in all 10 fresh 16 MiB windows and all five sequenced 256 MiB windows overlapped a sampled segment crossing. None did in the 10 recycled windows or five standalone 256 MiB windows. On fresh 16 MiB standalone, a median of 11 crossings passed the highest file visible at the preceding sample. Recycled storage crossed the same number of segments with zero crossings past that file. The roughly 100 ms sample period brackets the delays and cannot identify the exact start of an allocation.

No checkpoint counter advanced during these short 4,000/s windows. The standalone fresh and recycled median cumulative sync times were 476 and 444 ms respectively. With large segments the slower sequence had **less** sync time, 460 versus 470 ms. The tail increase was already visible at handler entry. Together these observations implicate allocating the next segment as the main short-run stall. They leave the long-run checkpoint and reuse questions open.

## Operator guidance

Keep the library independent of storage settings. On a disposable test cluster, measure the WAL insert position change per second under representative load. Multiply by the time until the next completed checkpoint can return files for reuse. Allow space for the largest bursts, full-page writes, archival delays and retention. At 8.9 MiB/s the 24 verified segments cover about 43 seconds at most. They are a short diagnostic reserve. The current file may be partially consumed. A 192-segment reserve at this rate would cover about 345 seconds. Neither figure is a disk limit.

Before changing an operator-managed cluster, record its current settings and provision free space for both retained and new WAL. Track available space, replication slot retention, archive backlog, checkpoints and p99. Stop the rollout if growth approaches the disk budget or the tail worsens. Restore the prior minimum WAL setting and monitor normal recycling. Never delete WAL files by hand. The [disposable reserve procedure](../../../verification/benchmarks/postgres-dispatch/README.md#investigate-storage-without-changing-a-customer-database) uses forced switches for experiments only.

## Reproduction

Use `fc7ca024` with default direct hosted Relaxed and the plan's CPU placement. Run `wal_probe.py` with 20 seconds and a three-second ramp per rate. In odd rounds run fresh 16 MiB, recycled 16 MiB, then fresh 256 MiB, testing standalone 4,000/s then 1,000/s followed by 4,000/s on a separate fresh cluster. Reverse both block orders on even rounds. Always preserve the order within the two-rate sequence. Finish every round with standalone fresh 1,000/s and all eight controls. Each rate gets a new database. The recycled arm used 24 switches, a checkpoint and a contiguous reserve check with a 512 MiB minimum. Median setup took 1.984 seconds and retained 400 MiB.

All 40 controls passed the independent terminal and residual checks. At 20,000, default FIFO and Relaxed medians were 20,620 and 20,159 jobs/s. Embedded and HTTP/2 reached 1,878 and 2,430 completed workflows/s. These are experiment controls. The storage probe moved from 26 to 24 µs per 8 KiB fdatasync. The local archive SHA-256 is `08d4c00c6611d9d455cdda87363cd734dd2ac182c1915a0065225a1d8f6007fd`. The interval from 08:30:08 to 09:00:13 UTC on December 12 adds 0.501 Lane A VM hours, about $0.23 estimated compute.
