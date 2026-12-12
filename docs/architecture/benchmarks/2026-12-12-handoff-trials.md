# Relaxed handoff cost after allocator 0039

[Five alternating rounds](2026-12-12-handoff-trials.csv) tested removing repeated reads in the completion and replacement-grant statement. Each step builds on the previous one. The first two together merit an independent repeat. Leave the pending lookup unchanged.

| Change | Default jobs/s | CPU µs | WAL B/job | 4 × 31 jobs/s | CPU µs | WAL B/job |
|---|---:|---:|---:|---:|---:|---:|
| Original | 19,445.9 | 91.9 | 1,230.4 | 24,190.1 | 78.0 | 1,219.6 |
| Reuse scope and generation | 19,767.0 | 90.0 | 1,222.7 | 24,352.8 | 77.8 | 1,214.9 |
| Also remove early generation join | 20,070.1 | 88.1 | 1,225.1 | 24,354.9 | 76.8 | 1,230.6 |
| Also carry pending row location | 20,224.4 | 87.5 | 1,230.1 | 24,486.4 | 75.8 | 1,224.0 |

Carrying the matched intent's scope and generation into the materialized completion input avoids a second lookup to build the set of distinct scopes. Skip the earlier unlocked generation read only when the ordered shared generation locks and generation equality on the subsequently locked intent remain. Both the lease match and the expiry recheck after locking remain mandatory. These changes together increased the median by 3.2% at the default and 0.7% at 128 leases. Each won four of five pairs against the control. The slowest default control reached only 17,490 jobs/s. The 128-lease CPU cost still exceeds the 70 µs objective.

The final trial reused the tuple location only for a single-tenant unkeyed pending candidate in the same statement. It retained the logical identity checks and both row locks. An isolated PostgreSQL test held an update to the last pending row through handoff, then committed it. The next scan granted that invocation exactly once. Even so, the incremental median of paired throughput changes was +1.3% at the default and −0.5% at 128 leases. The experiment does not justify a shared pending path change.

## Protocol

Use the [renewal setup](2026-12-12-renewal-contention.md#isolating-the-renewal-change) on the Lane A VM, with the ABrenew product. Apply temporary function replacements after schema initialization and before warm-up, to dispatch databases only. Run the table top to bottom in odd rounds and reverse in even rounds. Each arm runs default and 4 × 31 FIFO and Relaxed at 20,000 jobs, plus embedded and HTTP/2 controls at 2,048 and 20,000 workflows. All 80 dispatch samples passed outcome, capacity and residual checks. All 80 workflow samples passed the independent terminal census. The unchanged HTTP/2 control at 20,000 ranged from 2,443 to 2,631 across arm medians. Differences of this size in separate workflow databases cannot be attributed to the dispatch SQL.

The 8 KiB fdatasync probe moved from 23 to 26 µs. The local archive SHA-256 is `3e3db76b5cf7c1beafe16e7e4f6715acad49a73afa151e2c2f96037b0229fe5f`. From 08:09:14 to 08:30:08 UTC on December 12 the block used 0.348 VM hours, about $0.16 estimated compute.

## Result copying and timestamp work

A [second five-round block](2026-12-12-handoff-output.csv) independently varied how the Relaxed handoff returned rows and how the two dispatch modes generated ordered work IDs. Keep the original UUID generation. The isolated timestamp change took tuned FIFO above 30,000 jobs/s in just this one comparison. It did not lower its CPU cost, and adding it to the changed handoff lowered tuned Relaxed throughput.

| Change | Default FIFO | Default Relaxed | 4 × 31 FIFO | FIFO µs/job | 4 × 31 Relaxed | Relaxed µs/job |
|---|---:|---:|---:|---:|---:|---:|
| Control | 21,084 | 19,395 | 29,834 | 30.5 | 25,239 | 74.4 |
| Assign loop outputs directly | 21,250 | 19,962 | 29,752 | 30.8 | 25,299 | 74.4 |
| Compute timestamp bytes once | 21,086 | 19,689 | 30,063 | 30.7 | 24,763 | 76.6 |
| Both | 21,250 | 20,103 | 29,454 | 30.9 | 24,360 | 77.9 |

The direct output variant removed the intermediate record and skipped a shard read when the steal budget was necessarily zero. It improved default Relaxed throughput in four of five pairs. The tuned median rose only 0.2%, with no median store CPU reduction. This is insufficient to promote the change. The timestamp experiment kept the sequence bits and independent random work ID suffix and lease token.

Use the preceding protocol and the order in this table. All 160 samples qualified, including 80 unchanged workflow controls. The 8 KiB fdatasync probe stayed at 24 µs. From 09:27:01 to 09:47:42 UTC the Lane A VM added 0.345 hours, about $0.16 estimated compute. The local archive SHA-256 is `63d02a3d925c71290fd8d9ddf212629ff370bfc7a06fdfed7d1bb61fbdc6fc19`.

## Independent repeat for migration 0040

The [second block](2026-12-12-handoff-repeat.csv) confirmed both gains at 20,000 and reduced store CPU in each Relaxed cell. Retain the scope reuse and removal of the unlocked generation read. Keep the pending lookup, output loop and work ID generation unchanged. The installed function returned by `pg_get_functiondef` after upgrading 0039 to 0040 matched the trial function byte for byte. The SHA-256 of each export with its trailing newline is `258c87fce79ddb2ce7bce5f4e02d74941f3168b56621dfde32a756928fb45ecf`.

| Relaxed | Jobs | Control/s | Trial/s | Control → trial store µs/job | Trial max/min | Trial WAL B/job |
|---|---:|---:|---:|---:|---:|---:|
| Default | 2,048 | 17,893.9 | 18,784.9 | 95.2 → 91.1 | 1.098 | 1,240.4 |
| Default | 20,000 | 19,951.5 | 20,682.0 | 90.0 → 87.2 | 1.221 | 1,229.4 |
| 4 × 31 | 2,048 | 21,897.0 | 22,389.9 | 79.8 → 78.8 | 1.066 | 1,219.3 |
| 4 × 31 | 20,000 | 23,376.7 | 24,089.1 | 80.1 → 76.2 | 1.095 | 1,222.7 |

At 20,000, the trial won three default pairs and four tuned pairs. Across the two blocks it won seven and eight of ten respectively. Both medians in this repeat meet the issue throughput and spread requirements. The default misses the tighter 1.15× spread objective. Neither meets 28,000 jobs/s or 70 µs/job. At the measured tuned cost two fully busy cores yield roughly 26,247 jobs/s. To reach 28,000 at the measured utilization requires about 65.6 µs/job.

Only the Relaxed handoff changed. Default FIFO moved from 23,503 to 22,784 and tuned FIFO from 28,694 to 28,109 at 20,000. Cold FIFO moved from 18,354 to 18,082. Strict4 moved from 4,670 to 4,667 at the same 184.4 µs/job, over the issue limit of 180. The unmodified embedded 2,048 control also varied by −7.0% between arms. The scope experiment does not qualify FIFO or workflows.

Use `7a6878dc` plus the `c7351657` driver order correction. Alternate the original and scope trial for five rounds. Reverse the hosted and 4 × 31 order and the strict4 and cold order on even rounds. Test each mode at both depths. Run both workflow controls on clean databases without the dispatch trial SQL. All 120 dispatch and 40 workflow cells passed the outcome and residual checks. The 8 KiB fdatasync probe moved from 25 to 24 µs. The archive SHA-256 is `d8269c8a71859f7a73bf6a011dbec49ce46f2200eb23fade2ef2bd01ffa9d354`. From 10:00:59 to 10:17:03 UTC the VM added 0.268 hours, about $0.12 estimated compute.

On the Lane A handoff, 41 Server, 658 Durable and 52 Architecture tests passed with the allocator PostgreSQL connection configured. Durable skipped 52 environment-specific tests. Both dedicated crash checks passed separately. The new savepoint test keeps the old lease valid while changing only the generation. The handoff rejects the completion and issues no replacement. Rolling back to the savepoint allows the identical call to complete and replace one lease.
