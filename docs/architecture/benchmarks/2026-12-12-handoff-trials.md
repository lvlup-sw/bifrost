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
