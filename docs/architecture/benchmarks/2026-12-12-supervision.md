# Cost of finding expired workflow leases

Two changes to `ReadSupervisionCandidatesAsync` failed to reduce the amount of retained history read on each poll. Neither qualifies for a product commit. In both experiments the number of shared-buffer hits across the 20,000-run embedded database stayed near 366,000. A separate instrumented run explains why.

| Experiment | Completed embedded/s at 2,048 | Completed embedded/s at 20,000 | Supervision SQL ms at 20,000 | Buffer hits at 20,000 |
|---|---:|---:|---:|---:|
| [Control on fc7ca024](2026-12-12-supervision-lookup.csv) | 1,747.5 | 1,880.1 | 1,222 | 366,686 |
| Force lateral boundaries | 1,660.5 | 1,937.4 | 1,277 | 365,107 |
| [Control on 7a6878dc](2026-12-12-supervision-live.csv) | 1,633.6 | 1,812.0 | 1,247 | 366,046 |
| Order by descending work ID and limit to active count | 1,644.6 | 1,818.8 | 1,156 | 365,997 |

## Why both trials still read history

The first trial added an optimization barrier inside the two lateral lookups. Under the highest observed buffer count, both the control and trial examined 20,064 retained rows in a bitmap heap scan on `intent` and returned zero candidates. Both `open_work` and `shard_held_work` were empty. The scan came from the unsharded fast-carrier branch for an active tenant.

The next trial asked for the live fast carriers in descending work ID order, limited by the tenant's active count in the same snapshot. It applied time eligibility afterward and retained the final ascending work ID order. At the highest observed buffer count the planner used a sequential scan and sorted 30 live rows after filtering 20,027 others. The limit reduced the output only. A slot takes a place in the counter without adding a carrier, so the count is an upper bound on the number of live carriers. Any early stop has to account for every possible older lease.

## Protocol and costs

Use the [same host and controls](2026-12-11-post-sync-controls.md#reproduction) with the build pair given in each table section. Use control first in odd rounds and reverse in even rounds. Both trials used all three drivers, five rounds, a fresh cluster for each driver and the explicit mode order fix in the 7a6878dc pair. All 160 timed samples passed the dispatch or workflow census. Separately, preload `auto_explain` alongside `pg_stat_statements` in the embedded cluster, enable analysis, buffers and WAL, disable per-node timing, log JSON at 2 ms and inspect the plan with the most shared hits among logged supervision statements. The timing table uses ordinary runs without plan logging.

| December 12 UTC | VM hours | Estimated compute | 8 KiB fdatasync | Timed archive SHA-256 | Plan archive SHA-256 |
|---|---:|---:|---|---|---|
| 09:00:13–09:13:32 | 0.222 | $0.10 | 24 → 23 µs | `9d592fe960a09de7a7a13733814f7bbb1ebf9106cb382f36207b3942d4865ea0` | `ca1a7c84321adfd53ac102678c9cefb8b92f2d13151395dce35ccd73602b050a` |
| 09:13:32–09:27:01 | 0.225 | $0.10 | 23 → 24 µs | `54ea3c1aede04792d28e71cc37f08bd30a99ecec1f4e679eb874172496476816` | `5ecedf7668631d5014d336c202d185b67bf79bf017238fa67515f22fdf971bdc` |
