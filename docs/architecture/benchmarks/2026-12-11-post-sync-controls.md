# PostgreSQL controls after allocator migration 0038

Both workflow transports still missed the [3% recovery gate](../../plans/2026-12-11-issue-528-gate-campaign.md) after the supervision repair and migration 0038. The combined build cleared the issue's two dispatch median thresholds only with explicit tuning. Keep the public settings unchanged. These [five paired rounds](2026-12-11-post-sync-controls.csv) are diagnostic. Phase 7 still requires the stabilized combined build.

| Cell | Depth | Pre-sync median/s | Combined median/s | Change | Combined range/s | Spread | Store CPU µs/unit | WAL B/unit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Embedded workflows | 2,048 | 1,632.1 | 1,229.8 | −24.6% | 1,193.2–1,370.7 | 1.149× | 1,101.6 | 11,424.3 |
| Embedded workflows | 20,000 | 1,877.0 | 1,343.6 | −28.4% | 1,279.2–1,403.3 | 1.097× | 1,303.8 | 11,057.2 |
| HTTP/2 workflows | 2,048 | 1,710.2 | 1,119.5 | −34.5% | 1,042.6–1,164.0 | 1.116× | 657.5 | 4,974.5 |
| HTTP/2 workflows | 20,000 | 2,849.5 | 1,949.9 | −31.6% | 1,847.2–2,008.3 | 1.087× | 542.1 | 4,970.6 |
| FIFO jobs, default | 20,000 | 16,783.1 | 20,630.0 | +22.9% | 19,814.6–21,638.8 | 1.092× | 36.8 | 637.9 |
| Relaxed jobs, default | 20,000 | 19,806.5 | 19,153.7 | −3.3% | 18,112.7–19,841.1 | 1.095× | 93.1 | 1,272.7 |
| FIFO jobs, 4 × 31 | 20,000 | 24,490.1 | 29,863.5 | +21.9% | 26,425.5–29,912.3 | 1.132× | 30.8 | 639.1 |
| Relaxed jobs, 4 × 31 | 20,000 | 21,679.2 | 23,511.2 | +8.5% | 23,143.9–24,377.8 | 1.053× | 80.3 | 1,272.6 |

Each workflow rate counts terminal successes from admission through completion of all three steps. All 40 workflow samples matched the submitted depth. The untimed checks counted another 64 warm-ups in each fresh database, with zero failed carriers, pending work, open work, held workflow slots or active pool and tenant counts. Each dispatch sample reconciled the dispatcher count with the durable outcome count. The stricter dispatch checks for individual successes and residual counts were added after this block.

## Where the time went

At 20,000 runs in round one, embedded supervision read candidates 222 times before the sync and 1,026 times afterward. The corresponding SQL execution times were 0.79 and 4.15 seconds. The combined run also issued 652 extra grant calls. Pending-work checks rose from 3,547 to 11,677. HTTP/2 issued 60,000 effect checks and 20,000 deployment reads. The pre-sync run had neither. These numbers include waits and can overlap. Preserve the checks while testing ways to reduce the number of separate calls.

FIFO used 30.8 µs of store CPU per job at 128 leases. One continuously busy owner at that cost could serve about 32,468 jobs/s. Relaxed used 80.3 µs per job. Two fully busy store cores at that cost imply 24,907 jobs/s. Its 0.0174 commits per job represent about 57 jobs per commit against a limit of 64 per shard. Reaching 28,000 jobs/s at the observed utilization requires about 67.4 µs per job. These estimates assume fixed costs. Lower costs would raise the ceilings.

A separate instrumented 20,000-job Relaxed drain attributed 960,000 bytes to 20,000 speculative insert confirmations on the shard recovery table. Trace runs include admission and nested statements. Use individual WAL records for attribution and top-level statement deltas from uninstrumented runs for the table above.

## Reproduction

Use the [plan configuration](../../plans/2026-12-11-postgres-dispatch-optimization.md) on West US 2 Standard_D8ads_v6, AMD EPYC 9V74, local ext4 NVMe, .NET 10.0.11 Release, PostgreSQL 16.16 with 16 MiB segments and WAL compression off. Pin the store to 0,2 and workers to 4,6 with two logical processors visible to .NET. The single-write 8 KiB fdatasync probes on the data disk took 25 µs before and 23 µs after the block. They used one and three seconds per method respectively. Exclude the initial OS disk check. This host and compression setting differ from the [T1 sync batch](528-sync-gate.csv).

Build the three drivers from `610c0d7f` against `713e688c` (base) and `610c0d7f` (stack). Omit the two unsupported server settings `UseInsecureDevelopmentDefaults` and `RequireCommittedLease` on the base only. Alternate base first on odd rounds and stack first on even rounds. Give each build a fresh cluster for each of three consecutive blocks and a fresh database per cell.

1. Run BifrostBench with modes `hosted,hosted128`, policies `Fifo,Relaxed` and depth `20000`.
2. Run BifrostWorkflowBench at `2048,20000`.
3. Run BifrostServerBench in `workflow` mode at `2048,20000`.

The SHA-256 of the checksummed control archive is `6e18cede7724b5029e9ad6a00e6439a52199a2ae7b8f8aaeea8b57e213f85752`. The separate profile archive has SHA-256 `b4437b433ea2242f0be12918a3fcdb0e649e28a1c785ac3ae911a70e80451b2e`.

The Lane A resource group started at 06:27:25 UTC on December 12. Use 06:44:00 UTC, the start of the following experiment, as an upper bound for this block including setup. That is 0.277 hours or about $0.13 compute at the $0.452/hour planning rate. This time is part of the same VM session as the following migration experiment. Charge it once.
