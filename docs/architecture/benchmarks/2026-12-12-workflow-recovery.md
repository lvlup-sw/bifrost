# Workflow recovery with the revised direct pump and server reads

One of four workflow cells reached at least 97% of its pre-sync rate in [five matched Azure rounds](2026-12-12-workflow-recovery.csv). The two-depth recovery requirement stays open for both transports. At 20,000 runs the embedded arm needs 1,857.1 workflows/s to recover, another 32.3 workflows/s. HTTP/2 needs 2,655.8, another 217.4. Neither transport meets the independent objectives of 4,000 embedded and 3,333 HTTP/2 completed workflows/s.

The combined column measures a temporary overlay of the three Lane B commits through `893da7ad` on `446f8cfe`. It predates the [renewal fix](2026-12-12-renewal-contention.md) in `219bae94`. Treat these as diagnostic results. Release figures must come from phase 7.

| Cell | Depth | Pre-sync/s | 0039/s | Combined/s | vs pre-sync | Combined range/s | Spread | Store µs/unit | Worker µs/unit | WAL B/unit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| HTTP/2 workflows | 2,048 | 1,658.5 | 1,118.7 | 1,430.7 | -13.7% | 1,369.0–1,571.1 | 1.1476× | 322.3 | 1,258.1 | 4,957.3 |
| HTTP/2 workflows | 20,000 | 2,737.9 | 1,958.9 | 2,438.4 | -10.9% | 2,129.6–2,712.2 | 1.2736× | 259.4 | 713.0 | 4,966.8 |
| Embedded workflows | 2,048 | 1,662.5 | 1,116.1 | 1,712.7 | +3.0% | 1,591.4–1,817.5 | 1.1421× | 752.5 | 892.3 | 10,508.5 |
| Embedded workflows | 20,000 | 1,914.5 | 1,310.3 | 1,824.8 | -4.7% | 1,711.4–1,900.5 | 1.1105× | 870.4 | 659.5 | 10,575.1 |
| FIFO jobs, default | 20,000 | 17,158.3 | 20,479.1 | 21,160.5 | +23.3% | 18,762.0–21,963.6 | 1.1706× | 35.1 | 35.0 | 638.5 |
| Relaxed jobs, default | 20,000 | 19,894.8 | 18,711.4 | 19,672.9 | -1.1% | 16,492.0–20,402.0 | 1.2371× | 88.5 | 18.7 | 1,226.8 |
| FIFO jobs, 4 × 31 | 20,000 | 24,599.9 | 28,120.2 | 29,629.3 | +20.4% | 26,243.2–30,180.7 | 1.15004× | 31.0 | 7.7 | 638.8 |
| Relaxed jobs, 4 × 31 | 20,000 | 22,196.5 | 23,294.8 | 23,466.0 | +5.7% | 21,349.6–24,930.6 | 1.1677× | 80.3 | 6.9 | 1,234.9 |

The unconfigured dispatcher misses both issue medians. Both tuned medians clear the issue thresholds and miss the optimization goals. Use unrounded ratios for the 1.15× objective. The tuned FIFO maximum exceeds 1.15 times its minimum by 1.02 jobs/s. Relaxed meets its WAL objective and exceeds the CPU budget. The CPU columns are measured CPU time divided by completed units.

## Remaining costs at 20,000 workflows

For embedded, median fused completion SQL execution time decreased from 11.51 seconds on 0039 to 6.05 on the overlay. The pre-sync median was 6.11. Median ordinary grant calls fell from 658 to zero. Supervision decreased from 1,027 calls and 4.44 seconds to 276 calls and 1.26 seconds. The pre-sync control used 229 calls and 0.83 seconds. Direct admission took 3.62 seconds against 3.27 pre-sync. SQL times can overlap and include waits.

The HTTP/2 arm reduced separate deployment reads from 20,000 to 2,017. The server checks effect permits in its fenced workflow transitions. It still issued 3,709 advance and 3,950 handoff statements against 3,069 and 3,067 pre-sync. The 20,000-run arm meets the WAL objective at 4,966.8 bytes/run. Embedded still writes more than twice the 5,000-byte objective.

At constant cost, two store CPUs at 870.4 µs per embedded workflow imply about 2,298 workflows/s. Two worker CPUs at 713 µs per HTTP/2 workflow imply about 2,805 workflows/s. Even with perfect utilization, reaching the targets requires reductions to 500 µs of embedded store time and about 600 µs of HTTP/2 worker time per run. These estimates identify work to remove. They do not establish an architectural limit.

## Reproduction

Use the [Lane A topology](2026-12-11-post-sync-controls.md#reproduction), 16 MiB segments and WAL compression off. Run PRE39 (`713e688c`), A39 (`446f8cfe`), then AB39 (overlay) in odd rounds and reverse that order in even rounds. Use the A39 drivers, including the optional post-timing embedded trace hook on PRE39 and AB39, with tracing disabled. On PRE39 omit the check for the absent shard recovery table and the two unavailable server options described in the control protocol.

All 60 dispatch samples verified the number of successful intents including 200 warm-ups and no outstanding leases, reservations or active counters. All 60 workflow samples reported the requested terminal count and passed the independent census, including 64 warm-ups and zero residuals. The old server and current server both used their ordinary HTTP/2 workflow drivers. The 8 KiB single-write fdatasync measurement moved from 24 to 25 µs.

The overlay patch SHA-256 is `b559d771bcd3ff55f6ddff2300e3e299ff3b5cb599a545c12e7fe48285843c47`. The local evidence archive SHA-256 is `1c357a5ea5198f7be65ea446c1007f25114503654be2008f736aeef32a793d28`. The block ran from 07:26:48 to approximately 07:43:36 UTC on December 12, adding 0.28 hours or $0.13 estimated compute on the same Lane A VM.
