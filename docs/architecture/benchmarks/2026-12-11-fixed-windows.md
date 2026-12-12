# Hosted dispatch on stock 16 MiB WAL segments

Keep the fixed public settings. In these five [alternating Azure rounds](2026-12-11-fixed-paired.csv), the revised default failed both throughput gates. Four workers and 31 prefetched leases each cleared the numerical dispatch thresholds, but FIFO still had two slower rounds. Repeat before promotion. The larger window applies only to short handlers with enough capacity.

These are dispatch jobs/s. The [workflow screen](2026-12-11-workflow-screen.md) separately times successful three-step workflows, including admission. Neither rate substitutes for the other.

| 20,000 jobs | PR FIFO | Revised FIFO | Min | Spread | PR Relaxed | Revised Relaxed | Spread |
|---|---:|---:|---:|---:|---:|---:|---:|
| Default | 17,967 | 21,515 | 15,776 | 1.39× | 15,774 | 17,613 | 1.61× |
| DI default | 19,201 | 20,322 | 14,660 | 1.54× | 16,181 | 19,277 | 1.04× |
| 2 × 31 | 14,713 | 22,435 | 17,249 | 1.34× | 16,288 | 18,514 | 1.56× |
| 4 × 15 | 18,935 | 22,636 | 22,332 | 1.05× | 12,271 | 16,862 | 1.72× |
| 2 × 63 | 21,432 | 26,048 | 16,014 | 1.68× | 16,256 | 22,138 | 1.20× |
| 4 × 31 | 19,179 | 26,616 | 18,220 | 1.49× | 16,408 | 23,033 | 1.04× |

The direct, DI and explicit 2 × 31 paths all reached 64 outstanding leases. Both 128-window configurations reached 128. Configuration order was fixed inside a block, so variation between otherwise equivalent settings may reflect storage state. At 2,048 jobs the 4 × 31 configuration reached 26,612 FIFO and 20,667 Relaxed. Strict4 reached 5,288 at 2,048 and 3,593 at 20,000. Its store CPU increased from 160.8 to 171.8 µs/job and the slowest deep round reached only 2,465 jobs/s.

## Cost at the 128-lease reference

FIFO used 35.0 µs of store CPU/job. One busy owner at that cost implies roughly 28,571 jobs/s. The observed median was 93% of this estimate. The commit rate of 0.0083/job corresponds to 120 jobs/commit, close to a full batch of 128. Relaxed used 81.5 µs/job. Two fully occupied cores imply 24,540 jobs/s, with 94% observed. Its 0.0175 commits/job correspond to 57 jobs/commit against 64 per shard. These estimates assume constant CPU cost. They do not include an independent allowance for disk waits.

Relaxed still wrote 1,600.5 WAL bytes/job against the 1,250 stretch goal. Even with ideal utilization, 28,000 jobs/s needs at most 71.4 µs/job on two cores. At observed utilization, it needs about 67.0 µs. FIFO would need about 31.1 µs/job to reach 30,000 at its observed utilization.

## Reproduction

Use the [screen host and revisions](2026-12-11-workflow-screen.md#reproduction) with a fresh PostgreSQL cluster for each build and block. Run PR first on odd rounds. Reverse on even rounds. Use one repeat per invocation and a fresh database per cell. The first BifrostBench block takes modes `hosted,hostedDI,hosted2x31,hosted4x15,hosted2x63,hosted128`, policies `Fifo,Relaxed` and depths `2048,20000`. The second takes modes `strict4,cold`, policy `Fifo` and the same depths. Per-round rates come from the unrounded timer in the harness, printed to one decimal. The archived block SHA-256 is `09dffb43482ae1f7ef633a9b4394712637ea5001d152b7dc228d26a0f0cefef9`.

## Safety and cost checks

The two-connection [wake test](../../../tests/Bifrost.Durable.Tests/PostgresAllocatorTests.WarmDispatch.cs) probed the same intent with `FOR UPDATE NOWAIT` before the handler returned. Inline execution still held the row lock. Commit-first execution exposed the lease and released the claim lock. The FIFO time budget runs **between** handler calls. A synchronous callback can block before it returns its first ValueTask, even when its signature permits asynchronous work. Neither cancellation nor transferring a pending ValueTask can bound that interval. This rules out extending the contract to Relaxed. The rolled-back lease and effect visibility risks apply even when a normal completion is fast.

At 20,000 Relaxed jobs, 311 handoff statements wrote 31,917,269 WAL bytes. Nested insert and delete operations on the shard recovery table accounted for 5,230,891 and 1,080,000 bytes respectively, about 316 bytes/job combined. The recovery table serves supervision, demand and inspection. Deleting its maintenance would break those readers and would still save less than the gap to the 1,250-byte goal. Nested byte totals are included in parent statements. The instrumented raw counter column double counts that work and is excluded from qualification.

In a separate pool of 256, a 192-lease window reached 24,875 Relaxed jobs/s and 76.7 µs/job in one diagnostic run. At 256 it reached 18,645 and 76.2 µs/job. FIFO peak occupancy stayed at 128 even with larger targets. These cases cannot qualify the 128-capacity pool.

## Rollback and compatibility

The upgrade test queues nine FIFO jobs at migration 34 and 17 Relaxed jobs at 35, commits migration 36 and drains each pool. The previous dispatcher at PR head and the candidate each passed the four warmed drain cases against the upgraded store. To isolate the older worker, its test fixture skipped the startup migration call after a current operator had installed 36. Running the old initializer itself failed with an unrecognized allocator schema shape. A previous process that initializes its own schema **cannot restart unchanged** on 36.

Do not expand a rollout until the startup path is compatible. Use a schema-aware build for rollback and keep migration 36 installed. Stop new claims, drain committed work or let recovery reclaim expired leases, and check the receipts and per-tenant progress before resuming. Do not erase migration history or suppress the schema check in production.

The allocator suite passed 135 cases including the upgrade. Its one skipped crash case passed under the [dedicated crash driver](../../../scripts/benchmarks/verify-postgresql-grant-recovery.sh). A prior run of the direct-claim test saw zero immediately reserved slots after warm-up, then passed five isolated runs. Listener startup pulses all pools. An empty poll can reserve slots before a direct admission. The test now consumes that initial pulse before admitting its warm-up job and still requires two direct claims, two pending jobs and five completions.

## Combined allocator follow-up

The [sync batch](528-sync-gate.csv) compared the earlier kernel with the combined build at `1f525fe0`. It predates the recovery query correction and migration 0038. Use the [campaign results](528-campaign.csv) for that comparison only.

On 0037 the 512-job FIFO completion test passed alone but only 122 of 512 updates (23.8%) stayed on the same heap page with an older snapshot open. A separate repeatable-read transaction now observes all 512 pending rows before grant and again after completion. This prevents PostgreSQL from reclaiming the pending versions while the test is running.

Migration 0038 restores the 28% fillfactor from 0032 for newly filled intent pages. The pinned-reader test now clears its 90% heap-only update requirement. Existing pages are not rewritten. Reserving space for updates can increase the number of heap pages per pending batch. Measure that trade-off on the combined stack before promotion.

For inline batches that move directly from pending to terminal success, neither version occupies a pool place. The existing guard now returns before the join that compares old and new counts. The kernel guard still runs first. Check both workflow transports, FIFO and Relaxed in the next paired Azure batch. No throughput gain is assumed for 0038.
