# PostgreSQL dispatch and workflow optimization plan

Optimize two primary measures, **single-job dispatch in jobs/s** and **durably completed three-step workflows/s**. Meet the bounds in [issue 525](https://github.com/lvlup-sw/bifrost/issues/525) while preserving ordering, recovery, fairness and durable acknowledgements. Qualify [PR 541](https://github.com/lvlup-sw/bifrost/pull/541) separately from the follow-up optimizations. Use the [Azure measurements](../architecture/benchmarks/2026-12-11-dispatch-bounds.md), [performance model](../architecture/benchmarks/theoretical-performance-bounds.md) and [benchmark protocol](../../verification/benchmarks/postgres-dispatch/README.md) as inputs.

## Decision and scope

Keep the current public defaults during calibration. For short handlers, four workers with 31 prefetched leases each and a pool of 128 is the measured reference. Two workers with 63 prefetched leases each is the first alternative to test. A larger window can leave slow work waiting on a lease and can starve another dispatcher.

| Phase | Priority and dependency | Deliverable and decision |
|---|---|---|
| 1. Hosted defaults | P0, start with baseline | Controlled worker and window comparison, bounded candidate, fixed fallback |
| 2. WAL and latency | P0, start alongside 1 | Cold and sustained results, deployment guidance, unresolved tail causes |
| 3. Relaxed SQL | P1, profile alongside 1 and 2 | Independently measured SQL changes and combined PR qualification |
| 4. Relaxed inline success | P1, after 1 and 3 | Guarded prototype with recovery proof or a documented rejection |
| 5. FIFO cost | P2, after the phase 1 controls exist | Single-owner CPU reductions, then evaluate pipelining |
| 6. Workflow execution | P0 measurement alongside 1, P1 optimization | Verified completed workflows/s for embedded and HTTP/2, shared durable transitions |
| 7. Full comparison | After selected changes stabilize | Five-round six-engine evidence, refreshed site data and release decision |

Complete phases 1–3 before the PR merge decision. Retest their combined candidate on the same host. Include both workflow arms in the baseline and PR regression check. A dispatch improvement cannot offset a workflow regression. Apply the absolute workflow targets to phase 6 and final qualification. Keep phases 4–6 separately reviewable so that a speculative optimization cannot block a verified fix. Run phase 7 on the resulting release candidate. Parallel development can share the harness, but timed measurements must have exclusive use of the VM.

For implementation, identify the approved design, base revision and scope for each change. Prepare the corresponding Remit capsule with `remit prepare`, read its requirements with `remit capsule` and submit the verification evidence with `remit settle`. Keep workflow state in Remit. This plan proposes experiments and acceptance criteria and grants no design or API approval.

## Coordinate the two layers

Lane A (`codex/541-dispatch-bounds`) owns phases 1–5 and 7, the dispatcher, allocator
except `PostgresAllocator.FusedWorkflow.cs`, BifrostBench and compare.py. Freeze at 0036
while Lane B (`claude/workflow-group-commit-fusion-a7c947`) rebases and rebuilds the
pool counter changes as 0037 on the new function bodies. Verify the Server, Durable and
architecture suites with `BIFROST_ALLOCATION_TEST_CONN` and repeat the workflow controls
before registering B above A with gh stack. Include the duplicate-first-step fix in the
base only after it is committed and the user agrees.

From 0038 onward A writes allocator migrations, runs Server before each allocator commit
and alerts B to rebase. Agree on any `workflow_pending` change first. Count open carriers
plus slots in `pool.active_count`, enforce the cap and block sharding with live kernel leases.
Each lane updates only its own store digest. Update the changelog when a layer merges.

## Starting point and targets

Freeze three inputs before testing. Use the historical PR snapshot `f38aacb811b25575276444a849bf800acf891775`, a content-addressed snapshot of the revised tree including migration 36 and the harness, and the candidate under test. Record each source revision or patch digest and the harness digest. Build the same measurement code against each compatible library. Keep the historical release comparison separate.

The [five-round drain data](../architecture/benchmarks/2026-12-11-dispatch-bifrost.csv) put revised FIFO and Relaxed at 19,950 and 18,568 jobs/s with 64 leases. With 128 leases they reached 25,608 and 22,022 jobs/s, up 19.0% and 30.5% over the PR at that window. These hosted runs used 256 MiB WAL segments. Repeat the comparison on stock 16 MiB segments before selecting defaults.

| Workload | Issue 525 acceptance criteria | Proposed optimization objective |
|---|---|---|
| Hosted FIFO, 20,000 jobs | Median ≥23,500 jobs/s, minimum ≥16,000, spread ≤1.55×, no bimodal split | ≥30,000 jobs/s, ≤32 µs store CPU/job, spread ≤1.15× |
| Hosted Relaxed, 20,000 jobs | Median ≥20,000 jobs/s, spread ≤1.45× | ≥28,000 jobs/s, ≤70 µs store CPU/job, stretch 65 µs, ≤1,250 WAL bytes/job, spread ≤1.15× |
| Embedded three-step workflow, 2,048 and 20,000 runs | Median >2,500 completed workflows/s and faster than matched HTTP/2 | ≥4,000 completed workflows/s |
| HTTP/2 three-step workflow, 2,048 and 20,000 runs | Median >2,500 completed workflows/s, spread ≤1.6× | ≥3,333 completed workflows/s |
| Workflow WAL, each transport | <7,500 bytes/completed workflow | ≤5,000 bytes/completed workflow |
| FIFO strict4, 20,000 jobs | ≥3,400 jobs/s, ≤180 µs store CPU/job, compare with 2,048 jobs | ≥5,500 jobs/s, ≤155 µs store CPU/job |
| Paced Relaxed, 1,000 and 4,000/s | Each rate p50 ≤12 ms, p99 ≤25 ms, zero saturated rounds out of five | At 4,000/s p99 ≤12 ms with recycled WAL and ≤25 ms fresh |
| HTTP/2 server, 1,000/s | p50 ≤8 ms, p99 ≤22 ms, zero saturated rounds out of five, preserve 100 and 4,000/s | Retain the existing dwell policy unless profiling shows a better one |
| In-memory ledger | <200 allocated bytes/append | Preserve append latency below 50 µs and existing hash semantics |

Score the unconfigured hosted dispatcher and the explicit 128-lease reference separately. Report both cold and recycled WAL results. A passing tuned cell cannot close a failed default gate. The additional objectives guide further investment and are not PR merge requirements.

Use the [workflow measurement contract](../architecture/benchmarks/PERFORMANCE.md#postgresql-dispatch-and-completed-workflows) for each transport and depth independently. The [historical embedded rate](../architecture/benchmarks/postgres-dispatch-2026-12-10-phase1-summary.csv) of 1,004.0 runs/s used step outcomes as a proxy. The [HTTP/2 reference](../architecture/benchmarks/postgres-dispatch-2026-12-10-g3-summary.csv) was 1,590.2 successful runs/s at 2,048 runs. Remeasure both with the same completion checks. On two store CPUs, 4,000 and 3,333 workflows/s allow at most about 0.500 and 0.600 ms of store CPU per run respectively. Budget below those limits to leave headroom.

At 128 leases, FIFO measured 0.0083 commits/job against a floor of 1/128. Two active Relaxed shards measured 0.0175 against 1/64. Strict4 measured 0.2539 against 1/4. At current costs a single busy FIFO lane gives roughly 1,000 / 0.0362 ≈ 27,600 jobs/s and two fully used Relaxed cores give 2,000 / 0.0852 ≈ 23,500 jobs/s. These are CPU estimates assuming the measured cost stays constant. Recompute them for each candidate with actual active shards, batch fill and CPU consumption. Further gains at a fixed window require less work per job or better overlap.

## Measurement protocol for every phase

1. Provision an isolated, tagged, disposable resource group in the Azure **Visual Studio Enterprise Subscription**. Verify the subscription ID first. Record owner, teardown deadline and cost limit. Run benchmarks, profiling, storage calibration and soaks only there. Each lane uses its own VM and deletes it after the session. Log VM hours and estimated cost with results. Track the shared $90 cap including prior use and get approval before exceeding it. Leave the local workstation and its desktop services alone.
2. Match West US 2, Standard_D8ads_v6, Ubuntu 24.04, EPYC 9V74, local NVMe with ext4, PostgreSQL 16.16 in Docker with 4 GiB RAM and 1 GiB shared buffers, and .NET 10.0.11 Release with `DOTNET_PROCESSOR_COUNT=2`. Verify physical core IDs before pinning store CPUs 0,2 and worker CPUs 4,6. Record any substitutions and rerun the controls on that host. Record 8 KiB `pg_test_fsync` calibration and storage settings.
3. Keep `fsync`, `synchronous_commit` and `full_page_writes` on. Disable asynchronous grant commit. Use fresh databases per cell and isolated clusters per storage condition and build block. Pair controls and candidates on the same VM. Alternate their order over five rounds, preserving the specified order inside each WAL experiment. Separate instrumented runs from timed runs.
4. Retain the command, configuration, image versions, topology, raw CSV, per-job latency, database counter deltas and failure logs for every round. Report median, minimum, maximum, max/min spread and individual rates. Include handler entry and durable completion p50, p90, p99 and p99.9, worst round p99 and saturation counts. Count saturated runs as failures. Reproduce any apparent split or noisy improvement in a second paired block before promotion.
5. Collect store CPU, statements, commits, WAL bytes, full-page images, flush times, checkpoints, queue age, lease age, expiry, retries, batch sizes, active shards and allocations. Verify admitted, completed, outstanding and recovered counts reconcile. Export results and verify checksums before deleting the dedicated group. Confirm its removal and check for leftover disks and addresses even after a failed run.

Every A/B batch includes hosted FIFO and Relaxed at 20,000 jobs and both embedded
and HTTP/2 workflow arms. Preserve the kernel design’s CPU placement for its own
controls. Record pinning and compare only matched runs. Only phase 7 on the combined
stack supplies final figures.

## 1. Calibrate the hosted dispatcher

Extend [BifrostBench](../../verification/benchmarks/postgres-dispatch/BifrostBench/Program.cs) and [compare.py](../../verification/benchmarks/postgres-dispatch/compare.py) first. Exercise continuous hosted dispatch, including construction without options and through dependency injection. The existing `window64` drain mode uses a different execution path. Record configured workers, prefetch, pool capacity, effective target and observed outstanding leases separately.

| Workers | Prefetch per worker | Window at pool capacity 128 | Purpose |
|---:|---:|---:|---|
| 2 | 31 | 64 | Fixed control plus a separate unconfigured run |
| 4 | 15 | 64 | Isolate worker count at 64 |
| 2 | 63 | 128 | Isolate window size at two workers |
| 4 | 31 | 128 | Reproduce the measured hosted128 arm |

Use the [reproduction commands](../architecture/benchmarks/2026-12-11-dispatch-bounds.md#reproduction) for the existing controls. Add named hosted modes for the other arms and expose the same worker and prefetch choices in paced mode. Run FIFO and Relaxed at 2,048 and 20,000 jobs, then paced 100, 1,000 and 4,000/s including KeyedRelaxed. Compare one factor at a time. Use a separate diagnostic pool allowing at least 256 leases to explore windows from 128 to 256 with batch limits held at 128. Exclude that sweep from the 128-lease acceptance results.

In [PostgresWorkDispatcher](../../src/Bifrost.Durable/Allocation/PostgresWorkDispatcher.cs) and its registration code, separate the target for outstanding leases from execution concurrency. Preserve the fixed formula `min(pool capacity, workers × (1 + prefetch))` for explicit settings. Keep worker count clamped to 1–16 by processor count, grant and completion limits at 128, the two-session cap, low-depth collapse and the 2 ms flush bound during the window experiments.

- Prototype an opt-in controller starting at the current safe window. Increase toward 128 only after consecutive observations of fast handlers, a persistent backlog and full batches. Use recent service time and queue age to estimate whether buffered work can start well before lease expiry. Shrink on slow or mixed work, low utilization or lease pressure by withholding new grants. Never revoke a live lease. Use separate growth and shrink thresholds, a cooldown and an idle reset.
- Test fixed versus adaptive windows first. Then test earlier completion flushes under slot pressure or low depth with the window held fixed. Measure additional commits and delay to durable acknowledgement. Calibrate thresholds from the sweep, then validate on held-out burst, idle and mixed traces.
- Test zero prefetch, explicit values equal to defaults, small pools, cancellation, competing dispatchers, tenant limits, hot keys, slow asynchronous handlers and abrupt speed changes. Assert bounded outstanding work, convergence without oscillation, no starvation, no new expiry and no worker-count overshoot. Verify direct and DI options agree. Require deliberate API review and baseline updates for any new public switch.
- Choose the simplest candidate that passes the gates and preserves the slow-handler and fairness controls. If none qualifies, retain fixed settings, document the measured short-handler configuration and leave the default gap open.

## 2. Bound WAL stalls and qualify sustained latency

The [paced evidence](../architecture/benchmarks/2026-12-11-dispatch-latency.csv) shows 4,000/s p99 of 34.80 ms on fresh 16 MiB segments and 10.09 ms with recycled segments, with a worst recycled round of 20.47 ms. Fresh 256 MiB appeared to give 10.68 ms alone but reached 488.58 ms after 1,000/s. Treat the order and storage state as experimental variables.

1. Cross fresh 16 MiB, recycled 16 MiB and diagnostic fresh 256 MiB with two sequences, 4,000/s alone and 1,000/s followed by 4,000/s. Use the same 20-second windows for screening. Run a separate fresh 1,000/s control. Capture segment creation, recycling, WAL write and sync latency, checkpoint timing, full-page images and handler-entry stalls on a common timeline.
2. On disposable clusters only, reproduce `--warm-wal` with 16 MiB segments, `min_wal_size=512MB`, 24 switches, a checkpoint and verification of the reserve. Report preparation time and disk cost separately. Estimate a reserve from measured WAL generation and checkpoint intervals, then vary it to find the smallest stable setting.
3. Run the chosen configuration at 4,000/s for at least 90 minutes and until three checkpoints and segment reuse are observed. Include a burst and a return to idle. Report interval tails, worst checkpoint interval, disk growth and backlog recovery. If the cold gate still fails, isolate allocation from sync and checkpoint costs and repeat after phase 3.
4. Publish an operator procedure with sizing, monitoring, disk limits and rollback to prior settings. The library must never reconfigure or prewarm a customer database. Keep stock 16 MiB as the reference and disclose any remaining cold miss.

## 3. Reduce Relaxed SQL CPU and writes

Profile plain grants and sustained handoffs separately in [PostgresAllocator.Batch.cs](../../src/Bifrost.Durable/Allocation/PostgresAllocator.Batch.cs) and the allocator migrations. Attribute the roughly 85.2 µs CPU and 1,603 WAL bytes per job to individual operations before editing SQL.

1. Use nested statement statistics, sampled `auto_explain` and representative `EXPLAIN (ANALYZE, BUFFERS, WAL)` runs on disposable data. Compare custom and generic plans, fresh and warmed backends, partial and full batches, single and multiple tenants, and a fixed ready set with increasing historical rows.
2. Rank generation and lease lookups, completion-to-grant transitions, recovery writes, shard counters, repeated CTEs, array expansion, UUID generation and low-yield probes. Remove one measured cost at a time. Preserve independent random lease tokens, receipt and recovery semantics, and conditional updates. Track rows fetched and written per accepted job.
3. Extend the generic-plan, plan-stability and low-depth allocator tests. Require work proportional to the selected batch on indexed Relaxed paths as history grows. Include stale generations, empty shards, mixed tenants, parked pumps and expansion under backlog. Preserve historical migrations. Test fresh install, 34 → 35 → 36 and any new additive upgrade, plus old and new workers against the upgraded schema.
4. Rerun phases 1 and 2 on the combined revision, including strict4 at both depths and crash recovery after completion publication. Reject changes that move cost into recovery, increase tail stalls or weaken accounting. Record the gate table for PR review.

## 4. Evaluate synchronous Relaxed completion

Proceed only if phase 3 still shows meaningful handoff cost. Prototype a path that can be disabled independently. Use the FIFO inline contract for eligible unkeyed pools. Exclude keyed, fairness-sensitive and unsupported transitions. Keep a shared worker permit and a bounded transaction lifetime. A handler may perform side effects before commit, so preserve the existing at-least-once contract.

Invoke each attempt once. If its result is incomplete, commit the lease promptly and transfer the same pending operation to the ordinary completion path. Never await arbitrary asynchronous work in the claim transaction. Handle slow synchronous returns, faults, cancellation, expiry and uncertain commit outcomes through the existing fences and recovery rules. If the transaction lifetime or safe transfer cannot be guaranteed, abandon this approach.

Compare inline enabled and disabled on fast, mixed and entirely asynchronous handlers. Inject crashes before commit, after commit, during transfer and before acknowledgement. Check generation fences, stale completion rejection, receipts, lease recovery, history, shard counters and eventual drain. Ship only with a repeatable improvement over phase 3 and equivalent failure behavior.

## 5. Reduce FIFO cost while preserving order

Profile the [ordered claim](../architecture/benchmarks/fifo-ordered-claim.md), strict handoff and inline completion. Count index probes, skipped rows, allocations and client preparation time. Preserve a single ordered owner and the pool lock. Bound scanning by accepted rows plus the skipped prefix and explicitly test long blocked prefixes.

First remove duplicate lookups, reuse locked tuple locations only within the locking statement, and reuse bounded client buffers. Next overlap preparation of the following request with the current database operation. Consider a second buffer only if traces show idle time and the next claim cannot overtake an earlier one. Keep one authoritative claim sequence. Discard pipelining if it needs competing claimers or changes visibility on rollback.

Verify locked, delayed, cancelled and ineligible heads, ties, rollback, concurrent callers, lease expiry and restart against the existing ordering oracle. Compare hosted, cold and strict4 at both depths, tracking the slowest round and CPU per job. Retain only independently beneficial changes.

## 6. Run embedded workflows on the shared kernel

Lane B owns issues #528, #533 and #534. Follow tasks T-02c–T-07 in
`docs/designs/2026-12-11-embedded-workflows-on-the-shared-kernel.md` on the upper layer.
That design governs the kernel, fused coordinator, workflow store and both workflow drivers.
Lane A measures the resulting stack in phase 7. Require independently verified terminal
successes for embedded and HTTP/2 at both depths. Keep the workflow and WAL gates above.

## 7. Refresh the comparison and release evidence

1. Add or verify symmetric G3 cases in the harness. Match HTTP/2 server eight-key capped fairness to `restate-keyed-rules` with identical key distribution and limits. Match `bifrost-server-workflow` at 20,000 runs to embedded, `restate-workflow` and `dbos-workflow`. Verify key concurrency, completion counts and durable stop conditions.
2. Run five interleaved rounds of the full matrix for the pinned v4.2.0 reference requested by issue 525 and again for the stabilized candidate with embedded and server Bifrost, Restate, DBOS, Warp, TickerQ and Hangfire. Include keyed paced latency and the workflow depths. Label every build, transport, policy, storage state and override. Keep unsupported cells explicit and saturated cells out of rankings.
3. Rebuild [migration-replay.json](../../benchmarks/src/data/migration-replay.json) with the [site-data generator](../../scripts/benchmarks/postgres-dispatch-site-data.py). Reconcile row counts, versions, units, medians and saturation against the raw files. Validate the site build and update the [performance report](../architecture/benchmarks/PERFORMANCE.md), bounds and reproduction instructions. Preserve historical datasets.
4. Lead the release report with dispatch jobs/s and completed workflows/s side by side. Give each transport and depth its own verdict. Missing terminal evidence leaves that result unqualified. Publish a decision table for each issue item with observed values, its control, applicable threshold, evidence link and residual gap. Distinguish verified defaults, explicit tuning and operator-managed storage. Record rejected experiments and their measured costs.

## Promotion and rollback

Before promotion, run the allocator, ledger, architecture, durable workflow and server recovery suites on the exact candidate, plus the [PostgreSQL crash driver](../../scripts/benchmarks/verify-postgresql-grant-recovery.sh). Recheck the final binary even when earlier revisions passed. Require clean install and upgrade, correct recovery, no lost acknowledgements, no fairness or ordering violations and no unexplained regression in a matched control. Investigate a noisy result with another paired block.

Roll out the chosen dispatcher to an opt-in pool first, then a representative mixed workload, then the default path only after all applicable gates pass. Monitor completed workflows/s, dispatch jobs/s, p99, saturation, lease age and expiry, retries, per-tenant progress, CPU and WAL per job. Stop expansion on a gate failure. Disable the new path, stop new claims, drain or recover outstanding leases and restore the fixed policy. Keep additive schema changes in place for compatible previous workers. Revert operator settings independently. If a change cannot roll back safely, resolve compatibility before rollout.
