# Concurrent lease renewal and embedded workflow completion

The last embedded control in the December 12 SQL screen failed on allocator 0039. At 07:26:38 UTC, PostgreSQL reported two deadlocks while locking rows in `bifrost_allocation.intent`. PID 150 was renewing a batch of direct step leases. Fused completions on PIDs 149 and 154 each waited for a transaction held by 150, which in turn waited for their transactions. PostgreSQL aborted both completion statements.

The workflow driver had completed the 2,048-run cell. Its next cell requested 20,000 workflows and never produced a qualified result. This invalidates the batch. It is a correctness failure even though the fault did not occur in the dispatch cells. The driver manifest records the ordinary A39 workflow binary. Only the separate dispatch databases installed trial SQL.

## Reproduction and fix

The [regression test](../../../tests/Bifrost.Durable.Tests/WorkflowCoordinatorTests.DirectStepExecution.cs) creates two active claims. One transaction holds the second intent while renewal attempts both. After PostgreSQL reports the wait, the holder tries to lock the first intent with `NOWAIT`. The old code returned SQLSTATE 55P03 in both the live and superseded cases. This reproduces the conflicting lock ownership without requiring PostgreSQL to choose a deadlock victim.

The [renewal statement](../../../src/Bifrost.Durable/Allocation/PostgresAllocator.Supervision.cs) checks the generation, invocation, work ID, lease token, expiry and outcome. It locks available rows without waiting, updates the same tuple versions and returns the input positions that were eligible but could not be renewed. The reader closes and the statement commits before any waits. Each retry acquires the generation and one matching intent in a separate transaction, then checks expiry against the database clock after the wait. A transient lock alone no longer determines whether to cancel a worker.

The test checks that the first lease is already extended and unlocked, a still-live second lease renews, and both a superseded token and a lease that expires during the wait are rejected. A separate generation test covers invalidation before renewal. No allocator migration or change to the completion lock order is required.

## Failed screen

At 128 leases, the isolated handoff experiments reduced buffer hits in the main completion and grant statement from 1,042,034 to 914,400 by reusing the scope and retaining the locking generation check. Carrying the unkeyed pending tuple location reduced this to 885,084, but execution time increased from 1,204 to 1,221 ms. Only a new complete paired batch can qualify either change. No trial SQL was shipped from this screen.

The local diagnostic archive has SHA-256 `b7df0c357fde8a8549cfa354a690607f3bc441c3dc633cbad58b29cf8c649747`. The failed screen archive, including the database log and driver manifest, has SHA-256 `906bebf76fa2537f75e7d62b398ae2195c58cf66bdaeb10ab4a143a621fe47f2`. The same Lane A VM ran from 07:20:30 to 07:26:48 UTC for these checks, adding 0.105 hours or about $0.05 compute at $0.452/hour.

The focused PostgreSQL suite passed all four renewal cases on `219bae94`. The full rerun passed 41 Server, 657 Durable and 52 Architecture tests. Durable skipped 52 tests. The matched recovery block that started at 07:26:48 UTC predates this fix.

## Isolating the renewal change

Keep the deadlock fix. Across [five alternating pairs](2026-12-12-renewal-pairs.csv) all four workflow medians changed by less than 1%. Neither version hit a deadlock in this block. The controlled lock test above is the evidence for the fix.

| Mode | Count | Before/s | After/s | Change | After min–max | Max/min | Store µs/unit | WAL bytes/unit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| FIFO default | 20,000 | 20,738 | 21,013 | +1.3% | 20,079–22,167 | 1.104 | 36.3 | 637 |
| FIFO 4 × 31 | 20,000 | 28,130 | 28,338 | +0.7% | 26,423–29,982 | 1.135 | 32.4 | 638 |
| Relaxed default | 20,000 | 18,956 | 19,352 | +2.1% | 18,579–20,239 | 1.089 | 92.6 | 1,222 |
| Relaxed 4 × 31 | 20,000 | 23,615 | 23,500 | −0.5% | 22,497–25,911 | 1.152 | 81.1 | 1,220 |
| Embedded | 2,048 | 1,646 | 1,645 | −0.1% | 1,543–1,746 | 1.131 | 750.3 | 10,507 |
| Embedded | 20,000 | 1,871 | 1,888 | +0.9% | 1,794–1,965 | 1.095 | 861.1 | 10,576 |
| HTTP/2 | 2,048 | 1,443 | 1,456 | +0.9% | 1,377–1,633 | 1.186 | 293.7 | 4,958 |
| HTTP/2 | 20,000 | 2,520 | 2,533 | +0.5% | 2,259–2,758 | 1.221 | 235.1 | 4,965 |

Units are dispatched jobs or durably completed three-step workflows. Both tuned dispatch arms cleared issue throughput thresholds. Both defaults missed. Tuned Relaxed narrowly missed the 1.15× spread objective. HTTP/2 cleared 2,500 only at 20,000 runs. Embedded missed the WAL gate at both depths. At 20,000 the embedded store took 861.1 µs/run and the HTTP/2 worker took 693.3 µs/run. With two CPUs each that leaves at most about 2,323 and 2,885 runs/s at those costs. Further gains require less CPU per completed run. This block has no pre-sync control and cannot certify recovery.

Run the [same Azure setup and AB39 overlay](2026-12-12-workflow-recovery.md), adding only the production renewal change from `219bae94` for ABrenew. The ABrenew product sources match `fc7ca024`. Keep the original drivers on both arms. Run AB39 first in odd rounds and ABrenew first in even rounds. All 40 dispatch samples passed the outcome, residual and capacity checks. All 40 workflow samples passed the independent terminal and residual checks, including 64 warm-ups. Single-write 8 KiB fdatasync was 24 µs before and 23 µs after.

The archive SHA-256 is `397e58a1eadfb764b6c287d2210baa7b1b85a32ca60386ff25ed29c1ac0ceb6b`. From 07:58:18 through 08:09:14 UTC on December 12 this interval adds 0.182 Lane A VM hours or about $0.08 estimated compute.
