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
