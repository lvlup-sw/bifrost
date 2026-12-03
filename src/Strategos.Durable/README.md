# Strategos Durable

The PostgreSQL allocator records immutable dispatch intents, enforces pool and tenant capacity, retains receipts, and fences revisioned outcomes to the current worker lease or operator decision.

Provision the allocation schema with `PostgresAllocator.InitializeAsync` before starting listeners. Each call accepts the active `NpgsqlTransaction` owned by the host. Commit the intent with workflow state and the request message. Commit admission with the workflow receipt link. Commit outcomes with their continuation notice. An exception leaves the decision to roll back with the transaction owner.

Use PostgreSQL read-committed transactions. Callers adding more than one visit to a transaction must acquire generation scopes and pools in a consistent order and retry the whole transaction after a database deadlock. Retained receipts and decision revisions can be recovered after the admission deadline. Set `AllocationLimits.ReceiptRetention` when admitting a request to give its receipt and payload a finite replay window. After the cutoff, call `PruneReceiptAsync` for closed work. The allocator removes the payload, reports `AdmissionStatus.Pruned` on an exact replay, and keeps a tombstone and outcome history to prevent duplicate allocation. Receipts without a replay window remain available indefinitely.

Use `AdvanceGenerationAsync` for dispatch generation changes when the host must stage outcome notifications. It returns the revisions of any allocations retired by the generation advance. Supersession and operator cancellation release allocation capacity and fence later worker outcomes. The host must separately account for external writes already in progress.

For deterministic fault injection, supply an `ITransactionObserver` from Strategos Testing. The allocator observes named DML statements after their writes have completed, while the caller can still roll back. The host owns the begin/commit checkpoints and the notifications written in the same transaction.
