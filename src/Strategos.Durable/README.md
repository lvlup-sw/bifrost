# Strategos Durable

The PostgreSQL allocator records immutable dispatch intents, enforces pool and tenant capacity, retains receipts, and fences revisioned outcomes to the current worker lease or operator decision.

Provision the allocation schema with `PostgresAllocator.InitializeAsync` before starting listeners. Each call accepts the active `NpgsqlTransaction` owned by the host. Commit the intent with workflow state and the request message. Commit admission with the workflow receipt link. Commit outcomes with their continuation notice. An exception leaves the decision to roll back with the transaction owner.

Use PostgreSQL read-committed transactions. Callers adding more than one visit to a transaction must acquire generation scopes and pools in a consistent order and retry the whole transaction after a database deadlock. Retained receipts and decision revisions can be recovered after the admission deadline. This schema keeps them indefinitely.
