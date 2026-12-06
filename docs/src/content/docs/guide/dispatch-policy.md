---
title: Dispatch policies
---

Choose a policy for each pool based on who should get the next free worker. FIFO serves ready jobs in arrival order. If a busy tenant could monopolize the pool, use keyed dispatch and cap how many of its jobs can run at once. Other tenants can then use a free slot while that tenant waits. Add priority when an interactive request should move ahead of batch work within the same key.

A policy chooses among jobs that can start now. A delayed job becomes eligible when its delay expires. A job waiting on a dependency becomes eligible when that dependency is available. Cancelling a queued job takes it out of contention.

Admission happens before dispatch. When the pending queue fills, an immediate submission gets a full-pool response. In-process callers can use `LocalDispatcher.DispatchAsync` to wait for space until their deadline or cancellation. That wait is bounded, and pools with explicit priority admission return immediately. For a scheduled occurrence, you can choose whether delivery retries until its deadline or records a rejection. [Dispatch sample](../../../../../samples/Bifrost.RelaxedDispatch/README.md) · [Scheduled admission sample](../../../../../samples/Bifrost.RuntimeParity/README.md)

| Dispatch | How it chooses the next job |
| --- | --- |
| **FIFO** | Start the oldest eligible job in the pool. |
| **Keyed** | Rotate among ready keys. Within the selected key, start the oldest eligible job. Set per-key concurrency limits. |
| **Exact Priority** | Rank across the pool by acceptance time adjusted for work class. Break ties by admission order. |
| **Relaxed Priority** | Approximate class priority by sampling queue heads. Use automatic stripe sizing or set the count explicitly. |
| **Keyed Priority** | Rotate among ready keys, then rank jobs within the selected key. Choose exact ranking (the default) or relaxed ranking. |

### Choose how to rank jobs within a key

Use `FairnessKey` to give each session, customer, or other group its own turn within a tenant. The default ordering, `PoolOrdering.TenantRotation`, picks the best eligible rank in that key. Choose it when a waiting interactive job must precede lower-ranked work on the same turn.

For relaxed ranking, use the same key projection and select relaxed ordering.

```csharp
var pool = service.Pool("exports")
    .OrderBy(PoolOrdering.TenantRotationRelaxedPriority)
    .FairnessKey("exports.session", requestSchema, ReadSessionKey);
```

On a key’s turn, relaxed ranking samples two stripes and takes the better eligible head. If both samples miss, it searches for a ready stripe. A lower-ranked job can start while a higher-ranked job waits in another stripe of the same key. Other keys keep their turns, and per-key pending and concurrency limits still apply.

- **In memory**, supply the usual fairness binding and `LocalPoolLimits.FairnessKey`. Stripe sizing is automatic unless you set `RelaxedStripeCount`.
- **On PostgreSQL**, supply the fairness binding and `AllocationLimits.FairnessKey`. Set `RelaxedPriority` to a `DurableRelaxedPriority` with the same selector count and optional stripe count on every dispatcher for that physical pool. Earlier PostgreSQL dispatchers ranked eligible jobs across keys within a tenant. The updated dispatcher gives each ready key its turn before applying either ranking policy. Route to a new physical pool when switching an existing pool between exact and relaxed ranking, and drain its outstanding work on the old route.

**PostgreSQL upgrade.** Stop allocator writers before applying migration 19. Run `bifrost-schema apply allocator 20261204000019_KeyTurnMarker` with the matching schema tool. The migration preserves queued reservations and their turn order. If the runtime role uses per-table grants, grant it `SELECT`, `INSERT`, `UPDATE` and `DELETE` on `strategos_allocation.workflow_key_turn`. Start the updated writers together. Older writers use the previous reservation format.

An explicit stripe count must be a power of two from 1 through 1024. With one stripe, the head is the best eligible job in the key.

### Try concurrent dequeue in memory

Set `LocalPoolLimits.UseConcurrentKeyedDequeue = true` on a relaxed in-memory pool to try the prototype. Without a fairness projection, each tenant has one implicit key. The option defaults to `false`.

The scheduler reserves a slot and any dependency permit before a worker takes a ticket from the concurrent priority queue. Once warm, workers serving a single tenant and key can keep their slots and claim more tickets without entering the pool lock. When keys compete, the scheduler selects the next tenant and key in the usual rotation. The finishing worker can run that reservation directly. Lowering the concurrency target or admitting a waiting producer also makes workers recheck their grants. Pools with shared dependencies, observation, or history use normal turn selection for every job. Pending capacity stays charged until claim or cancellation.

Repeated caller tokens share internal registrations across several cancellation sources. Each ticket still has its own result, and a running handler still receives cancellation when its caller cancels or the pool aborts.

[In-memory dispatch and bare queue measurements](../../../../architecture/benchmarks/2026-12-05-allocator-handoff.md) · [Eight-key admission measurements](../../../../architecture/benchmarks/2026-12-05-eight-key-admission.md) · [PostgreSQL grants and recovery](../../../../architecture/benchmarks/2026-12-06-postgresql-turn-marker.md)
