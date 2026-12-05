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
- **On PostgreSQL**, supply the fairness binding and `AllocationLimits.FairnessKey`. Set `RelaxedPriority` to a `DurableRelaxedPriority` with the same selector count and optional stripe count on every dispatcher for that physical pool. Apply allocator migration 18 before running the updated dispatcher. Earlier PostgreSQL dispatchers ranked eligible jobs across keys within a tenant. The updated dispatcher gives each ready key its turn before applying either ranking policy. Route to a new physical pool when switching an existing pool between exact and relaxed ranking, and drain its outstanding work on the old route.

An explicit stripe count must be a power of two from 1 through 1024. With one stripe, the head is the best eligible job in the key.

### Try concurrent dequeue in memory

Set `LocalPoolLimits.UseConcurrentKeyedDequeue = true` on a pool with both relaxed ordering and a fairness key. This experimental path reserves a worker slot and any dependency permit on the key’s turn. The worker then dequeues from Bifrost’s concurrent priority queue outside the pool lock. Jobs with different named dependencies use separate queues within the key so blocked work cannot take another job’s permit. A job uses pending capacity and can be cancelled until its worker claims it. The option defaults to `false`.

The prototype’s strongest result was a deep backlog on one hot key with 16 workers. Short bursts favored exact ranking. [Benchmark results](../../../../architecture/benchmarks/2026-12-05-concurrent-keyed-dequeue.md)
