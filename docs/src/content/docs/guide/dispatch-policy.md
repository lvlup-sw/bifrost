---
title: Dispatch policies
---

Choose a policy for each pool based on who should get the next free worker. FIFO serves ready jobs in arrival order. If a busy tenant could monopolize the pool, use keyed dispatch and cap how many of its jobs can run at once. Other tenants can then use a free slot while that tenant waits. Add priority when an interactive request should move ahead of batch work within the same key.

A policy chooses among jobs that can start now. A delayed job becomes eligible when its delay expires. A job waiting on a dependency becomes eligible when that dependency is available. Cancelling a queued job takes it out of contention.

Admission happens before dispatch. When the pending queue fills, an immediate submission gets a full-pool response. In-process callers can use `LocalDispatcher.DispatchAsync` to wait for space until their deadline or cancellation. That wait is bounded, and pools with explicit priority admission return immediately. For a scheduled occurrence, you can choose whether delivery retries until its deadline or records a rejection. [Dispatch sample](https://github.com/lvlup-sw/bifrost/blob/main/samples/Bifrost.RelaxedDispatch/README.md) · [Scheduled admission sample](https://github.com/lvlup-sw/bifrost/blob/main/samples/Bifrost.RuntimeParity/README.md)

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
internal static Pool Exports { get; } = new("exports")
{
    Ordering = PoolOrdering.TenantRotationRelaxedPriority,
    FairnessKey = new PoolKeySelector<ExportRequest>("exports.request.v1", ReadSessionKey),
};

[Binding("exports.session")]
internal static string ReadSessionKey(ExportRequest request) => request.SessionKey;
```

On a key’s turn, relaxed ranking samples two stripes and takes the better eligible head. If both samples miss, it searches for a ready stripe. A lower-ranked job can start while a higher-ranked job waits in another stripe of the same key. Other keys keep their turns, and per-key pending and concurrency limits still apply. When several workers hold slots, handler entry and completion can occur in a different order from ticket selection.

- **In memory**, supply the usual fairness binding and `LocalPoolLimits.FairnessKey`. Stripe sizing is automatic unless you set `RelaxedStripeCount`.
- **On PostgreSQL**, supply the fairness binding and `AllocationLimits.FairnessKey`. Set `RelaxedPriority` to a `DurableRelaxedPriority` with the same selector count and optional stripe count on every dispatcher for that physical pool. Earlier PostgreSQL dispatchers ranked eligible jobs across keys within a tenant. The updated dispatcher gives each ready key its turn before applying either ranking policy. Route to a new physical pool when switching an existing pool between exact and relaxed ranking, and drain its outstanding work on the old route.

Stop previous allocator writers, apply allocator migration 21, then start the updated hosts. The migration carries forward pending priorities and the current turn for every active key. Keyed pools store one turn per key and search indexed queue heads. A supervised poll with a free worker slot can grant and lease the next compatible job in one transaction. Concurrent ordinary worker completions can share a commit in groups of up to four. A dispatcher can refill a released slot in that commit. A polling supervisor can take the replacement lease when its worker target permits and no admitted claim is waiting. Worker-only hosts send a durable wake to the dispatcher.

An explicit stripe count must be a power of two from 1 through 1024. With one stripe, each lane selects its best queued rank.

### How relaxed dispatch runs in memory

Selecting relaxed priority enables concurrent dequeue. Each tenant has one implicit key unless the pool declares a fairness projection. Projected keys with multiple stripes start with compact queues. Once the pending count exceeds the stripe count, each new admission copies one stripe. The compact queue continues to select jobs until the concurrent queue holds the whole backlog. A single-stripe key and an implicit key use the concurrent queue immediately. Each lane allocates its stripe heaps as jobs arrive. The local queue samples stripe heads and searches occupied stripes when its samples miss. PostgreSQL uses stable sequence-based stripe assignment so different dispatchers agree on the durable backlog.

The scheduler reserves a worker slot and any dependency permit before a worker claims a ticket. Pending capacity is released on claim or cancellation. With a single eligible tenant and key, a worker can keep its slot across jobs. When keys compete, the scheduler assigns the next turn in rotation. Pools with dependencies, observation or history make a fresh reservation for each job. Each ticket retains its own result and caller cancellation.

### How PostgreSQL admits the next job

A durable admission wake gives the physical pool a chance to grant its next eligible job. The winner can belong to another tenant or key. Bifrost locks the pool, checks the winning generation, and applies the winner’s route limits and admission deadline. It commits the receipt and workflow link together. If a different job sent the wake, its retry is recorded in the same transaction. When a job records its first outcome and the pool has a backlog, the worker commits a pool wake with that outcome. On delivery, the dispatcher verifies the released work and selects the current fair winner. Each release can refill one slot. The standard admission listener checks an idle PostgreSQL queue every 100 ms. Hosts can override that interval on the admission listener in Wolverine. An explicit pause waits for the addressed wake. A busy winning generation keeps its turn. With independent recovery enabled, the winner receives a claim permit for its own invocation and scope.

A synchronous admission request returns the receipt for the requested invocation. A paused dispatcher can recover an existing receipt or schedule a retry. A scheduled occurrence keeps its own admission and settlement transaction.

### When a supervised step waits to retry

A supervised step that fails and waits for a scheduled retry gives back its place in the tenant limit (`PerTenant`) and in its fairness-key limit. Other work of the same tenant can start while it waits. The retry still counts toward the pool limit. A deferred visit of the tenant gets the free place on its next admission retry or pool wake.

When the retry comes due, it counts toward the tenant and key limits again. The supervisor starts it only when the running work of the tenant and key, plus the due retries that came due before it, is below the limits. Otherwise the poll ends throttled. Due retries of one tenant start in due-time order, so they never block each other. The wait spends no attempt, dependency token or permit. In pools without relaxed priority, no new visit of the tenant gets the place first. In relaxed-priority pools, the shard counters count a retry again only when it starts. A deferred launch with a start time follows the same rules. A retry that waits past its external deadline ends as any late retry does.

This applies to every grant path: single grants, batch grants, first-in-first-out pools and relaxed-priority pools. You do not need a flow delay to keep a tenant moving while one step backs off.

### End a step with a failure that a retry cannot fix

Throw `NonRetryableJobException` (namespace `Bifrost.Execution`) from a step to end it Failed at once, with no retry. The exception message becomes the failure reason, cut to 256 characters. Use it for errors that the same input always causes, such as input that is not valid. A routed launcher reports the same result with `IsolatedWorkerObservation.FinalFailure(reason)`. The effect reconciler still decides first: if it reports that the effect occurred, the work goes to review.

[Dispatch policy benchmarks](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/dispatch-policies.md) · [PostgreSQL comparison (Warp, TickerQ, Hangfire)](https://github.com/lvlup-sw/bifrost/blob/main/docs/architecture/benchmarks/postgres-dispatch-comparison.md)

### Commit application records with a PostgreSQL job

In a trusted producer host configured with `UseDurableExecution` or `AddDurableJobStarts`, resolve `DurableStandaloneJobStore` from the service scope. Call `StartJobWithEffectAsync` with the authorized principal, typed job handle, input, delivery key, and its JSON metadata.

On a fresh acceptance, the callback receives Bifrost's active PostgreSQL transaction and the staged receipt. Use the receipt's work ID to link your records to the job. Use the supplied transaction to check the reservation fence, convert the reservation, and pin the input. Return `null` to accept or a `JobStartResult.Rejected` to roll back every write. An exception before commit also rolls back the writes. Bifrost owns commit, rollback, and disposal of the read-committed transaction. Keep network calls outside the callback and use the transaction only during the callback.

After a lost response or uncertain commit, retry with the same tenant, versioned job, delivery key, and input. A retained receipt returns the original work ID with `Replayed` set and skips the callback, even when the pool is full. If the first transaction rolled back, the retry can admit the job and run the callback again. The configured receipt retention bounds replay.
