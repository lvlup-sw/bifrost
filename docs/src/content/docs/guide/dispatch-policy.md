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

## Limit each supplier request

A launch quota charges once when a job starts. Use an operation quota when a single job makes several requests. Declare the logical supplier on the job with `OperationDependencies = ["supplier"]` and bind a replay-safe handler. Give every outbound attempt a stable key. Here the supplier explicitly rejected the previous request with a 429, so the next attempt needs a new grant.

```csharp
var supplier = new OperationDependency("supplier");
for (int retry = 0; retry < 3; retry++)
{
    string step = $"send-{retry}";
    int status = await attempt.RunAsync(step, supplier, WorkerJson.Default.Int32,
        ct => SendOnceAsync(input, attempt.EffectId, step, ct), "supplier.status.v1", token);
    if (status != 429) return status;
}

throw new NonRetryableJobException("The supplier rejected all three requests.");
```

Implement `SendOnceAsync` with a single transport attempt. Disable automatic retries and redirects. Use the effect ID and step key for provider idempotency. Count a bulk send as one request only if that matches the supplier's billing unit. Hidden transport retries and calls outside the callback consume no additional grants. A timeout with an unknown outcome requires investigation. Do not turn it into a definite rejection.

A quota wait releases the worker. The handler can run again from the start. A previously completed step returns its recorded value without charging again. Keep the input, result schema, supplier and meaning of a key stable for the whole effect. Keep other work pure or separately replayable. Never share a key with an ordinary memo, nest a metered call or hold a launch permit on the same physical resource. Await parallel sends before returning. The host drains active operations before yielding.

| Host | Configuration and scope |
| --- | --- |
| Local dispatcher | Advertise `OperationDependency.Capability`, use `WorkerBindings.BindResumable` and set `LocalPoolLimits.OperationQuotas` by supplier name. Quotas and memos live in one dispatcher. Restart loses them. |
| PostgreSQL supervisor | Migrate workflow storage and effects. Map each name through `DurableJobRoute.OperationBindings` with a trusted `DurableDependencyBinding.Create` selector. Use the in-process launcher, `BindResumable`, an exact `HandlerReentryPolicy` and a matching `IWorkerHandlerReentryPlan`. This route supports only metered effects and requires an empty separate effect manifest. The visit pins the physical key. Hosts sharing the same workflow store share its quota with launch consumers. |
| HTTP/2 handler | Configure the PostgreSQL supervisor as above and register `AddMeteredHttpHandler` on the worker builder. Register `AddMeteredJobHandler` on the SDK with the same policy and activation. Use the signed handler transport in both directions over TLS, an authenticated server callback URI, acknowledged memos and a tenant-specific deployment endpoint. The supervised bridge retains database authority. |
| Unsupervised or custom launcher | Unsupported. Keep the capability disabled. An ordinary handler endpoint cannot execute a metered request. |

For a runnable local example, run `dotnet test --project tests/Bifrost.Scenarios --treenode-filter '/*/*/OperationConsumerTests/*'`. The [installed PostgreSQL example](https://github.com/lvlup-sw/bifrost/blob/main/tests/installed-durable-worker/InlineOperations.cs) uses capacity two, burst one and two starts per second. It runs with the other package consumers via `bash scripts/ci/installed-durable-worker.sh "$feed" "$version"` against a disposable `BIFROST_ALLOCATION_TEST_CONN`.

### Recover a supplier operation

1. On a trusted host, verify access to the tenant and use `GetBifrostOperationAsync(address, launchId, stepKey)`. A mismatched address or launch returns no record. Inspect the physical key, grant, ordinal, hold, reason and earliest retry. A rate wait follows the database clock. A capacity wait can wake early when a holder releases. Grant time precedes the network send, sometimes by a transport round trip or longer.
2. A reservation that closes before dispatch releases concurrency. Once the server allows dispatch, even a lost acknowledgement can leave the send uncertain. A closed launch with an unresolved send retains its permit and requires review. Expiry alone proves nothing about the provider.
3. Look up the provider's own receipt using the effect ID and step key. Once the launch has closed, call `ReconcileBifrostOperationAsync(address, launchId, stepKey, grant, evidence, result)` with that exact grant, an evidence reference and the verified JSON result. Pass a nullable value with no value only for a proven stop. A JSON null result needs a `JsonElement` of kind `Null`. Leave the hold in place if the provider cannot establish the outcome. Resolve the work review separately. Reconciliation never refunds a start token.
4. Use `ChangeBifrostDependencyQuotaAsync` with the expected quota when changing a limit. Existing holders drain and accrued credit is capped at the new burst. Coordinate declarations across replicas before restarting them. For rollback, stop new submissions, keep matching workers and readers until pinned visits finish, reconcile uncertain operations and then retire the route. Keep the operation documents and step memos together for the recovery window.

## Batch independent submissions by key

Use a batch job for a supplier that accepts many records in one request and reports a result per record. The generated job handle still describes **one input and one result**. Producers submit normally and keep their delivery key. The handler sees an immutable list of eligible members. A retry of a rejected member keeps its member ID and gets a new batch ID.

```csharp
public static Job<int, int> Import { get; } = new("import", 1)
{
    Pool = Work,
    InputSchema = "number",
    ResultSchema = "number",
    HandlerKey = "import.execute",
    Batch = new() { KeySelector = "account.v1", MaxItems = 3, MaxAge = TimeSpan.FromSeconds(5), MaxBytes = 4096, MaxAttempts = 2 },
    OperationDependencies = ["supplier"],
};
```

The first input starts a five-second timer. A third input seals the group immediately. The byte limit counts the sum of serialized inputs. A new input that would exceed it closes the current group first. An input larger than the limit is rejected. Age determines eligibility. Contention for workers or a supplier can delay execution.

Register a pure `BatchBinding<int>` with the same selector ID, the input codec, `Pending` and `PendingPerKey`. Change the selector ID when its semantics change. Use the same limits and selector on all replicas. The shared pending bound counts every outstanding member across tenants. The per-key bound applies within a partition. Tenant, actor, deployment, physical resources, work class and fairness key must also match. Use tenant and actor identities that represent the full authorization boundary for the selected policy.

| Host | Registration and scope |
| --- | --- |
| Local | Bind the job with `WorkerBindings.AddBatchHandler`. Call `LocalDispatcher.AddBatchProducer` once for the job. Use `TrySubmit`, `Find` and `Cancel`. History is bounded and ends with the process. |
| Embedded PostgreSQL | Set `DurableJobRoute.Batch` with `DurableBatchBinding.Create`. Register the producer, supervisor and in-process `AddBatchHandler`. Use `BatchPolicy.Capability` on participating roles. The hosted dispatcher scans due groups and commits one allocation intent per group. |
| Remote producer | Use the ordinary job HTTP endpoints and `IJobClient`. Authorize reads and `JobStartOperation.CancelBatchItem` separately. The status response identifies only the caller's item and its group. |
| Other worker paths | Batch execution requires the supervised in-process worker. HTTP/2 workers, external parking, schedules and workflow nodes cannot execute batch jobs. Use member deadlines and batch attempt limits. A group admission window, a delayed first grant and per-submission retry overrides are unsupported. |

```csharp
var recovered = await client.RecoverAsync(import, deliveryKey, ct);
if (recovered is JobStartResult<int>.Accepted accepted)
{
    var item = await client.GetBatchItemAsync(accepted.Ticket, ct);
    var result = await client.GetResultAsync(accepted.Ticket, ct);
}
```

After a lost response, repeat the same submission or recover it. Changed input under the same delivery key conflicts. Use `CancelBatchItemAsync` before execution to suppress a member. Once execution starts, a cancellation request records intent. Check the eventual result before promising cancellation.

Return exactly one `BatchOutcome<T>` for every supplied ID. Use `Retry` only after a definitive rejection that can be retried independently. Missing, duplicate or foreign results put the affected group under review. Preserve provider confirmations and reconcile ambiguous effects against the member IDs before any manual resubmission. A whole-request replay requires idempotency on the frozen group ID. For a metered handler, keep all external effects inside replay-safe metered steps. One bulk callback charges one operation. A provider billing by record needs a separate per-record charging strategy.

Install the additive workflow document schema before enabling producers. Upgrade participating roles together. To drain, stop new starts and leave compatible dispatchers and workers running through the oldest open timer, retries and pending execution. Retain the original activation until all members settle. Set receipt retention explicitly to expire settled payloads. Groups with retries wait for the final subset's recovery window. Review cases stay available. The delivery identity remains reserved after cleanup.

Run `dotnet test --project tests/Bifrost.Scenarios --treenode-filter '/*/*/BatchConsumerTests/*'` for the controllable-clock example. The [installed importer](https://github.com/lvlup-sw/bifrost/blob/main/tests/installed-durable-worker/InlineOperations.cs) and [receipt checks](https://github.com/lvlup-sw/bifrost/blob/main/tests/installed-durable-worker/SubmissionPolicyProof.cs) use two keys, five rows and three metered requests.

## Reserve capacity for returning tenants

Use exact tenant rotation for a pool with guaranteed shares. Set the same policy on every host for that pool. A floor reserves concurrent allocations, so it cannot guarantee a start time when workers are offline or a supplier is throttled. A ceiling is always a hard limit.

```csharp
var shares = new TenantCapacityPolicy(
    Revision: 1, Mode: CapacityMode.Elastic, BestEffortCeiling: 2,
    Shares: [new("A", 2, 10), new("B", 2, 10)]);
var local = new LocalPoolLimits
{
    Concurrency = 10, Pending = 32, PendingPerTenant = 32, Capacity = shares,
};
var durable = new AllocationLimits { Pool = 10, PerTenant = 10, Capacity = shares };
```

In this example A can occupy ten slots while B is idle. When B returns with two eligible requests it gets the next two releases. Running work continues. For immediate access to idle reservations, use `CapacityMode.Protected`. A then tops out at eight while B is absent. An unlisted tenant can use at most two slots. A sealed batch counts once.

For keyed pools add a share with `Key` set. The effective tenant floor is the larger of its own floor and the sum of its key floors. Keep each key ceiling within its tenant ceiling and the sum of effective tenant floors within the pool. Configure the host to authenticate tenant identity and derive keys from trusted inputs. The scheduler rejects incompatible FIFO, relaxed and pool-wide priority modes.

### Inspect and change a policy

After authorizing the operator for the requested tenant and optional key, call `PostgresAllocator.ReadCapacityAsync(transaction, pool, tenant, key, ct)`. Compare allocated slots, live leases, borrowed slots above the floor, waiting work, blocked work and the oldest wait. Delayed work may still hold an allocation. Check provider limits before adding workers.

Use a new physical pool for first deployment. Keep old binaries away from the new pool. Stop submissions and drain pending work, retries and leases before changing an existing policy. Call `PostgresAllocator.TryChangeCapacityAsync(transaction, pool, expectedRevision, replacement, ct)` with a higher revision. A false result leaves the old policy in effect. Commit a successful change, deploy the matching limits everywhere and reopen ingress. To stop lending, install the protected policy the same way. To revert, use the previous shares at a higher revision. Preserve the old deployment until its work has drained.

Run the [ten-slot example](https://github.com/lvlup-sw/bifrost/blob/main/tests/Bifrost.Scenarios/CapacityConsumerTests.cs) with `dotnet test --project tests/Bifrost.Scenarios --treenode-filter '/*/*/CapacityConsumerTests/*'`.
