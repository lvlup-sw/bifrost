# Bifrost Durable

The PostgreSQL allocator records immutable dispatch intents, enforces pool and tenant capacity, retains receipts, and fences revisioned outcomes to the current worker lease or operator decision.

Provision the allocation schema with `PostgresAllocator.InitializeAsync` before starting listeners. Each call accepts the active `NpgsqlTransaction` owned by the host. Commit the intent with workflow state and the request message. Commit admission with the workflow receipt link. Commit outcomes with their continuation notice. An exception leaves the decision to roll back with the transaction owner.

Use PostgreSQL read-committed transactions. Callers adding more than one visit to a transaction must acquire generation scopes and pools in a consistent order and retry the whole transaction after a database deadlock. Retained receipts and decision revisions can be recovered after the admission deadline. Set `AllocationLimits.ReceiptRetention` when admitting a request to give its receipt and payload a finite replay window. After the cutoff, call `PruneReceiptAsync` for closed work. The allocator removes the payload, reports `AdmissionStatus.Pruned` on an exact replay, and keeps a tombstone and outcome history to prevent duplicate allocation. Receipts without a replay window remain available indefinitely.

Use `AdvanceGenerationAsync` for dispatch generation changes when the host must stage outcome notifications. It returns the revisions of any allocations retired by the generation advance. Supersession and operator cancellation release allocation capacity and fence later worker outcomes. The host must separately account for external writes already in progress.

For deterministic fault injection, supply an `ITransactionObserver` from Bifrost Testing. The allocator observes named DML statements after their writes have completed, while the caller can still roll back. The host owns the begin/commit checkpoints and the notifications written in the same transaction.

The operator from a host registered with `AddBifrostWorkflowEffects` can read a committed decision with `WorkflowEffectJournal.FindDecisionAuditAsync`. Authorize the operator for the exact visit before calling it. The audit returns the evidence captured at the decision revision and the original receipt.


## Start and observe an application workflow

Build from `services.AddBifrost(service, serializers)`, call `UsePostgres(connectionString, schemas)` or `UsePostgres(dataSource, schemas)` (or `UsePostgres(options, ...)` with `LevelUp.Bifrost.Durable.Wolverine` when publishing external Wolverine terminal outbox messages), add retained activations, then call `AddAllRoles<TAccess>(deployment, routes, limits, polling)` and bind each job. When the application owns the data source, call `ApplyBifrostDefaults()` on its `NpgsqlDataSourceBuilder` before building it. Provision storage first and supply an authenticated scoped principal, admission policy, result reader and effect reconciler. Enable `AddWorkflowHistory()` across writers before admission if callers will watch progress.

Resolve `IWorkflowRunClient` per caller. Persist the accepted run ID and reopen it with the original handle in a fresh scope. Keep `DurableWorkflowClient` for staging alongside business writes. After a known commit, call `AfterCommitAsync()` before disposing the transaction or closing the connection. On a lost commit reply, reconcile business writes and retry with the same delivery key.

See the [compiled application example](../../tests/Bifrost.Scenarios/GettingStarted/WorkflowConsumption.cs) and [policy, recovery and observation costs](../../docs/src/content/docs/guide/workflow-consumption.md).


### Replaying a workflow delivery

Keep the delivery key and normalized input when a commit reply is lost. Every attempt checks the start grant again. A typed start also requires Connect for the exact proposed or retained activation. Each external policy decision applies when the callback returns. There is no grant revision in this interface. Bifrost releases the lookup connection before authorization and checks the delivery again under its transaction lock. If it changed, Bifrost releases the lock and repeats authorization, up to three attempts. Persistent contention returns `Conflict`.

The version 1 delivery stores the exact admission receipt in the same transaction as the first transition. A start that waits before dispatch keeps a null `FirstInvocation` on replay even after completion. Scheduled starts use the delivery ID when this field is null.

Before rollout, count legacy deliveries in the workflow store. Query `bifrost_server.workflow_delivery_receipt` in bounded pages and count rows with a missing receipt or a version other than 1. Drain outstanding producer retries on the original deployment and retain the original activation for live runs. An unprovable receipt returns `Conflict`. Reconcile using the producer's original commit record and run ID. Never assign a replacement delivery key to recover that receipt.

With `StageStartAsync`, implement `ITransactionalWorkflowStartPolicy` to query grants on the caller's read-committed transaction. Ordinary policies that request another connection need spare pool capacity. The caller owns commit, rollback and retry. Invoke `AfterCommitAsync` only after confirming commit. A missed notification leaves the committed outbox available for recovery.

## Host registration

Call `services.AddBifrostDurableWorkflow` (or `options.UseBifrostDurableWorkflow` with `LevelUp.Bifrost.Durable.Wolverine`) with the shared PostgreSQL connection and the compiled roles in the host. Register the activation catalog and dispatch routes for a coordinator. Register the pinned result reader for a worker. Select the deployment profile with `AddBifrostHostProfile`.

When the database needs a credential that a connection string cannot hold, such as a Microsoft Entra or managed-identity token, pass a data source builder callback after the connection string. This works like Npgsql's `AddNpgsqlDataSource`. Bifrost applies its auto-prepare defaults, runs the callback, and builds one data source. The workflow kernel, the allocator, step memoization, the health check and the durable message transport (or Wolverine's inbox, outbox and queues when `LevelUp.Bifrost.Durable.Wolverine` is installed) all use it, so the token refresh covers all of them:

```csharp
services.AddBifrostDurableWorkflow(
    connectionStringWithoutPassword,
    (sp, builder) =>
    {
        var credential = sp.GetRequiredService<TokenCredential>();
        builder.UsePeriodicPasswordProvider(
            async (_, ct) => (await credential.GetTokenAsync(new(["https://ossrdbms-aad.database.windows.net/.default"]), ct)).Token,
            TimeSpan.FromMinutes(30),
            TimeSpan.FromSeconds(5));
    },
    new DurableWorkflowSchemas { Documents = documentSchema, Messages = messageSchema, Queues = queueSchema }, roles);
```

To use a data source that is built elsewhere, such as one from `AddNpgsqlDataSource` or Aspire, pass a factory instead: `services => services.GetRequiredKeyedService<NpgsqlDataSource>("workflows")`. Bifrost applies no defaults to that data source.

The defaults are `No Reset On Close=true` and auto-prepare of 64 statements after 2 uses. A value that the connection string sets is kept. Since 4.2.0, an explicit `No Reset On Close=true` does not turn auto-prepare off. The callback runs once. The wake listener gets its own unpooled connection from the same configured builder.

### On-demand hosting

Use `services.AddBifrostOnDemandHosting<TController>()` for a single deployment with a PostgreSQL inbox, outbox and independent wake probe. The controller implements `IWorkflowHostController`. It issues a generation ticket before a primary read, then persists a matching stop and alarm before acknowledging it. A null delay means the deployment can wait for new input. An unavailable primary keeps the host running.

Serve every routed pool in the deployment that wakes. A coordinator that only submits work and a supervisor that waits for manual claims cannot drain a queue on startup. Install the probe with each pool’s execution limits, including the embedded control pool. Reinstall it whenever those limits change.

Apply workflow storage version 12 at deployment time. Keep a scheduled probe outside the process, including when there is no stored alarm. The default host waits for 30 seconds of quiet and stays warm for deadlines within five seconds. Quartz polling, automatic retention, external inboxes and cross-domain relays require resident owners. Scheduled deployments use the PostgreSQL journal and delivery bindings directly.

Wrap custom ingress in `using var activity = drain.TryBeginActivity()`. When it returns null, leave the delivery pending and retry on a ready generation. To signal inside a caller-owned transaction, write an idempotent delivery receipt and call `DurableWorkflowClient.SendSignalAsync(run, signal, payload, transaction, cancellationToken)`. Commit, then call `AfterCommitAsync` on the returned `Commit`. A lost post-commit hint is recoverable. Do not acknowledge an ambiguous commit without checking the receipt.

### Direct PostgreSQL session requirement

Durable Bifrost hosts require a **direct PostgreSQL session connection** (typically port 5432). Do **not** point a durable host at a transaction pooler such as Cloudflare Hyperdrive, PgBouncer in transaction mode, or PlanetScale's pooled PgBouncer port (6432):

- **Pool wakeups:** `PostgresWakeNotifier` uses `LISTEN bifrost_pool_wake` on an unpooled session (this can be disabled via `PostgresWorkDispatcher.EnableListenNotifyWake` or replaced with another `IPoolWakeNotifier` such as Redis).
- **Optional Wolverine queues and advisory locks:** Hosts that add `LevelUp.Bifrost.Durable.Wolverine` also require a non-multiplexed session for `LISTEN wolverine_queue_wakeup` and session-level advisory locks (`pg_advisory_lock` / `pg_advisory_unlock`). Transaction poolers break `LISTEN` delivery and can leave session advisory locks stuck on pooled backend connections.
- **Startup preflight:** `DurableSchemaPreflight` runs a `LISTEN`/`NOTIFY` self-check at host startup and fails fast with a clear error when `LISTEN` does not deliver.
- **Edge Workers:** A separate Worker (for example on Cloudflare Workers) can still use Hyperdrive for its own application data and interact with Bifrost through Bifrost's HTTP endpoints.

Pass the compiled dispatcher manifests for the active and retained graphs to `DurableDispatchRoutes`. If a job declares `KeepReceiptsFor`, the route must meet that minimum at PostgreSQL precision. Leave `AllocationLimits.ReceiptRetention` unset to retain the receipt indefinitely. Scheduled routes use the same validation.

Both schedule journals use `WorkflowScheduleLimits` for calendar registration and pending delivery capacity. Register the limits before configuring the schedule role. All PostgreSQL schedule hosts for one service must use the same limits. The first successful write stores them with the journal. When pending capacity is full, automatic reconciliation records a throttled occurrence and advances the calendar. A manual trigger returns `Capacity` and can be retried with the same request ID. Use `ReplaceAsync` to update an installed calendar against its exact generation and control revision. Supply the next compiled generation so the journal can retain the original occurrence receipts and fence its superseded deliveries.

The activation catalog needs the coordinator's bindings. The source generator emits `{Catalog}ContinuationBindings` for each `[Service]` catalog, so build the activation from it instead of writing the binding switch by hand:

```csharp
var bindings = new OrderExportDefinitionContinuationBindings(ExportJson.Default.Options)
    .Activate(graph.Coordinator, coordinatorDigest);
var manifest = ActivationManifest.Create(graph.Coordinator, graph.Worker, coordinatorDigest,
    bindings.Bindings, bindings.Readers, workerExecutables, effectiveSettings);
services.AddSingleton(new WorkflowActivationCatalog(new WorkflowActivation(manifest, graph.Coordinator, bindings)));
```

Pass JSON options whose resolver covers every state, request and result type the bindings exchange. `Activate` refuses a coordinator that requires a binding the catalog does not declare. The same instance serves `LocalWorkflowRunner` as an `IContinuationBindings`.

If the generator cannot call a binding, it reports warning `BF111` and names the binding and the reason: the method is generic, takes a `ref` or `out` parameter, uses a type the assembly cannot name, or no `[Binding]` method in the compilation declares the id. To keep the generated adapter, declare the class as partial in the catalog's namespace and implement the partial method the generator leaves for each of those bindings. The method name is `Invoke` followed by the binding id in Pascal case:

```csharp
public sealed partial class OrderExportDefinitionContinuationBindings
{
    private partial JsonElement InvokeExportsPick(BindingReference binding, ImmutableArray<JsonElement> arguments) =>
        JsonSerializer.SerializeToElement(Picker.Pick<Order>(arguments[0].Deserialize(ExportJson.Default.Order)!), ExportJson.Default.Order);
}
```

Call `MigrateBifrostWorkflowStorageAsync` before starting listeners. The request, admission, outcome, and resume handlers share a read-committed Npgsql transaction boundary across the workflow kernel, `VisitAndResultStore`, and the durable message transport (or Wolverine's PostgreSQL outbox and inbox when `LevelUp.Bifrost.Durable.Wolverine` is registered).


### Native allocation pool discovery

Use `AddBifrostDurablePoolWorkSearch<TAccess>` to opt in to in-process discovery for one exact physical allocation pool. The application's separate discovery grant must authorize the authenticated actor, tenant, versioned job and a bounded pool census. Each returned visit also requires its current visit grant. The port checks an admission window of at most 31 days, returns at most 100 visible receipts per page and fails closed if the bounded scan cannot finish. Keep its in-process continuation with the original actor and filters. The existing exact-scope HTTP search has its own registration and continuation.

### Agent beliefs

`AddPostgresBeliefStore(dataSource)` registers `PostgresBeliefStore` as the `IBeliefStore` for Thompson-sampling agent selection. Beliefs live in `bifrost_effects.agent_belief`, which the versioned `effects` store owns: provision it with `PostgresBeliefStore.InitializeAsync` or the `bifrost-schema` tool after the allocator store. Each observation is one atomic upsert that adds to the stored counts, so concurrent updates from any number of nodes are never lost and need no lock.

### Inference completion

Register `AddBifrostDurableInference<TAuthority>()` in the trusted completion host. Its authority resolver reads the original authenticated actor from local admission state. Authenticate the publishing worker or verify its immutable artifact before calling `DurableInferenceCompletion.CommitAsync`. Supply the original claim and activation rather than accepting those fields from the candidate.

Pin inference settings in the activation under `workerInference`, keyed by `job@version`. Set `model` to the approved model identity. For Knowledge-backed evidence, also set `indexVersion` and `retrievalProfile`, with `retrievalModel` for embedding-backed search. Evidence references identify immutable revisions and include their SHA-256 digests. The result transaction stores provenance and the typed result under the same work revision and publishes one outcome notification. A job with an inference pin requires evidence through this path. For isolated inference, register `AddBifrostIsolatedInference(source, reader)` with the worker artifact metadata authority and the exact-version reader. Give the reader credentials scoped to the worker result namespace. A host with its own artifact store can use `AddBifrostIsolatedInference<TStore>()`. Call `StartAuthenticatedAsync` with the principal authenticated and authorized by the ingress host. The immutable workflow generation keeps that actor for every visit. The runner receives the actor and launch ID. The trusted supervisor reads the exact immutable candidate artifact, checks its bytes and launch identity, and owns the allocator lease. Missing or inconsistent evidence requires review.

### Schedule installation, limits and health

`journal.InstallCatalogSchedulesAsync(new CatalogScheduleInstallation { Dispatcher = dispatcher, GraphDigest = graphDigest, Service = service, Tenant = tenant, Anchor = anchor })` installs every schedule the compiled dispatcher declares and returns one outcome per schedule. A schedule that is already stored keeps its anchor, windows and full-pool policy, so running the installer on every deployment is safe: the same catalog answers `Duplicate`. When a deployment changes only the graph digest, the same generation answers `Rebound`: the stored schedule and its undelivered occurrences move to the new digest and the next occurrence time is unchanged. Any other change still needs a new generation. A lower stored generation is replaced and a higher one is left alone (`Superseded`).

The schedule capacity a journal is configured with is stored per service on first use, and a journal configured with different limits is refused. `ReadScheduleLimitsAsync(service)` returns the stored limits, and `ChangeScheduleLimitsAsync(service, replacement)` replaces them under the capacity lock and returns the old ones; then deploy hosts with the replacement.

`services.AddHealthChecks().AddBifrostPostgresScheduleHealth(maxLag: TimeSpan.FromMinutes(5))` reports Degraded, naming the schedule, when an active calendar's cursor or an undelivered occurrence has been due longer than `maxLag`, and Unhealthy when the journal cannot be read.

### Schedule history archives

Use the registered `IWorkflowScheduleArchive` to preview a bounded set of exact delivered occurrence IDs from `IWorkflowScheduleHistory`. The calling host supplies the authorized service, tenant and schedule. An explicit archive write moves only a delivered occurrence with a work ID once its original admission deadline has passed. Manual trigger replay, direct receipt reads and paged history return the original occurrence and work ID. Archiving keeps the receipt and its ownership marker.

Run the current journal initialization before exposing its receipt readers. Upgrade every native reader of the same journal, including paused instances and jobs eligible for rollback, before an explicit archive write. Earlier readers expect the full body on the original occurrence row. Include the occurrence and archive tables in the same backup and restore boundary. Archive writes use the existing recovery scope on protected installations.

A host with an independent recovery session can opt in with `AddBifrostPostgresScheduleRetention`. Supply the same approved policy for each exact service, tenant and schedule across every host that sweeps the scope. Each pass moves up to the configured batch size per scope. It keeps the newest configured count of confirmed automatic delivery bodies hot and applies the configured age to confirmed manual deliveries. The PostgreSQL settlement time and original admission deadline control eligibility. Deliveries recorded before settlement timestamps were available require the existing exact-ID archive path. A paused, fenced or uncleared recovery scope leaves its rows intact.

Collect `bifrost.scheduling.settlements`, `bifrost.scheduling.nominal_to_delivery` and `bifrost.scheduling.archived` from the `Bifrost.Scheduling` meter for local execution and the `Bifrost.Dispatch.PostgreSql` meter for durable execution. The settlement outcome is a fixed status, and lag and archive counts have no scope labels. Archive counts reflect applied occurrences. Preview and replay leave the count unchanged.

A coordinator host with an explicit operator policy, a pinned worker effect plan and the durable effect journal can register `AddBifrostEffectFreeWorkReruns<TAccess>`. `DurableWorkReruns.IssueAsync` replaces a reviewed current single-cursor allocation when its closed protected launch recorded an empty plan before execution, the current plan is still empty and the exact visit has no effect case. The replacement preserves the original input, executable and admission deadline. The original closure, new allocation, cursor and parent/root lineage commit together. Replaying the exact authorized decision returns the original child receipt. Work that can write external effects requires a separate application recovery contract before a different work ID may execute it. The host refuses to start when this registration has no `IWorkerEffectPlan` or `WorkflowEffectJournal`. An application that only replaces exact operator cancellations of work that never launched registers `AddBifrostCancelledWorkReruns<TAccess>` instead, which needs neither.

A stop records `Cancelled`, not `ReviewRequired`, when only the trusted supervisor ever leased the work and it never reserved a launch. Allocation migration 28 records the supervisor's lease in `supervised_lease`. A trigger sets `foreign_leased` when any other lease or fast lease is written, for example a raw `PostgresAllocator.ClaimAsync` or a batch dispatcher grant. The stop reads the launch documents under the generation lock. A later launch reservation by the supervisor then finds its lease lost and starts nothing. Rows from before migration 28 have unknown provenance and still require review.

Work that waits in review with no effect case can be ended by an operator. Register `AddBifrostDurableWorkReviewResolution<TAccess>()` and map `MapBifrostWorkReviewResolution()`. The client calls `Operations.ReviewResolutions.ResolveReviewAsync` with the decision ID, the expected work revision, `Failed` or `Cancelled` and a reason. The resolution is refused as ineligible when the visit has an effect case, a rerun or an effect transfer, and as a conflict when the latest launch is still open or the revision moved. It records the outcome and an action audit in one transaction, and the run takes the dispatch's failure or cancellation edge. A repeat of the same decision returns the first receipt.

The same issuer accepts cancellation before the first worker lease. Allocation migration 14 records whether an intent ever held a lease, including expired and released leases. Earlier rows have unknown lease history and require review. The stop retains the exact cursor state under the generation lock. A replacement uses the source visit’s input, executable, route, fairness key, effect identity and deadline. Its decision commits cancellation revision two and parent/root lineage with the new admission. A live cursor moves to the replacement. When the original cancellation has already ended its root run, the issuer creates a separate reserved scope from the captured cursor and leaves the original run terminal.

An authored cancellation successor owns its transition. A reviewed fork arm, including one stopped while running, can be rerun while its fork has not joined: the replacement takes over the arm and reaches the join in its place. Fork arms cancelled before their first lease, completed child calls, advanced cursors, superseded generations and historical cancellations without a retained stop cursor cannot use this path. A caller can inspect the work status, attempt history, cancellation audit and rerun lineage under its current grants.

Use `WorkflowEffectClaim.FromAttempt(context)` inside a supervised in-process job. It binds the
journal to the issued visit, work and lease. The journal rechecks the live owner and database time.
For single-attempt writes, reserve the per-launch budget with `DurableJobRoute.LaunchSpend`.
A custom `IWorkerEffectReconciler` alone leaves direct jobs on their original executor. Reserve each external write with `AuthorizeExternalAsync`, send once only on `SendAuthorized`
and record evidence with `ObserveAsync`. Keep ambiguous cases in review.

The worker effect journal gives each tenant, occurrence ID and item key one original visit owner. Claims from a different visit receive a conflict before the journal grants a send or starts a transactional effect. An exact original visit retry keeps the original effect case, first-send time and replay deadline. Historical competing cases remain available for evidence review and prevent further grants for their key. Workflow-terminal publication uses its own original anchor and prior-publication gate.


### Original Bifrost work history

Register `AddBifrostRetainedBifrostJournal<TAccess>(readOnlyDataSource, sourceSchema)`
for the original `bifrost_durable` inbox or an explicitly selected `bifrost_v3_*`
portable schema. Use a read-only source login. The host owns the persisted source
binding. Its access policy checks the current actor, tenant, source, pool and work
identity and grants action-audit reads separately. Use the same bound source
throughout pagination.

Read `IRetainedBifrostJournal.ReadHistoryAsync` with the original work ID.
Entries retain their original revision, event kind, state, attempt and timestamp.
Legacy and portable state codes follow the original schema. Portable rows also
carry failure and wait counts, the recheck time, deadline and retained permit.
Pass the last returned revision as the exclusive cursor. `HistoryExpired` reports
the source retention decision. Missing work and denied scopes return no page.
Use `ReadActionAsync` with the exact action ID for its committed actor, disposition,
revision and child receipt. Native allocation and attempt journals use their own
cursors.
### Worker-only admission and tenant headroom

Create one versioned input declaration with `RemoteJobInput.Create(jobKey, schemaId, jsonTypeInfo, validate)`. Register it with `AddBifrostTypedJobAdmission(input)` in a worker host. Resolve `GetRequiredKeyedService<IRemoteJobAdmission>(jobKey)` and submit the original request from `IssueWorkflowJobAsync` with a trusted tenant and actor. An HTTP host can pass the same declaration to `AddBifrostHttpJob(input, authorize)`. Both carriers check the input before admitting. When a validator changes, an authorized exact receipt lookup can still recover already committed work.

To commit a receipt together with an application record, resolve `GetRequiredKeyedService<IPostgresRemoteJobAdmission>(jobKey)` and call `SubmitAsync(transaction, principal, request)` with an open read-committed `NpgsqlTransaction` on the durable store's database. Bifrost runs the same input check, visit grant, payload equality, capacity and receipt rules on that transaction and never commits, rolls back or disposes it. A rollback leaves no receipt or work; a commit makes both records visible together. After the commit succeeds, call `result.Commit.AfterCommitAsync()` to deliver durable messages and wake dispatchers at once; if it is skipped, the durable message transport (or Wolverine outbox) still recovers the committed envelope. Hosts protected by an independent recovery session reject this path, and the raw `PostgresAllocator.RecordIntentAsync` and `AdmitAsync` calls apply no job input contract.

Set `WorkflowPendingLimits.RoutePerTenant` on a batch job route to reserve admission headroom for interactive routes in the same physical pool. The threshold applies to all pending reservations for this tenant, including interactive work. Local dispatch has the same behavior through `LocalPoolLimits.BatchPendingPerTenant`. The shared pool and tenant ceilings continue to apply.

Set `WorkflowPendingLimits.ClassWatermarks` to reject lower classes pool-wide before the pending pool is full, as `LocalPoolLimits.PriorityAdmission` does locally. With the defaults, batch work is refused once 90% of `Pool` is reserved and ordinary work at 95%, while interactive work can use the whole pool. The class comes from the run's work class when it has one and otherwise the route's `WorkClass`, and a refused request returns `Full`. The class selects the watermark and `RoutePerTenant` ceiling; it changes grant order only on a pool with `AllocationLimits.VirtualPriority`. A typed producer start that would pass the limit returns `Rejected(Full)` and leaves nothing behind. The fractions are not stored with the pool, so every dispatcher admitting to the same physical pool must configure the same watermarks.

Register `AddBifrostDurableTenantCounts<TAccess>()` only for principals authorized to read the entire tenant's counts across jobs in that physical pool. The in-process `IRemoteTenantCounts` and HTTP `BifrostClient.ReadTenantCountsAsync` use the same snapshot. `ReservedPending` counts unallocated reservations used by admission. The remaining fields count retained, allocated work once by its current status. Waiting includes provider-polled and timed external waits. A supervised retry moves from scheduled to due using the database clock. After a schema upgrade, unclassified counts unfinished allocations whose prior supervisor state cannot yet be established. An absent breakdown means the producer predates these fields. The producer classifies new work after all supervisor writers are upgraded. A retry of an older launch recovers the earliest recorded wait deadline for the same work and scope. A read does not reserve capacity. The census is pool-wide: it counts every job routed to the physical pool, so a ceiling for one job alone needs that job on its own physical pool.

For admitted work with an unresolved effect, register
`AddBifrostEffectReview<TAccess>()` with the durable effect journal and the current application
grant. The command checks the retained work, pinned visit and exact effect case inside the journal
transaction, including decision replay. Use that transaction to serialize mutable grant revocation
with the decision. An applied receipt can confirm success with the pinned typed result. A verified
exclusion can confirm failure. An unknown observation keeps the effect open. Each decision binds
a case revision and an action ID. Audit reads require a separate grant.

### Named dependency quotas

Declare a job dependency with `RequiresDependency("renderer")`. Configure the corresponding `DurableJobRoute.DependencyQuota` with maximum concurrent operations, burst capacity and starts per second. Each dependency shares one PostgreSQL-backed quota across its jobs, pools and tenant scopes within the same workflow document store. Distinct dependency names progress independently within the dispatcher's global CPU, provider, tenant and spend ceilings. The burst starts full and refills on database time. A lost launch response reuses the same reservation.

By default a parked external operation retains its named permit. For a dependency that limits active claims, set `ReleaseDependencyWhileParked` on that route. The next provider observation must reacquire one named permit and rate token. The supervisor continues to track the original external launch and its global spend/provider commitment through a confirmed stop or terminal result. Routes sharing one dependency must agree on capacity, burst and refill rate. Existing registrations that use the supervisor budget name as their single dependency continue to use the deployed supervisor limits.

Before starting a dispatcher that uses named quotas, the migration identity runs `MigrateBifrostWorkflowStorageAsync`. `LevelUp.Bifrost.Schema` owns `bifrost_allocation.dependency_bucket` and `bifrost_allocation.dependency_journal`. Grant the runtime its usual table DML privileges on the provisioned tables. Named-resource startup reads the quota table before listeners open.

To read the stored quota, call `GetBifrostDependencyQuotaAsync(key)`. To change it, register the replacement policy on a trusted deployment host and call `ChangeBifrostDependencyQuotaAsync(key, expected, replacement)`, or `ChangeBifrostDependencyQuotaAsync(key, replacement)` when you do not hold the old value; both record the replaced quota as `PreviousQuota` with `AdjustedAt`. The transaction refills the existing balance using the old rate, caps it at the new burst, and preserves live reservations. A retry retains that balance. Active visits adopt the stored limits on their next reservation. New dispatchers must declare the replacement limits. If a dispatcher stops during a claim-only wake, that wake consumes its start token and the temporary named permit expires with the claim. The external operation remains tracked separately until the provider confirms its outcome.

A supervised dispatcher can register `AddDurableWorkerScaling(physicalPool, tenantConcurrency, options)` for each pool that needs an adaptive claim target. The PostgreSQL demand source counts active leases, due work that can start and due work blocked by tenant slots or shared dependency credits in one database snapshot. The target respects the configured resource cap, step size, sustained demand and cooldown. Existing claims continue to settlement when the target falls. The deployment-wide poller limit still bounds pooled claims. Trusted hosts can resolve `IWorkerDemandSource` and the pool's keyed `IWorkerTarget` for the same gauge values.

A trusted host can choose the external policy separately for each work item of the same declared job. Register a `DurableExternalWorkBinding.Create(graphDigest, job, codec, select)` in the route collection's external-work bindings. The selector receives the original typed input and returns `DispatchExternalWorkOptions(lifetime, retainDependencyPermit)` or null to use the route default. A retained dependency requires a declared, configured named quota. The accepted visit stores that choice and fixes its external deadline from the allocator's database receipt. Restart, receipt replay and worker retry use the saved choice. A visit that expires before its first launch fails without reserving a provider or spending a start token.


Enable `SupervisorLimits.IncludeHandlerProgress` after every runner serving that budget can deserialize `IsolatedWorkerRequest.DurableProgress`. Each newly issued handler receives its allocator grant ordinal, prior failed launches, committed external observations and original external horizon through `JobAttemptContext.DurableProgress`. An earlier execution cutoff still governs the launch. A reclaimed lease can inspect the same live provider operation. Only a new authorized provider launch invokes the handler again.

The workflow storage migration owner provisions the dependency transition journal before supervisors start. The authenticated `dependency-history` route returns receipt-scoped current ownership and stored transitions in revision order. Old work reports whether recording covered its first launch.

### Minimum topology with supervision

By default `UseBifrostWorkflowSupervisor` refuses a host that also registers the worker role. The supervisor holds launch and stop authority over isolated workers, and step code running in the same process could reach it. The smallest supervised deployment is two replica sets built from one image, selected by configuration:

| Replica set | Roles | Replicas |
|---|---|---|
| Dispatcher | Dispatcher (durable) with `UseBifrostWorkflowSupervisor`, plus the coordinator and schedule roles if wanted | 1 or more |
| Worker | Worker | 1 or more |

Both sets use the same PostgreSQL connection and run `MigrateBifrostWorkflowStorageAsync` from one of them, or from a separate migration job, before either set starts listeners. Without isolated supervision a single host may run every role.

### In-process worker on a trusted host

When every bound handler is trusted to share the supervisor's process, one host can run both roles. Bind the handlers with `AddBifrostDurableWorker`, call `AddBifrostInProcessWorker`, register the worker role, and then call `AddBifrostWorkflowSupervisor` (or `UseBifrostWorkflowSupervisor` on `WolverineOptions`):

With `AddBifrostManagedRecovery`, the standard registration uses the host's managed gate and durable launch assignment. No local recovery adapter is needed. Configure an independent high-water store shared across replacements. Set `ManagedRecoveryOptions.RequireSharedHighWater` to refuse a replacement that cannot confirm the existing epoch independently. The launcher checks the issuing epoch, the restore mark and the current claim before running trusted code. It stages output under the managed epoch lock and verifies the result under the issuing epoch. A claimed stop requires the current lease. A retired stop requires durable retirement evidence. Stop can use a newer epoch to retire older work. Keep provider writes behind their own effect boundary. Leave isolated code outside the coordinator.

<!-- snippet: durable-in-process-worker -->
```csharp
var schemas = new DurableWorkflowSchemas { Documents = "documents", Messages = "messages", Queues = "queues" };
builder.Services.AddBifrostDurableWorker(Documents.CompiledService.Worker, activation, activation.Workers, json)
    .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();
builder.Services.AddBifrostInProcessWorker();
builder.Services.AddBifrostDurableWorkflow(connectionString, schemas, coordinator, dispatcher, worker);
builder.Services.AddBifrostWorkflowSupervisor();
```

- Each launch runs under its own cancellation. It ends at the request's execution deadline, when the supervisor stops the launch, or at host shutdown.
- The supervisor still reserves CPU slots, provider permits, spend and any dependency quota of the route for every launch.
- Running launches are held in memory. Each completed output is written to `bifrost_allocation.in_process_launch_output` before the supervisor sees it, and kept until a day after the launch's execution deadline. After a restart, a completed launch still reads as succeeded and its output is collected without running the handler again. A launch that was still running reads as missing, and the supervisor starts it again under the same effect ID, so handlers must still be idempotent on `JobAttemptContext.EffectId`. Run `MigrateBifrostWorkflowStorageAsync` after upgrading to apply the latest schema migrations.
- Register an `IWorkerEffectReconciler` and an `IDurableResultReader`, as for any supervised host.
- Jobs routed with `AddBifrostIsolatedWorkerLauncher` keep their own launcher. The supervisor checks each result with the launcher that ran it when that launcher implements `IWorkerArtifactVerifier`, and with the host's verifier otherwise. To verify routed results that way, register your own `IWorkerArtifactVerifier`, before or after `AddBifrostInProcessWorker`. The in-process launcher still verifies its own launches.

### Place trusted and isolated jobs from one catalog

Use `AddBifrostWorkerPlacements` in a durable coordinator after registering storage, routes, limits, the result reader, effect reconciliation and any recovery session. A ServiceDefaults host can call it directly. The registration includes the workflow supervisor. Pass the complete service and its current activation, including the isolated executables.

Pass the application's generated JSON context or its JSON options. The `bindStatus` callback binds the status handler with `For(...).Use<StatusHandler>()`.

<!-- snippet: durable-mixed-placement -->
```csharp
builder.Services.AddBifrostWorkerPlacements(service, activation,
    [
        WorkerPlacement.Trusted(new("status", 1)),
        WorkerPlacement.Isolated(new("ocr", 1), new() { Tenant = tenant, WorkerIdentity = "restricted-ocr" }),
    ],
    serializers, bindStatus, polling);
```

Every placement goes through the supervisor, even a trusted job that could run as a direct step. The registration refuses a second direct executor. This keeps epoch checks and the on-demand dispatcher on the same execution path.

For all-local execution mark every job trusted and bind every handler. For all-isolated execution mark every job isolated and pass null for the callback. Only explicitly trusted handlers enter the host. Do not register other worker launchers or a second supervisor. This API accepts one activation. Every version of a given job name must share its launcher because the supervisor routes by name.

For any isolated job, register a singleton `TrustedWorkerRunner` with the workload store, a separately provisioned ledger, a backend and `PinnedWorkerIsolationDeployments.LoadAsync` using the operator-approved manifest SHA-256. Register a separate `IWorkerArtifactVerifier`. The host verifies the placement, routes, activation, executable, restricted identity and recovery session before polling. Managed local execution uses the existing managed gate. A protected session requires exclusively isolated handlers and an independent runner cluster. A missing pin or an incompatible recovery profile stops startup. A replacement needs the same activation, approved manifest and durable stores. Reconcile the restore mark and independent floor before resuming intake.

### Health checks

`AddBifrostDurableHealth` on an `IHealthChecksBuilder` registers one check named `bifrost.durable` by default. It opens a read-only transaction and reports:

- `storage`: `reachable`, or `unavailable` with status Unhealthy when PostgreSQL cannot be reached or a store schema is not recognized.
- `store.<name>`: the migration state of each store the host requires. Any state other than `current` is Unhealthy, because the host refuses to start until an operator migrates.
- `listener`: `listening`, `reconnecting` (Degraded: dispatchers fall back to polling until it returns), or `not-started`.

The check never writes and takes only shared advisory locks. While an operator migration holds a store lock, the check waits and reports Unhealthy when its timeout (5 seconds by default) elapses.

### Isolated worker launchers

Every launcher call receives the stored launch: `LookupAsync(IsolatedWorkerLaunch, ct)`, `StartAsync(IsolatedWorkerLaunch, SupervisedClaim, ct)` and `StopAsync(IsolatedWorkerLaunch, IsolatedWorkerStop, ct)`. `IsolatedWorkerLaunch` carries the exact `IsolatedWorkerRequest` the supervisor stored and the provider's `ExternalReference` (at most 512 UTF-8 bytes, reported from a start or lookup and kept with the launch across dispatcher takeovers), so a launcher needs no launch-to-job table of its own. `IsolatedWorkerStop` carries the live `Authority` and the recovery `Epoch` when there is one; a stop without authority is a retirement (`Retired`). The supervisor refuses to send an epoch to a launcher that does not enforce it.

The supervisor bounds each launcher call with `SupervisorLimits.LauncherCallTimeout`, which must be below half the heartbeat lease. A launcher can declare its own bound with `IIsolatedWorkerLauncher.CallTimeout`, under the same ceiling; the supervisor refuses a larger value when it is constructed. Keep the launcher's own provider timeout below that bound, so the provider call ends first. A start that throws or hangs keeps the claim and is looked up on the next advance; an `Unknown` lookup releases the claim and is rechecked after a backoff that starts at one second and doubles to one minute. One slow or failing launcher never stops the hosted poll or the other claims in it.

A launcher that cannot start now, for example because its provider is rate limiting, returns `IsolatedWorkerObservation.Deferred(retryAt, reason)` from `StartAsync`. The launch closes with nothing held, its dependency token is refunded and the attempt is not spent; the work starts again at `retryAt`. A retry at or past the external deadline fails the work with `DeferredPastDeadline`. A provider call that takes longer than the call bound runs in the background: `StartAsync` reports `Running`, and a later `LookupAsync` reports the refusal as `Deferred(retryAt, reason)`. The supervisor accepts a lookup deferral only while the launch has no provider identity (no stored `ExternalReference` and none in the observation) and is not in an external wait, with the same refunds. A deferral without a time, or from a launch that has a provider identity, is read as `Unknown`.

A job handler defers itself by throwing `JobDeferredException(retryAt, reason)` (reason 1 to 256 characters). It must have made no external change that must be kept. On the in-process worker (`AddBifrostInProcessWorker`) the launch reads as deferred and closes as above. The local workflow runner frees the pool place, waits until `retryAt` and runs the step again without counting an attempt, and `LocalHandlerRetry` never retries a deferral. In an out-of-process isolated worker, `DurableWorkerHandlers.InvokeAsync` passes the exception through, and the provider's `IWorkerIsolationBackend` reports `IsolatedWorkerObservation.Deferred(RetryAt, Reason)` with the current recovery epoch and no external reference. `TrustedWorkerRunner` and its HTTP endpoints carry the deferral to the dispatcher unchanged, from a lookup and from a start that the backend refused before acceptance.

A dispatcher host can route jobs to different launchers with `services.AddBifrostIsolatedWorkerLauncher(jobName, factory)` (or the generic `AddBifrostIsolatedWorkerLauncher<TLauncher>(jobName)`). A launch uses the launcher registered for `Executable.Job.Name` and otherwise the host's default `IIsolatedWorkerLauncher`. Each routed launcher must enforce launch authority, and the recovery epoch on a recovery-protected host.

A launcher chooses between `Failed` and `Unknown` as follows. `Unknown` keeps the reservation and looks again later, until the external deadline. At the deadline the supervisor stops the launch whatever it last observed. If the stop is not confirmed the work ends `ReviewRequired`; if it is confirmed, the route's `ExternalDeadlineOutcome` decides: `Review` (the default) sends the work to review and `Fail` fails the step with `ExternalDeadlineElapsed`. `Failed` makes the supervisor stop the launch; once the stop is confirmed with its actual spend, the worker effect reconciler decides. When it reports the effects safe to retry, the attempt fails and a new launch with the same effect identity starts after the authored delay while attempts remain and before the external deadline, and the last attempt ends the work `Failed`. Otherwise the work ends `ReviewRequired`.

A job can declare a standalone retry limit with `RetryDurableStandaloneAttempts(maxAttempts, delay)`. The limit includes the first attempt. The dispatcher pins it with the invocation. The supervisor requires confirmed termination and application evidence that the previous effect can safely be retried. An unknown effect goes to review. Existing standalone declarations execute once, and workflow dispatch nodes keep their authored policies.


Set `DurableJobRoute.SerializeRenewalWithDependency` on a named quota route to use the original work inbox lease-renewal rule. A live keyed supervisor lease waits for the selected physical resource before extending its expiration. Other work can renew while that resource is busy. If the lease expires first, the old owner loses authority. Admission pins this choice to the visit, including its later retries. Routes use independent lease renewal by default.

For a handler that explicitly yields, pin a deployment policy identity in `DurableJobRoute.HandlerReentryPolicy`, bind separate first and resume callbacks with `BindResumable`, and register an `IWorkerHandlerReentryPlan` as the trusted effect plan. The policy interprets a verified, successfully completed typed output as either the final result or a recheck. An in-flight provider observation continues to poll the existing launch. A recheck requires the admitted external horizon.

Before issuing each new isolated launch, the dispatcher checks the original effect identity, current claim and deployment policy. A protected host also revalidates the independent artifact registration. Implement `CanResumeAsync` as a read of authoritative effect evidence. Reject ambiguous or revoked authority. Bind the resume callback to observing the existing external operation. A declaration of a wait does not grant permission to send the first effect again.

An operator can bound the remaining time allowed for a new request with `AllocationLimits.MaximumAdmissionWindow`. Configure the same positive value for all routes sharing the pool. When receipt retention is finite, it must cover the window. The pool checks database time after acquiring its admission lock. An expired new visit returns HTTP 410. A new visit beyond the configured window returns HTTP 422. Authorized repeats of an existing receipt retain their original identity. Pools that omit the bound continue to cover the accepted request deadline.

### Sharing queue work across callers

Use `WorkflowEffectJournal.SubmitSharedAsync` on a trusted adapter after authorizing access to the logical queue. Supply a principal with one authenticated tenant claim named `tenant`. Submit the same canonical request bytes on each retry. The first transaction pins the partition, deployment, retention and attempt limit. A conflicting payload fails even when its partition or deployment differs. All writers must use the same workload store.

Persist the returned command ID with the job. Use `ClaimSharedAsync` before an attempt. Only a receipt with an owner token grants completion authority. Keep that token private. Attach other callers with `WaitForSharedAsync` and a cancellation token. A successful caller retrieves the payload by command ID with `ReadSharedResultAsync`. The result and terminal reference commit together. Choose a retention window longer than the maximum redelivery and result retrieval time. Run `PruneSharedAsync` per queue to remove expired commands and their results.

The command claim coordinates competing callers. External sends still require `AuthorizeExternalAsync` and a registered protection policy. Persist the send intent and use the journal case ID as the provider key. A timed-out send can have taken effect. Use `SharedCommandFailure.Unknown` in that case. The next claim after a lost lease moves the command to review. Call `ConfirmedNotApplied` only after authoritative exclusion of both a prior write and delayed delivery. A permanent rejection ends retries. Preserve the original effect case and the provider receipt for review.
