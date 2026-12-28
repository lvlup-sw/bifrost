# On-demand .NET hosting

Use one lifecycle controller for each deployment. A controller may ask for a start or record a stop. PostgreSQL decides when an item is eligible. Only the .NET kernel can grant a claim, advance a workflow or authorize an effect. The controller is outside that failure domain and has an independent schedule.

This is an opt-in deployment mode. Keep the resident host until the [qualification checks](../architecture/benchmarks/2026-12-26-suspension.md) pass for your workload. A platform must be able to restart the host after losing **both** its last notification and its alarm.

## Register one deployment

1. Apply the allocator, workflow and effects migrations with a deployment identity. Workflow migration `20261226000012_OnDemandWakePlan` installs the primary read. Apply the scheduler migration only for a scheduled deployment. Leave DDL credentials outside the serving process.
2. Register the embedded PostgreSQL workflow host or the server, its jobs, routes, recovery policy and the usual preflight. Use a single workload store. The deployment woken by the controller must serve every routed pool. A submit-only coordinator needs its dispatcher in that deployment. Supervised pools need a polling policy and a dispatcher for each current and retained activation. A dispatcher pinned to one deployment serves only that deployment. An unpinned dispatcher can serve retained versions of its own graph. Register `AddBifrostOnDemandHosting<TController>()` from `Bifrost.Durable.Hosting`. The adapter implements `IWorkflowHostController`. See the [compiled example](../../tests/Bifrost.Scenarios/GettingStarted/DurableJobs.cs).
3. Use the PostgreSQL inbox and outbox for embedded deployments. A pending cross-domain transfer needs its resident relay. Keep Quartz and schedule retention in a resident process. An on-demand schedule needs the PostgreSQL journal and `AddBifrostPostgresScheduleDelivery` on the same data source and recovery session. The host reconciles up to 64 due schedules per turn with the primary clock and the same schedule runner as Quartz.
4. Track **every** custom inlet with `using var activity = drain.TryBeginActivity()`. If the result is null, return a retryable response before accepting anything. Keep the handle through the receipt commit and response decision. Include a durable deadline, external signal or explicit operator action for every wait. A custom background service with no durable restart path must remain resident.
5. Require the controller's current generation, current schema, bindings and recovery fence before reporting readiness. Preserve the stable operation key across attempts. Use a separate attempt identity and authorize mutations at execution. If the provider might have accepted a write, reconcile or ask for review. A timeout, a new lifecycle generation and an expired lease each leave that ambiguity in place.

The defaults are 30 seconds quiet, 5 seconds kept warm before an imminent deadline and 5 seconds for the handoff. Tune them with measured startup and arrival distributions. The interval is an eligibility check. A busy host, an unavailable primary or a failed fence may keep the process alive longer.

Migration `20261226000012` installs the wake reader without adding a table, column or index. PostgreSQL can keep the existing workflow run heap. Even when capacity is full, the reader checks pending admission deadlines through the pool queue and the workflow primary key. A malformed pending deadline prevents suspension. Measure the read on the largest pools that share this deployment, including the case with no free slots. Read cost grows with the number of waiting entries in the physical pools.

Drain the direct owners before changing a pool to supervised or carrier execution. Recover expired direct leases in direct mode first. The new host refuses startup while its service has a matching direct lease. It can free an orphaned slot under the recovery fence. It leaves another service’s matching leases alone. Keep a single execution mode per service and pool throughout the change.

Verify a restorable backup before migrating. Check the migration history and compare all original columns on the clone, including staged dispatches and live leases. Reapplying version 12 should report the store as current. For a hosting rollback, run the same schema and application in resident mode. There is no in-place database downgrade. Restoring an older backup requires the recovery fence and reconciliation of any work accepted since that backup.

## Handoff and recovery

| Boundary | Required behavior |
| --- | --- |
| Ingress | Verify origin, signature, size and scope. Persist a stable source ID, event type, digest and bounded input before responding. Reject conflicting duplicates and overflow. Write the application receipt and workflow input in one PostgreSQL transaction. Return the same receipt key only after commit. |
| Quiet host | Read a fresh generation ticket. Pause admission if the activity version still matches. Wait until all relevant work is durable. Before submitting a decision, a failed sample or expired ticket releases the pause. |
| Primary sample | Resolve the complete registered scope and use one fresh primary statement. Keep the read outside any caller transaction. Include null readiness, leases for this service across owners, orphaned slots, capacity, outstanding carriers, retired launches, unstamped settlements, messages, relays, batch work and enrolled schedules including held successors. An incomplete or unavailable read prevents suspension. A ready plan stays warm. |
| Scheduled or idle | Subtract elapsed sample time. Commit the remaining delay or explicit absence of a deadline under the ticket. Pending input or a concurrent hint invalidates the candidate. Only a fresh candidate may postpone or clear an alarm. |
| Acknowledgement | Begin irreversible drain and request application shutdown. Preserve any arrivals during final drain. Observe actual exit, then recheck. On an ambiguous reply keep admission closed. Retry the exact ticket and delay until a committed stop or definitive rejection. Only a rejection permits resuming. An external shutdown always drains. |
| Alarm, hint or repair | Re-read the primary. When a process is missing, start only for ready work or pending input. Coalesce concurrent starts, back off failures and wait for generation-specific application readiness. Recheck time and ownership under normal claim locks. |

Successful progress assumes an enabled deployment, time advancement, eventual primary access, recurring probes, a valid recovery fence, startup, capacity and fair service. External waits and operator holds can remain indefinitely. A database outage or missing service has no finite recovery bound. A PostgreSQL notification is only a latency optimization.

A pool timer that fires while paused keeps its sweep until the same decision resolves. Rejection resumes the sweep. A committed stop transfers the obligation to the next host.

An occupied slot without a matching running work item and lease expiry requires an immediate sweep, even when the pool is full. The first recovery page returns that capacity without replaying a settled step. A live slot belonging to another service remains that service's responsibility.

### External writes from a supervised .NET job

Declare `JobRecovery.Reconcile`, register the supervisor, a custom `IWorkerEffectReconciler` and
`AddBifrostWorkflowEffects` with the exact tenant and destination. Reserve the supervisor's per-launch
budget explicitly with `DurableJobRoute.LaunchSpend` on single-attempt writes. Registering a
reconciler alone leaves direct jobs unchanged. Treat `Unknown` as review. Jobs in the same physical pool share
the supervision requirement. Keep replay-safe reads on a separate pool if they need direct execution.

Inside the typed handler, derive `WorkflowEffectClaim.FromAttempt(context)`. A local runner, a direct
job and a remote request lack this authority. Never serialize a lease, accept a lease from a Worker
or substitute a launch ID for it. After the last provider read, construct one `WorkflowEffectIntent`
per stable `(context.EffectId, item)` and bind its digest to the exact destination and request. Only
`SendAuthorized` from `AuthorizeExternalAsync` permits a single send. Use a zero replay window
unless the destination supplies a stronger contract. Pass the case ID to an idempotent destination.

Check the result with a trusted verifier and commit `ObserveAsync` with the original case revision.
A crash after reservation, a lost response or an expired lease leaves an unresolved case. A prior
reservation cannot imply that the request reached the destination. A timeout cannot prove absence.
Keep the operation in review until there is conclusive evidence. A disable cannot recall an in-flight send.

## First adapter on Cloudflare

Compose `createCloudflareHost` from `@lvlup-sw/bifrost/cloudflare` in one SQLite Durable Object per deployment. Supply its storage, Container, private port, uncached query, synchronous kill switch, launch preparation and exit observation. A query stops after `queryMs` (10 seconds by default) and a preparation after `readinessMs`. Each gets an `AbortSignal`: close the connection when it aborts. Give the Container its generation via the environment. Install private bindings before launch. Never expose the raw port. Route authenticated calls from the process to `ticket` and `suspend`. Protect all other calls with `isCurrent`. Return the generation in `bifrost-generation` on a successful `GET /bifrost/ready` and `POST /bifrost/ingress`. The latter must also echo the committed `bifrost-receipt`.

Forward verified events with `accept`. Call `probe` after acceptance, on the Durable Object alarm and from an independent scheduled Worker even when the Container is absent. A failed exit monitor or exhausted alarm retries must leave the scheduled path intact. The portable defaults bound pending input to 64 records of at most 96 KiB each and retain 4,096 keys. Completed keys expire after 72 hours. Keep the PostgreSQL deduplication horizon at least as long as the longest upstream redelivery period. Pending records never expire. Page through cleanup without starting the Container. A failed forward retains the delivery and advances a durable cursor so the next page gets a turn even after eviction. Alert on the oldest outstanding item, including a repeatedly rejected receipt. Resolve it through the same operation key.

Install [the fixed probe](../../scripts/install-wake-probe.sql) from a privileged deployment session. Pre-provision an unprivileged `NOLOGIN` function owner and a dedicated `LOGIN` reader without memberships, schema creation or application data privileges. The installer must be able to assume both roles. Use a single deployment per wrapper. Supply every physical pool, every internal queue, the schedule service and the supervisor budget. For embedded hosts set `service` to the exact `DurableWorkflowSchemas.Documents` value, including any suffix. Set `calendar` to the registered schedule service key. These names can differ. Pass an empty string for either optional value only when the deployment omits that feature. A mismatched budget can hide a retired launch until the next unrelated wake. For a server the service key is the empty string. For each physical pool supply the claimant’s execution limits from `AllocationLimits.Pool` and `PerTenant`. The stored `workflow_capacity` and `workflow_tenant_capacity` govern the pending queue. Using them can strand eligible work or repeatedly wake a full pool.

Include the embedded control pool `__kernel_ctrl:<service>`. Both limits equal the larger of 128 and the configured maximum in flight. That maximum comes from explicit kernel options, then the polling policy’s `MaxOwned`, then 128. A server uses its default and additional lanes. For server leases below two seconds pass `-v checkpoint_grace_ms=<milliseconds>` with `StepLeaseDuration` in milliseconds (minimum 250, default 2000). A checkpoint committed before dispatch becomes recoverable at its update time plus this grace. Only the server probe owner needs access to the checkpoint columns. Reinstall the wrapper when the catalog, limits or lease change. Compare it with the host at capacity, after one slot frees and with a parked run. A stale scope can return a plausible future time while work is already due.

```sh
psql -X -v ON_ERROR_STOP=1 -v owner=orders_probe_owner -v reader=orders_probe \
  -v service=orders_docs -v queues='{bifrost_workflow_admit}' \
  -v limits='[{"pool":"orders","slots":8,"per_tenant":4},
              {"pool":"lookup","slots":2,"per_tenant":2},
              {"pool":"__kernel_ctrl:orders_docs","slots":128,"per_tenant":128}]' \
  -v calendar='' -v budget='' -f scripts/install-wake-probe.sql
```

Reapplying this script is safe for the same two roles. It refuses stale or delegable grants on
the wrapper, a reader with application schema or table access, and roles that can create application
objects. During rotation revoke the old reader's function and schema grants before installing a new
reader. Run this on a dedicated workload database and audit additional functions available to `PUBLIC`.
Verify that the old credential can no longer execute the wrapper before changing scope.

Connect directly to the primary over verified TLS. Disable query caching. Grant the Worker only the reader connection. `SELECT wake_after_ms FROM bifrost_probe.read_wake_plan_v1()` returns one text column. Zero means ready and a positive value is the delay in milliseconds. Only an explicit null means idle. Missing rows, exceptions and malformed results are unavailable. Compare the wrapper with the in-process scope after each deployment change. Treat a missing, incomplete or stale scope as a release blocker.

## Typed private handlers

Handler placement is independent of host lifetime. A resident process can use Fetch. An on-demand process can keep all handlers local. See the [embedded and server bindings](../../src/Bifrost.Server/README.md) and [typed Fetch API](../../contracts/sdk/README.md). Match the tenant, deployment, protocol capabilities and pinned schema digests. Keep lease keys separate from transport keys.

Use a private Worker service binding. Authenticate discovery and each bounded single-attempt request. For execution the signed query includes the binding and a stable digest of the allocator lease. The Worker reserves that lease for the attempt. A fresh callback token cannot cause a second execution. A new lease can run after recovery. Use `reserveFetchAttempt` over a separate shared Durable Object for replay protection across replicas and key rotations. Embedded hosts accept direct idempotent jobs with no callbacks. Avoid mixing them with supervised jobs on the same physical pool. Signed memo and effect callbacks require Bifrost Server. Restrict them to the live host, enforce attempt and expiry there and test callback reentrancy. Before checking the effect ledger, the host closes callback admission and waits for accepted writes to commit or roll back. Record the external destination and opaque permit alongside the request digest. Retry a lost observation using the exact permit, outcome and evidence. A reopened send has a new permit. Unsupported sessions, metering or callback requirements fail registration. Keep provider writes behind an independently authorized boundary. Changing transports does not make a non-idempotent operation safe to repeat.

## Rehearse before switching traffic

- Run the [formal and live replay suites](../../verification/distributed-workflows/README.md), packaged SDK tests and local workerd. In a separate test account replay the same loss and restart schedules against real bindings, Container networking and alarm storage. Use synthetic events and simulated provider writes.
- Alert on missed scheduled probes, failed primary reads, overdue deadlines, prolonged startup, pending receipt age or saturation and repeated generation rejection. Check a fresh probe after deployment, forced eviction and network repair. Measure both warm and cold distributions, empty-day starts and total cost including unsuccessful attempts.
- To recover, close intake and mutation authority. Fence the generation, stop the old process and inspect outstanding or ambiguous launches. Preserve pending deliveries and receipts. Start the same binary against current storage in resident mode without `AddBifrostOnDemandHosting`. Keep the binding and generation checks at ingress. Reconcile the current primary and replay pending deliveries by key. Verify committed receipts, due claims and the absence of stale writes before reopening.
- A database restoration also needs the installation's recovery procedure and a new authoritative epoch. Quarantine old launchers and credentials. Reconcile external outcomes before issuing new permits. Process restart alone cannot fence a restored database.
