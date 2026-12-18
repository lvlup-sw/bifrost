# Deploy producer delivery, runtime calendars and operations reads

Use the [two-tenant import](../../samples/operations-capacity/README.md) to rehearse the changes. Keep the independent recovery database and its fencing checks in place. None of these adapters requires a broker on an API writer.

## Prepare and migrate

1. Back up the workload database and verify recovery. Record current schema targets, queue depths, oldest pending times, in-flight deliveries and active calendars. Stop new registrations. Drain hosts that initialize the previous allocator and scheduler. They refuse an unknown schema on restart.
2. Install the matching `LevelUp.Bifrost.Schema.Tool`. Set `BIFROST_SCHEMA_CONNECTION` from the deployment secret for each selected store. Review both plans. The commands below target the revisions in this change. Use the normal schema process for earlier prerequisites.
3. Apply the allocator first, then the scheduler. Check for a current state with no pending migrations. Keep a copy of the applied targets with deployment evidence.

```bash
bifrost-schema plan allocator
bifrost-schema plan scheduler
bifrost-schema apply allocator 20261204000048_LastClaim
bifrost-schema apply scheduler 20261204000014_CalendarReplica
bifrost-schema status allocator
bifrost-schema status scheduler
```

Allocator 47 adds nullable worker attribution to the attempt log. Allocator 48 records the most recent lease grant on the intent, including batch claims without a physical attempt row. A renewal with the same lease ID leaves this timestamp alone. Scheduler 12 stores runtime requests, 13 adds ownership and successor indexes, and 14 adds observation time and replica names. Historical observations can lack attribution. Set a distinct non-sensitive Npgsql application name on each replica.

Provision optional tables once with a deployment account. Keep schema changes out of the runtime account. Install the [EF producer](../../src/Bifrost.Durable.EntityFrameworkCore/README.md) with `ProducerStore.InstallAsync` on every selected tenant store. Install the [delivery worker](../../src/Bifrost.Durable.RabbitMQ/README.md) with `DeliveryWorker.InstallAsync` before enabling consumers. Predeclare durable queues. Grant the application roles only the required schema usage, table and sequence operations. Validate the grants by running an actual command and settlement as the runtime roles.

## Enable one tenant

- Resolve the authenticated tenant from the host's trusted configuration. Use one transaction, one connection and one outbox owner. Reuse a command ID only for retries of that command. A lost response calls for reconciliation against the primary. Verify the generated application key and outbox row before starting publication. Use the explicit producer transaction or the single-resource `ExecuteInScopeAsync` path for workflow starts, completions and calendars.
- Configure compiled templates and grant `bifrost.calendar` with the exact service/template value. Supply a request ID, expected version for changes, activation instant, time zone and JSON input. Reuse the request ID on an uncertain response. Invoke `RuntimeCalendarReload.ReloadAsync` on configuration changes. Inspect every returned receipt and reconcile conflicts before updating the next revision.
- The default is `QueueAll`. Use `SkipIfActive` to reject ticks during an unfinished run. Use `KeepOnePending` to retain one successor. A coincident initial and calendar tick produces one occurrence. Catch-up after downtime is a separate policy. Poll the journal between ticks. A parked, retrying or review-bound run retains ownership. An expired lease alone never proves completion. Pausing stops promotion and does not cancel a running job. Drain active work and inspect pending history before replacing or removing a calendar. Cancellation must reach a terminal outcome. A late notice for a previous run cannot release a newer owner.
- Start the publisher with an explicit destination allowlist. Reconcile the earliest outstanding sequence for each ordering key, receiver effects and inbox IDs. An uncertain broker confirmation permits redelivery. A receiver must deduplicate by delivery ID before acknowledging a message. For external effects, pass the same identity to the external provider.
- Correct the cause of quarantine before calling `DeliveryWorker.ReleaseAsync` with a reason, a matching tenant, a name identifier and `bifrost=delivery.release`. Check the release audit and the original delivery ID. Never delete a head row to free its successors.

## Serve and reconcile observations

Apply allocator migration `20261217000050_OperatorQueues` before you install `OperationsStore`. The migration adds the run index tables and their triggers to the allocator schema. The installer enrolls the service, locks the workflow run records and adds existing runs to the index. Schedule a maintenance window for large databases. The writing role needs access to the index as the triggers run with caller privileges. The run index covers the run records of hosts that set `UseWorkflowKernel = false`. A historical completion can have an unknown finish time or origin. Use `DescribeStartAsync` in the original transaction to record trusted automation or manual origins. Keep business payloads, personal data and secrets out of tags. Retired rows support snapshot paging. This release has no automatic pruning job. Monitor storage and only purge retired versions during maintenance after stopping reads, finishing open transactions and letting every five-minute cursor expire. Retain live versions.

Share the same 32-byte secret and document schema across replicas. Keep the secret outside the repository. Rotating it invalidates outstanding cursors. Configure the publisher map with trusted tenant data sources for outbox reads. Enable authenticated middleware before mapping routes.

```csharp
var operations = new OperationsStore(source, documentSchema, cursorKey, publisherStores);
app.MapBifrostOperations(operations);
```

The caller needs a single tenant, a subject or name identifier, and `bifrost.operations=read`. Fleet totals also require `bifrost.operations=fleet`. Enable `BifrostInspectorOptions.EnableOperations` only on the authorized host. A cursor belongs to the same actor, tenant, query and sort order. Restart at page one after expiry. Compare `ObservedAt` with the current time. Treat unknown as unavailable evidence. A provider retry time can be unknown when concurrency is exhausted. Event receipts report admission for each target. Run the event worker described below for deferred targets.

### Additional operations views

- Run `InstallJobsAsync` once in the host schema. The writer calls `DescribeJobAsync` with the admission transaction, tenant, invocation ID, job name and up to 14 `app:` tags. The store derives `sys:definition=` and `sys:pool=`. Keep pool and job names suitable for operators. Search in Inspector or call `SearchJobsAsync` with required tags. The result is a historical admission. Use its invocation ID with the `Operation` view for current status. Jobs without an annotation do not appear. Retain admissions for at least the cursor lifetime.
- Run `InstallEventsAsync` during the upgrade to schedule existing deferred receipts. Before enabling retries, ensure the original callback persists enough data to reload each operation. In a background worker call `RetryDeferredAsync(tenant, delay, admit, token)` for each configured tenant. A call locks one due event, skips busy rows and retries only deferred targets in the same transaction. Return a decision with the original operation ID and target. Reject expired operations with a reason. On false or failure, back off before polling again. Alert on repeated failures. Duplicate submissions return the original receipt. The `Event` view shows the latest committed decisions.
- Share one `OperationsStore` per host. For dashboards request `CapacitySample` with pool and optional fairness key. Concurrent readers share a measurement per tenant, pool and key for one second from the start of the read. Check `ObservedAt`. Use `Capacity` for a fresh read. Back off on HTTP 429 at 1,024 concurrent selectors. Samples are local to each replica.
- In Kubernetes expose the pod name through the downward API (`metadata.name`) and set the Npgsql application name for scheduler, publisher and worker connections. Configure every operations replica with the same trusted tenant-to-store map. Use `Outbox` for the caller's tenant. To drill down across stores grant `bifrost.operations=fleet-tenant` separately and request `FleetTenant` with the tenant in `key`. A fleet totals grant alone cannot read another tenant. An unmapped tenant reports unknown. During a rollout compare results across replicas after pausing writers. An empty pending count can coexist with active or quarantined deliveries.

Before expanding, match capacity counts and oldest waits against committed intents. Match each occurrence ID to its work ID and check publisher, worker and terminal evidence. Compare fleet totals to the sum of tenant stores during a quiet interval. The stores are read independently. Stop expansion if identities diverge, blocked work grows without explanation or the oldest pending time advances without settlements.

## Roll back

Stop new registrations, writes and publisher claims. Allow in-flight settlements to finish under compatible binaries. Keep the command log, ordered deliveries, inbox, calendar versions, ownership and recovery records intact. Turn off the Inspector option and unmap the operations endpoints. Leave the index trigger installed while compatible writers continue. Disable the optional integrations on the upgraded host and resume only after reconciliation. The older binary can read default calendar history but refuses initialization against the upgraded allocator. A binary downgrade requires a verified compatible backup and a reconciliation plan for all later writes. Never edit migration fingerprints or clear active owners by hand.
