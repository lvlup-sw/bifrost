# Strategos Durable

The PostgreSQL allocator records immutable dispatch intents, enforces pool and tenant capacity, retains receipts, and fences revisioned outcomes to the current worker lease or operator decision.

Provision the allocation schema with `PostgresAllocator.InitializeAsync` before starting listeners. Each call accepts the active `NpgsqlTransaction` owned by the host. Commit the intent with workflow state and the request message. Commit admission with the workflow receipt link. Commit outcomes with their continuation notice. An exception leaves the decision to roll back with the transaction owner.

Use PostgreSQL read-committed transactions. Callers adding more than one visit to a transaction must acquire generation scopes and pools in a consistent order and retry the whole transaction after a database deadlock. Retained receipts and decision revisions can be recovered after the admission deadline. Set `AllocationLimits.ReceiptRetention` when admitting a request to give its receipt and payload a finite replay window. After the cutoff, call `PruneReceiptAsync` for closed work. The allocator removes the payload, reports `AdmissionStatus.Pruned` on an exact replay, and keeps a tombstone and outcome history to prevent duplicate allocation. Receipts without a replay window remain available indefinitely.

Use `AdvanceGenerationAsync` for dispatch generation changes when the host must stage outcome notifications. It returns the revisions of any allocations retired by the generation advance. Supersession and operator cancellation release allocation capacity and fence later worker outcomes. The host must separately account for external writes already in progress.

For deterministic fault injection, supply an `ITransactionObserver` from Strategos Testing. The allocator observes named DML statements after their writes have completed, while the caller can still roll back. The host owns the begin/commit checkpoints and the notifications written in the same transaction.

The operator from a host registered with `AddStrategosWorkflowEffects` can read a committed decision with `WorkflowEffectJournal.FindDecisionAuditAsync`. Authorize the operator for the exact visit before calling it. The audit returns the evidence captured at the decision revision and the original receipt.

## Host registration

Call `UseStrategosDurableWorkflow` with the shared PostgreSQL connection and the compiled roles in the host. Register the activation catalog and dispatch routes for a coordinator. Register the pinned result reader for a worker. Select the deployment profile with `AddStrategosHostProfile`.

Pass the compiled dispatcher manifests for the active and retained graphs to `DurableDispatchRoutes`. If a job declares `KeepReceiptsFor`, the route must meet that minimum at PostgreSQL precision. Leave `AllocationLimits.ReceiptRetention` unset to retain the receipt indefinitely. Scheduled routes use the same validation.

Both schedule journals use `WorkflowScheduleLimits` for calendar registration and pending delivery capacity. Register the limits before configuring the schedule role. All PostgreSQL schedule hosts for one service must use the same limits. The first successful write stores them with the journal. When pending capacity is full, automatic reconciliation records a throttled occurrence and advances the calendar. A manual trigger returns `Capacity` and can be retried with the same request ID. Use `ReplaceAsync` to update an installed calendar against its exact generation and control revision. Supply the next compiled generation so the journal can retain the original occurrence receipts and fence its superseded deliveries.

Call `MigrateStrategosWorkflowStorageAsync` before starting listeners. The request, admission, outcome, and resume handlers use a common transaction boundary. Marten saves its changes into the active Npgsql transaction. Wolverine uses that transaction for outgoing envelopes and inbox acknowledgment.

### Inference completion

Register `AddStrategosDurableInference<TAuthority>()` in the trusted completion host. Its authority resolver reads the original authenticated actor from local admission state. Authenticate the publishing worker or verify its immutable artifact before calling `DurableInferenceCompletion.CommitAsync`. Supply the original claim and activation rather than accepting those fields from the candidate.

Pin inference settings in the activation under `workerInference`, keyed by `job@version`. Set `model` to the approved model identity. For Knowledge-backed evidence, also set `indexVersion` and `retrievalProfile`, with `retrievalModel` for embedding-backed search. Evidence references identify immutable revisions and include their SHA-256 digests. The result transaction stores provenance and the typed result under the same work revision and publishes one outcome notification. A job with an inference pin requires evidence through this path. For isolated inference, register `AddStrategosIsolatedInference(source, reader)` with the worker artifact metadata authority and the exact-version reader. Give the reader credentials scoped to the worker result namespace. A host with its own artifact store can use `AddStrategosIsolatedInference<TStore>()`. Call `StartAuthenticatedAsync` with the principal authenticated and authorized by the ingress host. The immutable workflow generation keeps that actor for every visit. The runner receives the actor and launch ID. The trusted supervisor reads the exact immutable candidate artifact, checks its bytes and launch identity, and owns the allocator lease. Missing or inconsistent evidence requires review.

### Schedule history archives

Use the registered `IWorkflowScheduleArchive` to preview a bounded set of exact delivered occurrence IDs from `IWorkflowScheduleHistory`. The calling host supplies the authorized service, tenant and schedule. An explicit archive write moves only a delivered occurrence with a work ID once its original admission deadline has passed. Manual trigger replay, direct receipt reads and paged history return the original occurrence and work ID. Archiving keeps the receipt and its ownership marker.

Run the current journal initialization before exposing its receipt readers. Upgrade every native reader of the same journal, including paused instances and jobs eligible for rollback, before an explicit archive write. Earlier readers expect the full body on the original occurrence row. Include the occurrence and archive tables in the same backup and restore boundary. Archive writes use the existing recovery scope on protected installations.

A host with an independent recovery session can opt in with `AddStrategosPostgresScheduleRetention`. Supply the same approved policy for each exact service, tenant and schedule across every host that sweeps the scope. Each pass moves up to the configured batch size per scope. It keeps the newest configured count of confirmed automatic delivery bodies hot and applies the configured age to confirmed manual deliveries. The PostgreSQL settlement time and original admission deadline control eligibility. Deliveries recorded before settlement timestamps were available require the existing exact-ID archive path. A paused, fenced or uncleared recovery scope leaves its rows intact.

Collect `bifrost.scheduling.settlements`, `bifrost.scheduling.nominal_to_delivery` and `bifrost.scheduling.archived` from the `Bifrost.Scheduling` meter for local execution and the `Bifrost.Dispatch.PostgreSql` meter for durable execution. The settlement outcome is a fixed status, and lag and archive counts have no scope labels. Archive counts reflect applied occurrences. Preview and replay leave the count unchanged.
