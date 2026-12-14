---
title: "Start, reconnect and observe a workflow"
description: "Choose a host, admit an invoice, deliver payment and recover after a restart."
---

An invoice number identifies a start attempt across retries. A payment reference identifies a signal delivery. Save the accepted run ID alongside the invoice so a later request can reopen that exact generation. Keep the two delivery keys separate.

## Choose the host

| Capability | Local process | Embedded PostgreSQL | Server client |
| --- | --- | --- | --- |
| Identity and policy | Scoped principal, job start policy and run grants | Scoped principal, durable admission policy and run grants | Server authenticates the caller and owns policy |
| Start and reconnect | Same registry lifetime only | Reopen after restart with the original activation | Use only operations published by the server |
| State and control | Latest root node state, typed signals and cancellation | Committed snapshots, signals, cancellation and compensation checks | No new remote run or signal protocol |
| History and cost | No durable history. Retained deliveries use bounded memory | Optional writes per recorded event and on-demand reads | No database credentials or direct history reader on the client |
| Provisioning | Bind handlers and set capacity | Migrate storage, grant role access and supply pins and capacity | Provision the service and client credentials separately |

For local execution, register `RemoteJobPrincipal` and `IJobStartPolicy` before calling
`AddBifrost(service, serializers).UseLocalExecution().AddLocalWorkflows<RunGrants>(bindings, capacity)`.
Bind each job with `Bind`. The registry retains completed deliveries for replay. Once full it rejects new starts.
Use the explicit local runner with an approval handler for workflows requiring human decisions.

For a trusted all-roles host, use the Wolverine options' service collection. Supply a caller-owned
`NpgsqlDataSource` to `UsePostgres` and dispose it after the host stops. Apply allocator, workflow and messaging migrations before starting listeners. Supply an authenticated principal per scope, `IDurableWorkflowStartPolicy`, `IDurableResultReader` and `IWorkerEffectReconciler`.
Build `WorkflowDeployment` from activated coordinator bindings, verified worker executables and reader pins, settings and explicit capabilities. Add manually compiled signal readers with `AddSignal` when needed.
Use `AddRetainedActivation` for each older deployment still serving runs. Keep its routes available.
Pass deployment, dispatch routes, supervisor limits and polling policy to `AddAllRoles<RunGrants>` and bind each typed worker job.
Resolve missing handlers, readers, grants or routes before serving requests. A rolling upgrade must keep every admitted graph executable.

To separate workers, keep the explicit role registrations and bind only the worker's pinned handlers. Keep admission, access to workflow storage and signal ingress on the trusted host. A worker cannot manufacture a caller identity. Use the existing server client for remote operations.

## Admit and reconnect

1. Resolve `IWorkflowRunClient` in the current caller's scope. Call `StartAsync` with a generated workflow handle, initial state and stable delivery key. Inspect `WorkflowStartResult<TState>.Rejected.Reason` for an expected refusal. Infrastructure failures propagate.
2. On `Accepted`, keep the original receipt and `Replayed` flag. Admission may precede any work. Store `Run.Id`, never the client, credentials or live run. A replay still requires authorization.
3. In a fresh scope call `GetRunAsync(handle, id, ct)`. A missing, inaccessible or mismatched run returns null. The lookup checks tenant, scope, generation, service, workflow version, graph, state schema and retained activation. Never silently start a replacement on a failed lookup.
4. Call `GetSnapshotAsync` for state and optional completion. A durable read checks the generation and run in one repeatable-read snapshot. A later commit can immediately change the next answer. Use `WaitForCompletionAsync` to poll with delays from 25 ms up to one second. Handle succeeded, failed, cancelled and superseded outcomes. A run awaiting review is still open.

Implement `IWorkflowRunAccess` against current actor grants. Local admission checks Start. Durable admission uses the durable start policy. Opening a run checks Connect. Reading state, observing pages, sending signals and cancelling require their respective grants. A cancellation also needs read access and may need compensation permission. A previously opened handle confers no continuing authority.

## Reuse one signal

Replace the separate wait name and contract with a shared `WorkflowSignal<PaymentReceived>` built from the same external name and versioned message contract. Pass it to `AwaitSignal` and to `run.SignalAsync(paymentSignal, payment, payment.Reference, ct)`. The activated catalog supplies the reader. Keep the delivery key stable across retries.

An early signal can be buffered. An active wait can consume it. Repeating a recorded delivery can return `Duplicate`, while a conflicting payload or incompatible contract returns `Conflict`. A late delivery can be ignored. The existing coordinator arbitrates timeout and signal delivery. A stale generation cannot mutate its successor.

Cancelling a wait or disposing a stream stops only that observer. Call `RequestCancellationAsync` to change execution. Inspect `Completed` for the recorded outcome, including a success that won the race. Continue observing after `Pending`. A `Refused` request leaves the run alone, for example when outstanding work cannot safely be cancelled.

## Resume observation

Enable `AddWorkflowHistory()` on all writers before starting the run and keep capture enabled. Capture writes a start marker and subsequent entries in the existing transactional history. Budget storage for those entries and their indexes. Without capture there is no background watcher.

- `ReadHistoryAsync` returns one page. `WatchAsync` follows the same ordered sequence through the terminal page. Sizes range from 1 to 256 and default to 100. Each update projects cursor, kind, node and time without raw payloads.
- Persist the cursor **after** handling an update. Pass it as the exclusive `after` position on reconnect. A crash before checkpointing can repeat work. Deduplicate by run ID and sequence. Ordering is per run.
- Each page checks access and reads position, generation, first retained entry and a bounded range in one transaction. The reader releases storage before yielding. A slow consumer holds one detached page. Empty polls back off from 25 ms to one second. A commit between reads appears on the next read.
- Foreign, negative or future cursors are invalid. A detected missing range raises `WorkflowHistoryGapException`. Stop and reconcile from a snapshot or an authoritative archive. A snapshot cannot reconstruct lost events. Disabled capture or unverifiable admission raises `NotSupportedException`. Use the existing history reader for older runs without a start marker.

## Commit with an invoice

For ordinary starts Bifrost owns commit and wake. For an invoice write in the same database, use `DurableWorkflowClient.StageStartAsync` inside the caller's read-committed Npgsql transaction. Acceptance gives a provisional ID and receipt. The caller decides whether to commit business changes on rejection. Roll back on failure and discard a newly staged ID on rollback.

After a **known successful commit**, call `AfterCommitAsync()` before disposing the transaction or closing the connection. This call attests to success. Npgsql can report an ended transaction after either commit or rollback. Repeated notification is harmless. A crash after commit leaves the durable outbox responsible for recovery.

If the commit reply is lost, skip notification, check the business record and retry with the same handle, input and key. Reconcile business writes before retrying the unit. An EF Core application would need to share the underlying transaction and coordinate its execution strategy. There is no automatic DbContext integration.

## Migrate and test

Existing `IWorkflowClient` implementations, receipt-based starts and explicit host registrations remain available. The typed interfaces and overloads are additive on .NET 10 and .NET 11. Recompile generated consumers with matching packages. Disambiguate untyped null or default arguments with explicit types. The new decision families use closed records on .NET 11 and abstract records on .NET 10.

Keeping signal name, contract, version and bindings preserves portable identity. The new run locator requires no receipt or signal wire change. History-enabled admissions gain a first event, so use returned cursors instead of hard-coded sequence numbers. Preserve old executable pins even when graph bytes match.

Use `WorkflowHarness<TState>` with typed `Fake` handlers. Call `RunUntilIdleAsync` with a step budget, check `BudgetExhausted` and `NextTimer`, then send a signal, decide an approval or advance virtual time. Inspect `Invocations` and use `RestartAsync` to test replay. Verify transaction loss, process recovery and generation races against real PostgreSQL.
