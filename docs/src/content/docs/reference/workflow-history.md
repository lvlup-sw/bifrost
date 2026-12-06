---
title: Durable workflow history
description: Follow committed approvals, isolated worker attempts, and terminal emissions for a portable workflow run.
---

Register history on every coordinator and dispatcher that writes runs you want to observe. Include `DurableWorkflowDocuments.Configure` in the Marten store mapping and run the host's existing `MigrateStrategosWorkflowStorageAsync` provisioning step before serving traffic. Hosts with DML-only credentials use an operator-provisioned store.

```csharp
services.AddWorkflowHistory();
```

Capture begins at registration. A run started earlier can have a partial history. The writer records the following events in the same PostgreSQL transaction as the transition.

| Kind | Meaning | Occurrence ID | Additional data |
| --- | --- | --- | --- |
| `ApprovalOpened` | The coordinator parked at the gate. | Approval cursor | Node |
| `ApprovalDecided` | The gate acquired a winning decision. | Same cursor | Approved, Rejected, or TimedOut |
| `WorkerReserved` | The supervisor reserved an isolated launch. The external process may still be starting. | Launch | Attempt number |
| `WorkerWaiting` | The supervisor recorded an external wait. | Same launch | Attempt number |
| `WorkerClosed` | The supervisor closed or retired the launch. | Same launch | Attempt number and outcome |
| `TerminalEmitted` | The coordinator committed the receipt and staged its Wolverine message in the durable outbox. | Emission | Message schema |

Read the run through an application endpoint that authenticates the caller and authorizes the tenant and scope. A missing run or mismatched scope returns null. The reader returns node names, times, identifiers, outcomes and schema names. Worker inputs, review evidence and terminal message bodies stay in their owning stores.

```csharp
var page = await history.ReadAsync(tenant, scope, runId, after, limit: 100, cancellationToken: ct);
```

Start with `after = 0`. Each page includes the run identity with its graph digest, the current node, ordered entries, and `HasMore` from one repeatable-read snapshot. A page accepts 1–256 entries. Advance `after` to the last sequence received, drain available pages, then poll with that cursor. Use sequence for ordering. Two operations can overlap in wall-clock time and commit in a different order. Replaying the same approval decision preserves the original occurrence. Reopening the same run after a host or dashboard restart reads the committed records from PostgreSQL.

Marten stores one `WorkflowHistoryDocument` per event with a unique B-tree index on the run ID and sequence. Recording takes a transaction-scoped lock per run at flush, so a slower writer cannot publish behind a cursor a reader already consumed. History is independent of telemetry sampling and Aspire session retention. The reader supports retained run documents and their history. Set the application's retention period for both together and purge a completed run's history as a unit. There is no automatic history expiration or backfill.

A terminal emission records outbox commitment. Confirm delivery from the receiver's inbox or its domain record, such as PR Assurance's case update. A workflow's graph also describes branches and pure state transformations. The event list covers the committed transitions in the table above.
