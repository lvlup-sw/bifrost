---
title: Durable workflow history
description: Follow committed approvals, isolated worker attempts, and terminal emissions for a portable workflow run.
---

Register history on every coordinator and dispatcher that writes runs you want to observe, and run `MigrateBifrostWorkflowStorageAsync` before serving traffic. Hosts with DML-only credentials use an operator-provisioned store.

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
| `TerminalEmitted` | The coordinator committed the receipt and staged its outgoing message in the durable outbox. | Emission | Message schema |

Read the run through an application endpoint that authenticates the caller and authorizes the tenant and scope. A missing run or mismatched scope returns null. The reader returns node names, times, identifiers, outcomes and schema names. Worker inputs, review evidence and terminal message bodies stay in their owning stores.

```csharp
var page = await history.ReadAsync(tenant, scope, runId, after, limit: 100, cancellationToken: ct);
```

Start with `after = 0`. Each page includes the run identity with its graph digest, the current node, ordered entries, and `HasMore` from one repeatable-read snapshot. A page accepts 1–256 entries. Advance `after` to the last sequence received, drain available pages, then poll with that cursor. Use sequence for ordering. Two operations can overlap in wall-clock time and commit in a different order. Replaying the same approval decision preserves the original occurrence. Reopening the same run after a host or dashboard restart reads the committed records from PostgreSQL.

`LevelUp.Bifrost.Schema` stores one row per event in `bifrost_server.workflow_history_entry` with a primary key on `(tenant, scope, run_id, sequence)`. Recording takes a transaction-scoped lock per run, so a slower writer cannot publish behind a cursor a reader already consumed. History is independent of telemetry sampling and Aspire session retention. The reader supports both kernel runs, which it derives, and `DurableRecordStore` runs, which it reads from this table. Set the application's retention period for runs and history together and purge a completed run's history as a unit. There is no automatic history expiration or backfill.

### History of a kernel run

A run on the shared PostgreSQL kernel writes no history row. The reader derives its history from the rows that the kernel commits for the run: the checkpoints, the approval, signal, timer, child and barrier rows, the arm outcomes, the operator events, the buffered signals, the attempt rows and the emission receipts. The read sends no write and loads no workflow state, so `AddWorkflowHistory()` adds no cost to a kernel transition. A run that started before the registration has the same complete history.

The sequence is append-only. A row that records an event takes a history key from one database sequence in the statement that writes it, while its transaction holds the lock of the run, and that lock lasts until the commit. The order is the revision, then the checkpoint before the events of that revision, then the key. A transaction that commits later has a later revision or a larger key, so a new event always comes after the events that a reader saw, and a sequence that a reader saw never changes. A child or arm that settles while another session holds its parent gets its key at the next wake of the parent, and it is not shown until then.

| Node kind | Events |
| --- | --- |
| Step, Dispatch | `StepDispatched` at the position, with the effect scope as its occurrence; one more `StepDispatched` with the attempt number for each retry attempt |
| Approval | `ApprovalOpened`, then `ApprovalDecided` with the status |
| Subworkflow | `ChildStarted`, or `ChildWaitOpened` for a first-child wait, then `ChildSettled` for each child, and `ChildSelected` when the parent takes a member of a child set |
| Fork, Join | `ForkStarted`, one `ArmSettled` for each arm, then `JoinCompleted` |
| Signal, Sleep | `SignalWaiting` then `SignalConsumed` or `SignalTimedOut`; `SignalBuffered` for a signal that arrives before its wait; `SleepScheduled` then `SleepCompleted` |
| End | `WorkflowSucceeded`, `WorkflowFailed`, `WorkflowCancelled` or `WorkflowReviewRequired`; `TerminalEmitted` when the end emits a message |

A branch and a loop never rest, so they have no event of their own. The start of the run is `WorkflowStarted`, an operator cancel is `CancellationRequested`, and a migration to a new program ends the earlier generation with `WorkflowSuperseded`. A kernel run has no `ChildDrainRequested` and no `SleepExpired`: the kernel stores no drain state for a child set and has no run deadline that a sleep can pass. A visit that an operator closes has no event of its own, because the operator event is the event.

A terminal emission records outbox commitment. Confirm delivery from the receiver's inbox or its domain record, such as PR Assurance's case update. A workflow's graph also describes branches and pure state transformations. The event list covers the committed transitions in the table above.
