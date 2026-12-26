---
title: Durable workflow history
description: Follow committed approvals, isolated worker attempts, and terminal emissions for a portable workflow run.
---

Register history on every coordinator and dispatcher that writes runs you want to observe, and run `MigrateBifrostWorkflowStorageAsync` before serving traffic. Hosts with DML-only credentials use an operator-provisioned store.

```csharp
services.AddWorkflowHistory();
```

Register before admission for typed observation. The kernel history reader can also reconstruct earlier transitions from retained rows. The following events identify decisions, worker attempts and emitted messages.

| Kind | Meaning | Occurrence ID | Additional data |
| --- | --- | --- | --- |
| `ApprovalOpened` | The coordinator parked at the gate. | Approval cursor | Node |
| `ApprovalDecided` | The gate acquired a winning decision. | Same cursor | Approved, Rejected, or TimedOut |
| `WorkerReserved` | The supervisor reserved an isolated launch. The external process may still be starting. | Launch | Attempt number |
| `WorkerWaiting` | The supervisor recorded an external wait. | Same launch | Attempt number |
| `WorkerClosed` | The supervisor closed or retired the launch. | Same launch | Attempt number and `Retired` for a retired launch |
| `TerminalEmitted` | The coordinator committed the receipt and staged its outgoing message in the durable outbox. | Emission | Message schema |

Read the run through an application endpoint that authenticates the caller and authorizes the tenant and scope. A missing run or mismatched scope returns null. History pages contain node names, times, identifiers, outcomes and schema names. Worker inputs, review evidence and terminal message bodies stay in their owning stores.

```csharp
var page = await history.ReadAsync(tenant, scope, runId, after, limit: 100, cancellationToken: ct);
```

Start with `after = 0`. Each page includes the run identity with its graph digest, the current node, ordered entries, and `HasMore` from one repeatable-read snapshot. A page accepts 1–256 entries. Advance `after` to the last sequence received, drain available pages, then poll with that cursor. Use sequence for ordering. Two operations can overlap in wall-clock time and commit in a different order. Replaying the same approval decision preserves the original occurrence. Reopening the same run after a host or dashboard restart reads the committed records from PostgreSQL.

For the state and cursor of a specific generation, authorize access to the state before calling `await history.ReadRunAsync(run, ct)`. This separate read checks the service, tenant, scope, workflow, generation and graph digest. If the caller supplies an activation ID, it must match the original pin. Reading a replaced generation requires its retained delivery receipt and checkpoint.

History is independent of telemetry sampling and Aspire session retention. Set the application's retention period for runs and related kernel rows together and purge a completed run as a unit. There is no automatic history expiration or backfill.

### History of a kernel run

The reader derives history from checkpoints, waits, operator decisions, child and arm outcomes, retries and emission receipts in `bifrost_server`. It matches supervised launches and dependency transitions in `bifrost_allocation` to the dispatch for that generation. Reading a history page writes nothing and loads no workflow state.

The sequence is append-only. The kernel assigns a history key to each decision while holding the run lock until commit. Worker events carry the revision of the dependency transition. The order is the revision, then the checkpoint before the events of that revision, then the key. A transaction that commits later has a later revision or a larger key, so a new event always comes after the events that a reader saw, and a sequence that a reader saw never changes. A child or arm that settles while another session holds its parent gets its key at the next wake of the parent, and it is not shown until then.

| Node kind | Events |
| --- | --- |
| Step, Dispatch | `StepDispatched` at the position, with the effect scope as its occurrence; one more `StepDispatched` with the attempt number for each retry attempt |
| Supervised step | `WorkerReserved`, any `WorkerWaiting` events, then `WorkerClosed` for that launch |
| Approval | `ApprovalOpened`, then `ApprovalDecided` with the status |
| Subworkflow | `ChildStarted`, or `ChildWaitOpened` for a first-child wait, then `ChildSettled` for each child, and `ChildSelected` when the parent takes a member of a child set |
| Fork, Join | `ForkStarted`, one `ArmSettled` for each arm, then `JoinCompleted` |
| Signal, Sleep | `SignalWaiting` then `SignalConsumed` or `SignalTimedOut`; `SignalBuffered` for a signal that arrives before its wait; `SleepScheduled` then `SleepCompleted` |
| End | `WorkflowSucceeded`, `WorkflowFailed`, `WorkflowCancelled` or `WorkflowReviewRequired`; `TerminalEmitted` when the end emits a message |

A branch and a loop never rest, so they have no event of their own. The start of the run is `WorkflowStarted`, an operator cancel is `CancellationRequested`, and a migration to a new program ends the earlier generation with `WorkflowSuperseded`. A kernel run has no `ChildDrainRequested` and no `SleepExpired`: the kernel stores no drain state for a child set and has no run deadline that a sleep can pass. A visit that an operator closes has no event of its own, because the operator event is the event.

A terminal emission records outbox commitment. Confirm delivery from the receiver's inbox or its domain record, such as PR Assurance's case update. A workflow's graph also describes branches and pure state transformations. The event list covers the committed transitions in the table above.
