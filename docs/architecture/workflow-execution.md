# From a C# workflow to a PostgreSQL commit

Bifrost decides which work is valid, which state to retain and when a run can advance.
Marten stores documents. Wolverine persists and delivers messages. PostgreSQL commits the
documents, message records and Bifrost's own SQL writes together. A single workflow can
cross all three boundaries several times.

This map follows the embedded runtime in the [combined authoring and consumption revision](https://github.com/lvlup-sw/bifrost/tree/5b7534dc75b8160a0f349324a97317e62df0975f)
([#549](https://github.com/lvlup-sw/bifrost/pull/549) and [#550](https://github.com/lvlup-sw/bifrost/pull/550)).
The imperative syntax in [#547](https://github.com/lvlup-sw/bifrost/issues/547) is a research proposal.
The last section describes separate optimization work. Neither proposal is a prerequisite for reading this trace.

## What the compiler hands to the runtime

Consider an invoice that waits three days, sends a reminder, then gives the customer seven days
to pay. A timeout needs the receipt from the job. The proposed method body might contain these
operations, with error policies omitted for clarity.

~~~csharp
await workflow.DelayAsync("grace", TimeSpan.FromDays(3));
var receipt = await workflow.DispatchAsync("send", Billing.SendReminder,
    invoice.Balance, deadline: invoice.Deadline, saveTo: nameof(Invoice.PendingReceipt));
var outcome = await workflow.WaitForSignalAsync("payment", Billing.PaymentReceived,
    timeout: TimeSpan.FromDays(7));
~~~

The deadline must leave time to dispatch after the grace period. The hypothetical
`saveTo` binds a live local to an explicit field of immutable state. The timeout arm reads
that field. Both payment outcomes can clear it. Readers of a snapshot during the wait can
see the field, so its contents must be appropriate for those readers. Clearing a field
does not erase previously retained results or history.

| Source construct | Existing declaration | Compiled behavior |
| --- | --- | --- |
| Durable delay | `Delay` | Sleep with a duration and a next transition |
| Await a job | `Dispatch` | Job identity, request, deadline, policy, success reducer and non-success transitions |
| Await a typed payment | `AwaitSignal` | Signal name, payload schema, deadline and signaled or timed-out transitions |
| Match the result | Edge reducers or `Branch` | Apply the payment or read the saved receipt and mark the invoice overdue |
| Return a result | `Finish` | Reach a named terminal position with the resulting state |

The [declaration interpreter](../../src/Bifrost.Generators/Services/DeclarationInterpreter.ServiceFlows.cs)
builds nodes and edges. The [service pipeline](../../src/Bifrost.Generators/Services/ServiceDeclarationPipeline.cs)
produces the service definition, transition tables, role manifests, typed handles and executable bindings.
The graph names the bindings. The deployment supplies their code and readers. A run retains
the activation that interprets its data, so equal graph identities alone do not establish
that two deployments execute the same reducer.

The [continuation planner](../../src/Bifrost/Execution/Continuation/ContinuationPlanner.cs)
prepares dispatch intents and decides how recorded outcomes advance a visit. The
[coordinator](../../src/Bifrost.Durable/Workflow/DurableCoordinator.cs) evaluates steps,
branches and loop conditions until it reaches work, a wait or a terminal position.
Several deterministic transitions can share a transaction. No CLR stack needs to survive a wait.
The local runner consumes the same compiled model without the PostgreSQL persistence boundary.

## Trace one invoice

~~~mermaid
sequenceDiagram
    participant App as Application
    participant B as Bifrost coordinator
    participant DB as PostgreSQL
    participant W as Wolverine
    participant Job as Bifrost dispatcher and worker
    App->>B: StartAsync with delivery key
    B->>DB: Commit run, sleep cursor and scheduled envelope
    W->>B: DurableSleepWake
    B->>DB: Validate wake and commit visit, intent and admission envelope
    W->>Job: DurableAdmissionMessage
    Job->>DB: Grant capacity and claim work
    Job->>Job: Execute reminder handler
    Job->>DB: Commit outcome, result and notification
    W->>B: DurableOutcomeMessage
    B->>DB: Save receipt, signal cursor and scheduled timeout
    alt Payment wins
        App->>B: SignalAsync with delivery key
        B->>DB: Consume payment and commit paid state
    else Deadline wins
        W->>B: DurableSignalTimeout
        B->>DB: Read receipt and commit overdue state
    end
~~~

This shows ordinary admission, a successful job and an initially empty mailbox.
Each commit covers one transition. The database transaction ends before the worker performs
external work or the system waits for time to pass.

| Boundary | What Bifrost decides | What persists or wakes the next participant |
| --- | --- | --- |
| Start | Authorize the caller, resolve the activation, check delivery identity and establish the active generation | Marten stores `WorkflowDeliveryDocument` and `WorkflowRunDocument`. The allocator manages the generation in SQL. |
| Sleep | Choose the due time, cursor and wake token. Reject stale wakes and check the clock. | Marten stores `WorkflowSleepDocument`. Wolverine schedules `DurableSleepWake`. |
| Dispatch | Bind the job input, operation key, retry policy, work class and limits. Reserve pending capacity. | SQL records the intent. Marten stores `WorkflowVisitDocument`. Ordinary admission sends `DurableAdmissionMessage`. Eager or batched admission can take a different route. |
| Claim and execute | Select eligible work, enforce tenant and pool limits, lease a claim and supervise the handler | The allocator updates relational rows. The handler performs the business operation. |
| Complete work | Check lease, generation, revision and result schema. Select the continuation from the recorded outcome. | SQL records the outcome. Marten can store `WorkflowResultDocument`. Wolverine carries `DurableOutcomeMessage` identifying the revision. |
| Enter payment wait | Apply the success reducer. Consume a matching buffered payment immediately if available. | Otherwise Marten stores `WorkflowSignalCursorDocument` and Wolverine schedules `DurableSignalTimeout`. |
| Deliver payment | Authorize delivery, use the pinned serializer, check duplicates, lock the generation and inspect the current cursor | The typed adapter calls the coordinator directly. Early payments use `WorkflowSignalMailboxDocument` and `WorkflowBufferedSignalDocument`. |
| Resolve timeout | Verify the cursor, deadline and token under the generation lock. Only the valid transition advances the run. | A late wake cannot overwrite a committed payment. The coordinator applies the selected reducer and stores the advanced run. |
| Finish | Record the terminal outcome and state. Distinguish a business decline from execution failure, cancellation, supersession and operator review. | The run carries the authoritative position. Optional history records committed updates. |

For human approval, the coordinator checks the grant and tracks a ticket. A timed approval
uses `DurableApprovalTimeout`. The durable path records the timeout and follows the rejected
edge. At the reviewed revision, [local timeout handling](../../src/Bifrost/Execution/LocalWorkflowRunner.cs)
looks for a failure edge that the two-edge approval model lacks. Check that difference before
claiming parity for timed approvals.

## Who commits a transition?

[WorkflowTransactions.ExecuteScopedAsync](../../src/Bifrost.Durable/Workflow/WorkflowTransactions.cs)
owns the normal embedded transaction. [WorkflowTransactionContext](../../src/Bifrost.Durable/Workflow/WorkflowTransactionContext.cs)
exposes the three enlisted interfaces to Bifrost.

1. Bifrost checks the inbound envelope, when present, and acquires any required recovery permit.
2. It starts a read-committed Npgsql transaction. Marten opens a lightweight session with
   `SessionOptions.ForTransaction(transaction, shouldAutoCommit: false)`. A Wolverine
   `MessageContext` enlists a `DatabaseEnvelopeTransaction` on that transaction.
3. Bifrost executes the transition. Direct SQL, document changes and outgoing messages share
   the transaction. Scheduled messages use an execution time in the delivery options.
4. Bifrost writes enabled history, calls `SaveChangesAsync`, marks the incoming envelope
   handled in the transaction when present, and stages recovery receipts.
5. PostgreSQL commits. Bifrost then flushes outgoing messages and signals local or remote
   workers. A flush failure after commit leaves the committed records available for recovery.

On rollback the staged changes do not become visible. A lost commit reply leaves an uncertain
outcome. Reconcile using the original operation identity before retrying. An external billing
provider does not participate in this transaction. Use the job's idempotency or reconciliation
contract to handle failures between an external effect and its recorded result.

With [StageStartAsync](https://github.com/lvlup-sw/bifrost/blob/5b7534dc75b8160a0f349324a97317e62df0975f/src/Bifrost.Durable/Workflow/WorkflowStartTransactions.cs)
the caller owns the database commit. Call `AfterCommitAsync` only after confirmation.
A staged admission alone does not establish a live run.

## Where to look when something goes wrong

| Question | Bifrost code and underlying primitive |
| --- | --- |
| Which reducer ran? | The pinned activation, generated continuation bindings and transition table. Inspect the run revision, current invocation, next node and cursor in [workflow documents](../../src/Bifrost.Durable/Workflow/DurableWorkflowDocuments.cs). |
| Why did a job wait? | [DurableDispatcher](../../src/Bifrost.Durable/Workflow/DurableDispatcher.cs), [PostgresAllocator](../../src/Bifrost.Durable/Allocation/PostgresAllocator.cs) and the supervisor own ordering, grants, fairness, capability checks, claims and recovery. Inspect `bifrost_allocation` tables such as `generation`, `intent`, `workflow_pending`, `pool` and `outcome`. |
| Was the wake delivered? | [Registration](../../src/Bifrost.Durable/Workflow/DurableWorkflowRegistration.cs) configures Wolverine PostgreSQL transport, durable inboxes and outboxes. Admission goes to `bifrost_workflow_admit`. Outcomes, child outcomes, sleep wakes, signal timeouts and approval timeouts go to `bifrost_workflow_outcome`. |
| Why did a wake have no effect? | Inspect the [sleep](../../src/Bifrost.Durable/Workflow/DurableCoordinator.Sleep.cs) or [signal](../../src/Bifrost.Durable/Workflow/DurableCoordinator.Signal.cs) token, deadline and generation. Delivery alone gives no authority to advance a run. |
| What does the caller observe? | [Run operations](https://github.com/lvlup-sw/bifrost/blob/5b7534dc75b8160a0f349324a97317e62df0975f/src/Bifrost.Durable/Workflow/WorkflowRunOperations.cs) authorize reads. `WaitForCompletionAsync` polls snapshots. Cancelling that wait stops observation. `RequestCancellationAsync` asks the coordinator to change the run. |
| Can I replay the history to restore the run? | This path stores current state and execution evidence as Marten documents. Optional `WorkflowHistoryDocument` pages support observation. `WatchAsync` polls committed pages and can repeat items after reconnect. Recovery uses durable positions and evidence independently of that optional feed. |

## The shared PostgreSQL kernel is a separate optimization

The [workflow-definition kernel](kernel-v1.md) describes a portable contract.
The optimization work in [#533](https://github.com/lvlup-sw/bifrost/issues/533) and
[#528](https://github.com/lvlup-sw/bifrost/issues/528) uses the name `WorkflowKernel` for
Bifrost's PostgreSQL persistence code. The following describes the development snapshot
`22bf2033f6e0fa47014feff935abadf42d340c6d` reviewed on 2026-12-12. It has a server adapter.
The shared embedded path is a design target at that revision.

| Concern | General embedded path | Shared kernel design for eligible work |
| --- | --- | --- |
| Position | Run, visit and result documents | Compact `bifrost_server.workflow_run` and `workflow_checkpoint` rows |
| Capacity | Allocator grants and claims | A run lease with a `workflow_slot` place or an allocator carrier lease |
| Start and finish | Coordinator transactions | Batches of finishes and starts, including `advance_leases_v1` |
| Advance | Outcome handling and continuation | Batched step handoffs such as `hand_off_lease_v1` |
| Recovery | Cursor checks, evidence and reconciliation | Lease claims and checkpoint recovery, including `claim_expired_leases_v1` |

Bifrost owns the SQL functions, batching rules, lease checks and host adapters. Npgsql submits
the statements and PostgreSQL executes them. Eligibility depends on the host and workflow.
The embedded design keeps sleep, signals, approvals, children, forks, compensation, emitting
ends and caller-owned transactional starts on the document path.

The invoice therefore tests durable waits and recovery. Use a separate eligible chain of
direct dispatches with a silent finish to measure the optimized path. Compare both authoring
forms on the same backend and verify the selected path before attributing a performance change
to the compiler.
