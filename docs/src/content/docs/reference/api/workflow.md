---
title: "Workflow API"
---

## Declare

| Type | Purpose |
| --- | --- |
| `Workflow<TState>` | Override `Flow` with a `WorkflowPlan<TState>` collection expression |
| `WorkflowDefinition<TState>` | Connect named properties in `Define(WorkflowRoute<TState> flow)` |
| `WorkflowHandle<TState>` | Select the versioned workflow emitted by the catalog |
| `WorkflowSignal<TPayload>` | Share a name and versioned message contract between wait and sender |
| `DispatchOutcome<T>` | Reduce a job outcome into workflow state |

Both forms compile to the same portable model. See [authoring examples](/bifrost/guide/workflow-routes/) for imports, reducers and explicit identities.

## Operate

Resolve `IWorkflowRunClient` inside the caller’s scope. Pass cancellation tokens to bound client operations.

| Operation | Interpret the result |
| --- | --- |
| `StartAsync` | `Accepted` includes a receipt and replay status. `Rejected` gives a reason. Save `Run.Id` on acceptance. |
| `GetRunAsync` | A null result can indicate a missing run, a mismatch or insufficient access. Avoid automatically starting another run. |
| `GetSnapshotAsync` | Returns state as of the read and optional completion. |
| `SignalAsync` | Distinguish buffered, consumed, duplicate and conflicting deliveries. Keep the same delivery key on retry. |
| `RequestCancellationAsync` | A pending request still needs observation. Completion can win the race. |
| `WaitForCompletionAsync` | Returns terminal success, failure, cancellation or supersession. |

A dispatch can require review while the run stays open. See [typed consumption](/bifrost/guide/workflow-consumption/) for grants, transaction staging and observation. On .NET 10 keep a fallback when matching abstract result records. On .NET 11 recompile consumers against the closed families.

## Workflow action identity

`Bifrost.Definitions.WorkflowActionReference` identifies an action by `DomainName`, `ObjectTypeName` and `ActionName`. Supply all three names exactly as declared. The constructor rejects empty or whitespace-only values. A named node carries the reference in `Action`. For compensation, check the corresponding `InverseAction`. The reference carries no CLR type handle.
