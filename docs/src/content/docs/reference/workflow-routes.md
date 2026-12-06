---
title: "Workflow route syntax"
description: "Catalog declarations, node options, transition semantics, generated artifacts and diagnostics."
---

Property routes produce portable service graphs. A graph with an emitting end uses format 2. Plain definitions use format 1. Use them for linear success paths with human approvals and typed job dispatches. The fluent service builder supports additional graph shapes, including guarded branches, loops, joins, subworkflows, schedules, custom dispatch outcomes and compensation. The older step-based `Workflow<T>.Create()` DSL uses a separate generator.

## Declarations

| Construct | Meaning |
|---|---|
| `[Service(key)]` and `[IncludesWorkflow(typeof(TFlow))]` | Select property authoring on a top-level, non-generic static partial catalog. Include each workflow/version once. A catalog with inclusions and a static service `Define` is ambiguous. |
| `Pool(key)` | Optional positive per-tenant concurrency. `PendingCapacity(default, minimum, maximum)` uses the existing builder bounds. |
| `Job<TRequest,TResult>(key, version, inputSchema, resultSchema)` | Requires a pool property from this catalog and a stable handler key. Optional `Recovery` selects the existing job recovery policy. |
| `[Workflow(key, version, stateSchema)]` | Marks a non-generic class deriving directly from `Routes.WorkflowDefinition<TState>` in the same compilation. |
| `[Node(key)]` | Identifies an instance node property on that workflow. The CLR name supports navigation and the explicit key identifies the persisted node. |
| `[Binding(id)]` | Names a static application method with a compatible delegate signature. Reusing an ID in one role requires the same method. |
| `End<TState>` | Completes a named route with empty outgoing edges. |
| `End<TState,TMessage>(messageSchema, messageVersion)` | Requires a named static `Emit(TState, CompletionReceipt)` projection returning the application message. Use a stable schema ID and a positive version. |

Use get-only auto-properties with direct object initializers. Catalog pools and jobs are static. Workflow nodes are instance properties. Declare their values in the initializers and omit explicit constructors on the catalog and workflow types. Values may use C# constants, catalog references, supported constant duration factories or named static method groups as appropriate. The generator inspects source symbols without invoking application getters, delegates or constructors.

## Route grammar

`Define` takes one `WorkflowRoute<TState>`. Write a single chained expression, either expression-bodied or as the sole statement inside braces. Start at an approval or dispatch, then finish at a named end. All declared nodes must be reachable. Multiple edges may reference the same end. Each nonterminal occurs once on the success path.

| From | Call | Generated edge |
|---|---|---|
| Route parameter | `StartWith(node)` | Workflow entry. |
| Approval | `IfRejectedOrTimedOut(end)` | Rejected edge. Expiry preserves its own receipt. Required before continuing. |
| Approved path | `Then(dispatchOrApproval)` or `FinishWith(end)` | Approved edge. |
| Dispatch | `Then(dispatchOrApproval)` or `FinishWith(end)` | Success edge with the node's reducer. |

## Node options

| Node | Required properties | Optional properties |
|---|---|---|
| Approval | `RequiredGrant` | `Timeout`; omission declares an unbounded approval. |
| Dispatch | `Job`, `Request: TState → TRequest`, `AdmissionDeadline: TState → DateTimeOffset`, `OnSuccess: (TState, TResult) → TState` | `OperationKey: TState → OperationKey`; omission preserves the existing dispatch default. |
| Plain End | None | None |
| Emitting End | `Emit` | None |

The admission deadline bounds how long work may wait for admission. Approval timeout bounds time for a human decision. Failure, cancellation and supersession do not take the success edge. An unresolved review-required outcome parks for reconciliation.

## Compilation and roles

Set the MSBuild property `StrategosServiceRole` to `Coordinator`, `Dispatcher`, or `Worker` when generating a role-specific artifact. Use the generated job or workflow handle to name a contract and `<Catalog>.CompiledService` to access the normalized graph. Both C# syntaxes and JSON imports pass through the same normalization, validation, digest, role and activation machinery. Package and CLR identities are unchanged.

C# diagnoses incompatible request/result types and invalid call ordering. The generator rejects captured bindings, application getters, foreign catalog members, node properties without a stable key and incomplete routes with authoring diagnostics. Existing service diagnostics cover invalid IDs, duplicate keys, mismatched bindings and graph validity. Correct the reported initializer or route; assigning a key from a CLR type name can break durable identity.

See [Declare a service workflow with named routes](../../guide/workflow-routes/) for a two-approval example.


## Terminal delivery

Set `StrategosServiceSchemaVersion` to 2 for a format-2 coordinator. Dispatcher and worker role manifests use schema 1 and the new graph digest. The coordinator owns the projection, both input schemas, the output codec and the `bifrost.terminal-emission.postgresql.v1` capability. Workflow versions, normalization versions and message versions are independent.

In the fluent builder the equivalent call is `flow.End("done", "assurance.emit-review-assessed", new Schema<ReviewAssessed>("assurance.review-assessed.v1"), 1, ReviewGeneration.Assess)`. In portable JSON the End has zero edges and carries the following descriptor.

```json
"emit": {
  "projection": {
    "id": "assurance.emit-review-assessed",
    "inputSchemas": ["assurance.evaluation.v1", "bifrost.terminal-receipt.v1"],
    "outputSchema": "assurance.review-assessed.v1"
  },
  "messageVersion": 1
}
```

Register the projection in the activation's coordinator bindings. Call `AddWorkflowTerminalMessage<T>(schema, version, readerDigest, codec)` on the coordinator's services. The message implements `IWorkflowTerminalMessage` and copies `CompletionReceipt.EmissionId`. Configure one PostgreSQL Wolverine destination with a durable outbox and a consumer with a durable inbox. Match the Wolverine JSON serializer to the registered `JsonTypeInfo<T>`. Startup validates current and retained codecs and routes. A serialization mismatch rolls back the transition.

The coordinator stages the final run, the Marten receipt and the outgoing message together. Approval provenance includes the winning grant, actor and decision. Dispatch provenance includes the invocation, work ID and outcome revision. Use `WorkflowEmissionReceipt.Key(run, revision, end)` to locate the committed bytes after a lost reply. A case handler calls `ReadCurrentAsync` inside its inbox transaction, then records its effect under the stable emission ID. A stale generation returns null. Retain the receipt, case key, codec and referenced artifacts through the recovery horizon.
