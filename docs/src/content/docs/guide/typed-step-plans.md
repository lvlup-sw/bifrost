---
title: Declare a typed Wolverine workflow
description: Migrate a typed step workflow while keeping its state, generated messages, and Wolverine handlers.
---

Use a `StepPlan<TState>` for a workflow whose steps implement `IWorkflowStep<TState>` and whose host runs the generated Wolverine saga. A portable service catalog uses [workflow routes](../workflow-routes/) and produces a service graph and role manifests.

The following declaration assumes the application already supplies the claim state, its step implementations and the two reviewer types. Use the workflow name, version, persistence setting, and step occurrence names from the fluent definition.

```csharp
using Strategos.Attributes;
using Strategos.Steps.Declarations;

[Workflow("claim-review")]
public static partial class ClaimReviewWorkflowDefinition
{
    public static StepPlan<ClaimState> Plan => new()
    {
        Steps =
        [
            new RunStep<ClaimState, OpenClaim>(),
            ReviewClaim,
            new RunStep<ClaimState, PayClaim>(),
        ],
    };

    private static StepReview<ClaimState, OfficerApprover> ReviewClaim => new()
    {
        PromptFrom = claim => $"Review {claim.Amount}",
        Timeout = TimeSpan.FromHours(3),
        Options =
        [
            new() { Id = "pay", Label = "Pay", Description = "Release the payment.", IsDefault = true },
            new() { Id = "deny", Label = "Deny", Description = "Close the claim." },
        ],
        OnRejection = [new RunStep<ClaimState, DenyClaim>(), new Complete<ClaimState>()],
        OnTimeout = [new StepReview<ClaimState, SupervisorApprover> { Prompt = "Second review" }],
    };
}
```

Place the class in the workflow's namespace. The generator supplies the public static `Definition` property. Reading `Definition` compiles the plan into a fresh `WorkflowDefinition<TState>`. The runtime compiler reads descriptors directly. Both authoring forms share the code that connects graph edges. At build time Roslyn binds the descriptor expressions against private analysis signatures and uses the same saga, handler, diagram and proof emitters as fluent workflows. The entry and terminal elements each name a typed step. A step reused at multiple positions can have a distinct `InstanceName` wherever the fluent API accepts one.

| To express | Use |
|---|---|
| A state transition implemented by a CLR step or delegate | `RunStep<TState,TStep>` or an intermediate `InlineStep<TState>` with `Name` and `Run`. |
| A discriminator and default path | `Choose<TState,TValue>` with ordered `Cases`. Supply `Value` for a match and omit it for the default. End the path with `Complete` or `Rejoin` as appropriate. |
| A bounded loop | `Repeat<TState>` with `Name`, `Until`, `Body` and `MaxIterations`. |
| A fork with a typed join | `ParallelPaths<TState,TJoin>` with one ordered step collection per arm and optional join `Options`. |
| Failure handling | `OnFailure<TState>` with an ordered handler path at workflow or fork-arm scope. |
| A diagnostic fork | `DiagnosticFork<TState>` with named anchors, permitted triggers with evidence fields, a compensation seed, and a fork limit. |
| Step policies | `StepOptions<TState>` carries the action, confidence threshold and handler, typed compensation, retry, timeout, validation, and ordered context sources. |
| Retrieved context | `RetrievalContext<TState,TCollection>` accepts a query or query factory, result count, relevance threshold, and constant or state-bound filters. |
| A human review | `StepReview<TState,TApprover>` carries the prompt, metadata, ordered options and default, deadline duration, and independent timeout and rejection paths. A review on the timeout path escalates. |

The generator reads get-only static descriptor properties and inline collections. Keep named descriptors in the same declaration as the plan. Use an expression-bodied plan when its nodes are static properties declared later in the class. An auto-property initializer follows C# static initialization order. A static constructor that reassigns a descriptor prevents the generator from establishing the topology. Supply declarative values and use the typed callbacks for application behavior. Invalid paths receive a build diagnostic. When configuration determines the topology at run time, populate a `StepPlan<TState>` from those inputs and call `plan.Compile(workflowName)`. This returns the same typed runtime definition and preserves captured delegates. Source generation requires a closed declaration at build time.

To build an approval definition separately, call `review.Compile(precedingStepId)` with the application’s existing step ID. For callers that previously built a rejection or escalation path directly, `StepRejectionPath<TState>` and `StepEscalationPath<TState>` accept an ordered `Steps` collection. Their `Compile()` methods return the existing definition types for inspection.

### What an approval migration preserves

The legacy definition records the configured timeout, labels, defaults and metadata. It stores a dynamic prompt or metadata factory's delegate description. The generated saga's review request uses its existing presentation defaults. Applications that display the authored prompt, choices or metadata must explicitly read their review definition. The configured duration on the typed definition alone does not establish the broker's timer duration. The approval, rejection, and timeout messages and their generated routing are separate migration checks.

### Check a migration

1. Build the original and migrated consumers with the same workflow identity and package versions. Compare the exported typed definitions, accounting for occurrence IDs allocated anew on each compilation.
2. Compare the generated saga sources, handlers, commands, events and diagrams. Execute the approved, rejected and timed-out paths, including stale request IDs. For persistence-sensitive changes run the original host tests against the migrated declarations.
3. For portable services compare canonical graph bytes, digest, manifest, requirements and job catalog for each role. Use the historical JSON fixture as a third input.

Use properties for new workflows. Existing code can continue calling `Workflow<TState>.Create` and passing its builder interfaces to application helpers. Existing portable catalogs can continue using `ServiceBuilder`. Both public surfaces remain available to applications compiled against earlier packages. The API inventories list the signatures covered by compatibility checks. [Typed step inventory](../../reference/step-fluent-inventory/) · [Portable service inventory](../../reference/portable-fluent-inventory/)

To check an already compiled application, build the baseline and candidate core NuGet packages. Place the baseline contracts package beside its core package. Run `scripts/verify-fluent-binary-compatibility.sh BASELINE_CORE.nupkg CANDIDATE_CORE.nupkg`. The probe builds its consumer once, replaces its core assembly, then runs calls through both public factories again.

To compare a migration across releases, run `scripts/verify-step-plan-consumer.sh CANDIDATE_FEED EXTERNAL_PACKAGE_SOURCE BASELINE_FEED`. It builds the fluent fixture from the baseline feed and the property fixture from the candidate feed, runs both, then compares their exported graphs and generated files. Omit the baseline feed to test both authoring forms in a single release.
