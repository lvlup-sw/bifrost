---
title: Portable fluent API migration
description: Map Service.Create and its builders to property catalogs and check their compiled contracts.
---

A fixed catalog is a static partial class marked with `[Service]`. The generator reads the catalog properties, named workflow nodes, and route declarations at build time. Existing persisted graphs keep their service, workflow, node, and binding IDs when those values are preserved in the migration.

| Fluent surface | Property catalog equivalent |
| --- | --- |
| `Service.Create`, `Build`, service key | `[Service(key)]` and the generated `CompiledService` on a fixed catalog |
| `NormalizeWith`, `RequireCapability`, `RequireRole`, `Import` | `ServiceOptions.NormalizationVersion`, `RequiredCapabilities`, `RoleContracts`, `Imports` |
| `Pool`, pool key, ordering, capacity, concurrency, tenant and fairness selectors | `Pool(key)` and its named properties. Selectors carry explicit input schema and binding identities. |
| `Job`, job key, request and result schemas, pool, recovery, standalone retry, dependency, receipt retention and handler | `Job<TRequest,TResult>` and its named properties. Supply the original handler ID, including the job key when the old declaration used the default. |
| `Schedule`, generation, cadence, zone, missed occurrences, input | `Schedule<TRequest>` with its typed job reference, cadence, time zone, missed policy, replay limit, and input projection |
| `Workflow`, versioned key, state schema, entry | `[IncludesWorkflow]`, `[Workflow(key, version, stateSchema)]`, `StartWith` |
| `Step`, `Subworkflow`, both `End` overloads | Named `Step`, `Subworkflow`, `End<TState>` or `End<TState,TMessage>` properties. Bind named delegates with `[Binding]` to keep their wire IDs. |
| `Dispatch`, request, operation, deadline, all five outcome reducers, `RouteOutcome` | Typed dispatch properties and `From(dispatch)` outcome transitions. A destination can be declared independently of its reducer. |
| `Branch`, `When`, `Otherwise`, `Loop` | `Branch` and ordered guard transitions. `Loop<TState>` with iteration bound, condition, body, and exit. |
| `Fork`, `ForkArms`, `Join`, `JoinAll` | `ForkTo` with ordered targets or labeled arms. `WaitFor` with explicit predecessors, plus a typed `Merge` for `JoinAll`. |
| `Approval`, grant, approved and rejected targets | `Approval.RequiredGrant`, `IfRejectedOrTimedOut`, and the approved successor |
| `WithPolicy`, retry, timeout, compensation, context, diagnostic | Properties on the node, with `Compensation<TState>` for the visit reducer |
| `WithEdgeLabel` | The label argument of the transition, including ordered fork arms and branch cases |

The property API accepts the same public cadence factories (cron, fixed interval, jittered interval, one-shot, and custom), role and recovery enums, schema IDs, retry policy values, and module pins. Their behavior is covered by the catalog and Order Export fixtures.

The historical signature list below records overloads, argument types, defaults, generic constraints, return types and public properties. The packed migration test compares Order Export’s property catalog with the fluent declaration built against the frozen package. The generator tests separately compare the property and JSON outputs under each role. Both checks cover the normalized graph, digest and role artifacts.

## Catalogs composed at runtime

Earlier releases supported calling `Service.Create` repeatedly using values read after compilation. A static property catalog has a build-time shape. Runtime code can construct the public immutable `ServiceDefinition` model and pass it to `ServiceCompiler.Compile`; it supplies explicit identities and bindings, and the compiler validates the resulting graph. The dynamic migration test varies the configured resources and checks all three sets of role artifacts. This runtime route remains relevant to consumers who assemble their own catalogs from configuration supplied after deployment.

## Historical signatures removed in 4.0

```csharp
Strategos.Services.BranchBuilder<TState> Strategos.Services.BranchBuilder<TState>.Otherwise(string target)
Strategos.Services.BranchBuilder<TState> Strategos.Services.BranchBuilder<TState>.When(string label, string binding, System.Func<TState, bool> guard, string target)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.Deadline(string binding, System.Func<TState, System.DateTimeOffset> selector)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.OnCancelled(string binding, System.Func<TState, Strategos.Services.DispatchCancellation, TState> reducer, string? target = null)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.OnFailure(string binding, System.Func<TState, Strategos.Services.DispatchFailure, TState> reducer, string? target = null)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.OnReviewRequired(string binding, System.Func<TState, Strategos.Services.DispatchReviewRequired, TState> reducer, string? target = null)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.OnSuccess(string binding, System.Func<TState, TResult, TState> reducer, string? target = null)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.OnSuperseded(string binding, System.Func<TState, Strategos.Services.DispatchSupersession, TState> reducer, string? target = null)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.Operation(string binding, System.Func<TState, Strategos.Services.OperationKey> selector)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.Request(string binding, System.Func<TState, TRequest> projection)
Strategos.Services.DispatchBuilder<TState, TRequest, TResult> Strategos.Services.DispatchBuilder<TState, TRequest, TResult>.RouteOutcome(Strategos.Services.EdgeKind disposition, string? target)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.JobBuilder<TRequest, TResult>.Handler(string binding)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.JobBuilder<TRequest, TResult>.In(Strategos.Services.PoolBuilder pool)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.JobBuilder<TRequest, TResult>.KeepReceiptsFor(System.TimeSpan duration)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.JobBuilder<TRequest, TResult>.Recovery(Strategos.Services.JobRecovery recovery)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.JobBuilder<TRequest, TResult>.RequiresDependency(string dependency)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.JobBuilder<TRequest, TResult>.RetryDurableStandaloneAttempts(int maxAttempts, System.TimeSpan delay)
Strategos.Services.JobBuilder<TRequest, TResult> Strategos.Services.ServiceBuilder.Job<TRequest, TResult>(string key, int version, Strategos.Services.Schema<TRequest> input, Strategos.Services.Schema<TResult> result)
Strategos.Services.NodePolicyBuilder<TState> Strategos.Services.NodePolicyBuilder<TState>.Compensate(string key, string binding, System.Func<TState, Strategos.Services.CompensationContext, TState> reducer)
Strategos.Services.NodePolicyBuilder<TState> Strategos.Services.NodePolicyBuilder<TState>.Context(string policy)
Strategos.Services.NodePolicyBuilder<TState> Strategos.Services.NodePolicyBuilder<TState>.Diagnostic(string policy)
Strategos.Services.NodePolicyBuilder<TState> Strategos.Services.NodePolicyBuilder<TState>.Retry(int maxAttempts, System.TimeSpan delay)
Strategos.Services.NodePolicyBuilder<TState> Strategos.Services.NodePolicyBuilder<TState>.Timeout(System.TimeSpan duration)
Strategos.Services.PoolBuilder Strategos.Services.PoolBuilder.FairnessKey<T>(string binding, Strategos.Services.Schema<T> input, System.Func<T, string> selector)
Strategos.Services.PoolBuilder Strategos.Services.PoolBuilder.OrderBy(Strategos.Services.PoolOrdering ordering)
Strategos.Services.PoolBuilder Strategos.Services.PoolBuilder.PendingCapacity(int defaultCapacity, int minimum, int maximum)
Strategos.Services.PoolBuilder Strategos.Services.PoolBuilder.PerTenantConcurrency(int concurrency)
Strategos.Services.PoolBuilder Strategos.Services.PoolBuilder.Tenant<T>(string binding, Strategos.Services.Schema<T> input, System.Func<T, string> selector)
Strategos.Services.PoolBuilder Strategos.Services.ServiceBuilder.Pool(string key)
Strategos.Services.ScheduleBuilder<TRequest> Strategos.Services.ScheduleBuilder<TRequest>.InTimeZone(string zone)
Strategos.Services.ScheduleBuilder<TRequest> Strategos.Services.ScheduleBuilder<TRequest>.Input(string binding, System.Func<Strategos.Services.ScheduleOccurrence, TRequest> projection)
Strategos.Services.ScheduleBuilder<TRequest> Strategos.Services.ScheduleBuilder<TRequest>.OnMissed(Strategos.Services.MissedOccurrencePolicy policy, int? replayLimit = null)
Strategos.Services.ScheduleBuilder<TRequest> Strategos.Services.ServiceBuilder.Schedule<TRequest, TResult>(string key, long generation, Strategos.Services.JobBuilder<TRequest, TResult> job, Strategos.Services.CadenceDefinition cadence)
Strategos.Services.Schema<TRequest> Strategos.Services.JobBuilder<TRequest, TResult>.Input
Strategos.Services.Schema<TResult> Strategos.Services.JobBuilder<TRequest, TResult>.Result
Strategos.Services.Schema<TState> Strategos.Services.WorkflowBuilder<TState>.State
Strategos.Services.ServiceBuilder Strategos.Builders.Service.Create(string serviceKey)
Strategos.Services.ServiceBuilder Strategos.Services.ServiceBuilder.Import(string key, int version, string digest)
Strategos.Services.ServiceBuilder Strategos.Services.ServiceBuilder.NormalizeWith(int version)
Strategos.Services.ServiceBuilder Strategos.Services.ServiceBuilder.RequireCapability(string capability)
Strategos.Services.ServiceBuilder Strategos.Services.ServiceBuilder.RequireRole(Strategos.Services.ServiceRole role, int schemaVersion, params string[] requiredCapabilities)
Strategos.Services.ServiceDefinition Strategos.Services.ServiceBuilder.Build()
Strategos.Services.VersionedKey Strategos.Services.JobBuilder<TRequest, TResult>.Key
Strategos.Services.VersionedKey Strategos.Services.WorkflowBuilder<TState>.Key
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.ServiceBuilder.Workflow<TState>(string key, int version, Strategos.Services.Schema<TState> state)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Approval(string key, string grant, string? approved, string? rejected, System.Action<Strategos.Services.NodePolicyBuilder<TState>>? policy = null)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Branch(string key, System.Action<Strategos.Services.BranchBuilder<TState>> configure)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Dispatch<TRequest, TResult>(string key, Strategos.Services.JobBuilder<TRequest, TResult> job, System.Action<Strategos.Services.DispatchBuilder<TState, TRequest, TResult>> configure, System.Action<Strategos.Services.NodePolicyBuilder<TState>>? policy = null)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.End(string key)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.End<TMessage>(string key, string binding, Strategos.Services.Schema<TMessage> messageSchema, int messageVersion, System.Func<TState, Strategos.Services.CompletionReceipt, TMessage> emit)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Entry(string node)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Fork(string key, params string[] branchTargets)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.ForkArms(string key, params Strategos.Services.ForkArm[] arms)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Join(string key, string? next, params string[] sources)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.JoinAll(string key, string? next, string binding, System.Func<TState, System.Collections.Immutable.ImmutableArray<Strategos.Services.JoinedWorkflowArm<TState>>, TState> merge, params string[] sources)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Loop(string key, int maxIterations, string binding, System.Func<TState, bool> condition, string body, string exit)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Step(string key, string binding, System.Func<TState, TState> step, string? next = null, System.Action<Strategos.Services.NodePolicyBuilder<TState>>? policy = null)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.Subworkflow<TChild>(string key, Strategos.Services.WorkflowBuilder<TChild> workflow, string inputBinding, System.Func<TState, TChild> input, string completionBinding, System.Func<TState, TChild, TState> completion, string? next = null, System.Action<Strategos.Services.NodePolicyBuilder<TState>>? policy = null)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.WithEdgeLabel(string node, Strategos.Services.EdgeKind kind, string label)
Strategos.Services.WorkflowBuilder<TState> Strategos.Services.WorkflowBuilder<TState>.WithPolicy(string node, System.Action<Strategos.Services.NodePolicyBuilder<TState>> configure)
string Strategos.Services.PoolBuilder.Key
string Strategos.Services.ServiceBuilder.ServiceKey
```
