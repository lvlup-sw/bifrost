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
Bifrost.Services.BranchBuilder<TState> Bifrost.Services.BranchBuilder<TState>.Otherwise(string target)
Bifrost.Services.BranchBuilder<TState> Bifrost.Services.BranchBuilder<TState>.When(string label, string binding, System.Func<TState, bool> guard, string target)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.Deadline(string binding, System.Func<TState, System.DateTimeOffset> selector)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.OnCancelled(string binding, System.Func<TState, Bifrost.Services.DispatchCancellation, TState> reducer, string? target = null)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.OnFailure(string binding, System.Func<TState, Bifrost.Services.DispatchFailure, TState> reducer, string? target = null)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.OnReviewRequired(string binding, System.Func<TState, Bifrost.Services.DispatchReviewRequired, TState> reducer, string? target = null)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.OnSuccess(string binding, System.Func<TState, TResult, TState> reducer, string? target = null)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.OnSuperseded(string binding, System.Func<TState, Bifrost.Services.DispatchSupersession, TState> reducer, string? target = null)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.Operation(string binding, System.Func<TState, Bifrost.Services.OperationKey> selector)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.Request(string binding, System.Func<TState, TRequest> projection)
Bifrost.Services.DispatchBuilder<TState, TRequest, TResult> Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>.RouteOutcome(Bifrost.Services.EdgeKind disposition, string? target)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.Handler(string binding)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.In(Bifrost.Services.PoolBuilder pool)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.KeepReceiptsFor(System.TimeSpan duration)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.Recovery(Bifrost.Services.JobRecovery recovery)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.RequiresDependency(string dependency)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.RetryDurableStandaloneAttempts(int maxAttempts, System.TimeSpan delay)
Bifrost.Services.JobBuilder<TRequest, TResult> Bifrost.Services.ServiceBuilder.Job<TRequest, TResult>(string key, int version, Bifrost.Services.Schema<TRequest> input, Bifrost.Services.Schema<TResult> result)
Bifrost.Services.NodePolicyBuilder<TState> Bifrost.Services.NodePolicyBuilder<TState>.Compensate(string key, string binding, System.Func<TState, Bifrost.Services.CompensationContext, TState> reducer)
Bifrost.Services.NodePolicyBuilder<TState> Bifrost.Services.NodePolicyBuilder<TState>.Context(string policy)
Bifrost.Services.NodePolicyBuilder<TState> Bifrost.Services.NodePolicyBuilder<TState>.Diagnostic(string policy)
Bifrost.Services.NodePolicyBuilder<TState> Bifrost.Services.NodePolicyBuilder<TState>.Retry(int maxAttempts, System.TimeSpan delay)
Bifrost.Services.NodePolicyBuilder<TState> Bifrost.Services.NodePolicyBuilder<TState>.Timeout(System.TimeSpan duration)
Bifrost.Services.PoolBuilder Bifrost.Services.PoolBuilder.FairnessKey<T>(string binding, Bifrost.Services.Schema<T> input, System.Func<T, string> selector)
Bifrost.Services.PoolBuilder Bifrost.Services.PoolBuilder.OrderBy(Bifrost.Services.PoolOrdering ordering)
Bifrost.Services.PoolBuilder Bifrost.Services.PoolBuilder.PendingCapacity(int defaultCapacity, int minimum, int maximum)
Bifrost.Services.PoolBuilder Bifrost.Services.PoolBuilder.PerTenantConcurrency(int concurrency)
Bifrost.Services.PoolBuilder Bifrost.Services.PoolBuilder.Tenant<T>(string binding, Bifrost.Services.Schema<T> input, System.Func<T, string> selector)
Bifrost.Services.PoolBuilder Bifrost.Services.ServiceBuilder.Pool(string key)
Bifrost.Services.ScheduleBuilder<TRequest> Bifrost.Services.ScheduleBuilder<TRequest>.InTimeZone(string zone)
Bifrost.Services.ScheduleBuilder<TRequest> Bifrost.Services.ScheduleBuilder<TRequest>.Input(string binding, System.Func<Bifrost.Services.ScheduleOccurrence, TRequest> projection)
Bifrost.Services.ScheduleBuilder<TRequest> Bifrost.Services.ScheduleBuilder<TRequest>.OnMissed(Bifrost.Services.MissedOccurrencePolicy policy, int? replayLimit = null)
Bifrost.Services.ScheduleBuilder<TRequest> Bifrost.Services.ServiceBuilder.Schedule<TRequest, TResult>(string key, long generation, Bifrost.Services.JobBuilder<TRequest, TResult> job, Bifrost.Services.CadenceDefinition cadence)
Bifrost.Services.Schema<TRequest> Bifrost.Services.JobBuilder<TRequest, TResult>.Input
Bifrost.Services.Schema<TResult> Bifrost.Services.JobBuilder<TRequest, TResult>.Result
Bifrost.Services.Schema<TState> Bifrost.Services.WorkflowBuilder<TState>.State
Bifrost.Services.ServiceBuilder Bifrost.Builders.Service.Create(string serviceKey)
Bifrost.Services.ServiceBuilder Bifrost.Services.ServiceBuilder.Import(string key, int version, string digest)
Bifrost.Services.ServiceBuilder Bifrost.Services.ServiceBuilder.NormalizeWith(int version)
Bifrost.Services.ServiceBuilder Bifrost.Services.ServiceBuilder.RequireCapability(string capability)
Bifrost.Services.ServiceBuilder Bifrost.Services.ServiceBuilder.RequireRole(Bifrost.Services.ServiceRole role, int schemaVersion, params string[] requiredCapabilities)
Bifrost.Services.ServiceDefinition Bifrost.Services.ServiceBuilder.Build()
Bifrost.Services.VersionedKey Bifrost.Services.JobBuilder<TRequest, TResult>.Key
Bifrost.Services.VersionedKey Bifrost.Services.WorkflowBuilder<TState>.Key
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.ServiceBuilder.Workflow<TState>(string key, int version, Bifrost.Services.Schema<TState> state)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Approval(string key, string grant, string? approved, string? rejected, System.Action<Bifrost.Services.NodePolicyBuilder<TState>>? policy = null)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Branch(string key, System.Action<Bifrost.Services.BranchBuilder<TState>> configure)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Dispatch<TRequest, TResult>(string key, Bifrost.Services.JobBuilder<TRequest, TResult> job, System.Action<Bifrost.Services.DispatchBuilder<TState, TRequest, TResult>> configure, System.Action<Bifrost.Services.NodePolicyBuilder<TState>>? policy = null)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.End(string key)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.End<TMessage>(string key, string binding, Bifrost.Services.Schema<TMessage> messageSchema, int messageVersion, System.Func<TState, Bifrost.Services.CompletionReceipt, TMessage> emit)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Entry(string node)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Fork(string key, params string[] branchTargets)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.ForkArms(string key, params Bifrost.Services.ForkArm[] arms)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Join(string key, string? next, params string[] sources)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.JoinAll(string key, string? next, string binding, System.Func<TState, System.Collections.Immutable.ImmutableArray<Bifrost.Services.JoinedWorkflowArm<TState>>, TState> merge, params string[] sources)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Loop(string key, int maxIterations, string binding, System.Func<TState, bool> condition, string body, string exit)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Step(string key, string binding, System.Func<TState, TState> step, string? next = null, System.Action<Bifrost.Services.NodePolicyBuilder<TState>>? policy = null)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.Subworkflow<TChild>(string key, Bifrost.Services.WorkflowBuilder<TChild> workflow, string inputBinding, System.Func<TState, TChild> input, string completionBinding, System.Func<TState, TChild, TState> completion, string? next = null, System.Action<Bifrost.Services.NodePolicyBuilder<TState>>? policy = null)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.WithEdgeLabel(string node, Bifrost.Services.EdgeKind kind, string label)
Bifrost.Services.WorkflowBuilder<TState> Bifrost.Services.WorkflowBuilder<TState>.WithPolicy(string node, System.Action<Bifrost.Services.NodePolicyBuilder<TState>> configure)
string Bifrost.Services.PoolBuilder.Key
string Bifrost.Services.ServiceBuilder.ServiceKey
```
