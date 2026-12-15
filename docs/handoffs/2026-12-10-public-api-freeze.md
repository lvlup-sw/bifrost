# Public API freeze for GA: consumer-upgrade notice

**Date:** 2026-12-10
**Status:** Shipped in 4.1.0-rc.8. Requires `LevelUp.Bifrost.Contracts` 0.28.0.
**Source:** [#449](https://github.com/lvlup-sw/bifrost/issues/449), design `docs/designs/2026-12-10-public-api-freeze.md`
**Consumers:** basileus, the delivery steward, valkyrie, dynatoi

This change removes the last positional strings and same-type value pairs from the public surface before GA. Each change is a clean break. The old member is gone, and the compiler names each call site. No persisted data, schema or wire format changes.

## Caller identities and named values

| Before | After |
|---|---|
| `new RemoteJobPrincipal(tenant, actor)` | `new RemoteJobPrincipal { TenantId = tenant, ActorId = actor }` |
| `new JobHttpPrincipal(tenant, actor)` | `new JobHttpPrincipal { TenantId = tenant, ActorId = actor }` |
| `new AgentAuthority(tenant, actor, grants)` | `new AgentAuthority { Tenant = tenant, Actor = actor, Grants = grants.ToImmutableHashSet(StringComparer.Ordinal) }`. A collection expression (`Grants = [.. grants]`) also works. |
| `new AgentSessionIdentity(tenant, sessionId)` | `new AgentSessionIdentity { Tenant = tenant, SessionId = sessionId }` |
| `new HostProfile(true, false)` | `new HostProfile { RequiresDurableContinuation = true, RequiresWorkerDeployment = false }`, or `HostProfile.Development` and `HostProfile.Production`. |
| `new LocalHandlerRetry(3, budget, delay, shouldRetry)` | `new LocalHandlerRetry { MaximumAttempts = 3, Budget = budget, Delay = delay, ShouldRetry = shouldRetry }` |
| `new DurableDependencyQuota(8, 2, 4m)` | `new DurableDependencyQuota { MaximumConcurrent = 8, Burst = 2, StartsPerSecond = 4m }` |

## Typed starts

| Before | After |
|---|---|
| `if (await jobs.StartJobAsync(job, request, key) is JobStartResult.Accepted accepted) { var ticket = job.Ticket(accepted.Receipt); }` | `if (await jobs.StartJobAsync(job, request, key) is JobStartResult<TResult>.Accepted { Ticket: var ticket }) { ... }` |
| `JobStartResult` from `IJobClient.RecoverAsync` | `JobStartResult<TResult>`. The untyped `JobStartResult` stays on the transport and admission interfaces. |

## Workflows, signals and operator decisions

| Before | After |
|---|---|
| `runner.RunAsync(workflow, tenant, scope, state, typeInfo, generation: 2)` | `runner.RunAsync(workflow, new LocalWorkflowScope { Tenant = tenant, Scope = scope, Generation = 2 }, state, typeInfo)`. `Generation` is 1 when you omit it. `RunJsonAsync` changes the same way. |
| `runner.DeliverSignalAsync(tenant, scope, name, deliveryId, schema, payload, typeInfo)` | `runner.DeliverSignalAsync(new LocalWorkflowScope { Tenant = tenant, Scope = scope }, new WorkflowSignal { Name = name, DeliveryKey = deliveryId, PayloadSchema = schema }, payload, typeInfo)`. `DeliverSignalJsonAsync` changes the same way. |
| `coordinator.DeliverSignalAsync(run, name, deliveryId, schema, payload, actor)` | `coordinator.DeliverSignalAsync(run, new WorkflowSignal { Name = name, DeliveryKey = deliveryId, PayloadSchema = schema }, payload, actor)` |
| `workflows.SendSignalAsync(run, name, schema, payload, deliveryKey)` | `workflows.SendSignalAsync(run, new WorkflowSignal { Name = name, PayloadSchema = schema, DeliveryKey = deliveryKey }, payload)` |
| `client.IssueExternalRerunAsync(job, workId, decisionId, caseId, caseRevision, request)` | `client.IssueExternalRerunAsync(new EffectReviewTarget { Job = job, WorkId = workId, CaseId = caseId, DecisionId = decisionId }, caseRevision, request)`. `IRemoteJobExternalRerun` takes the principal first, then the same three values. |
| `rerunClient.IssueAsync(job, workId, decisionId, request)` | `rerunClient.IssueAsync(new EffectFreeRerunTarget { Job = job, WorkId = workId, DecisionId = decisionId }, request)`. `IRemoteJobEffectFreeRerun.IssueEffectFreeRerunAsync` takes the principal, then the same two values. |
| `client.Operations.StopImportedWorkAsync(tenant, work, sourceRevision, nativeRevision, decision, reason)` | `client.Operations.StopImportedWorkAsync(tenant, new ImportedWorkStop { Work = work, SourceRevision = sourceRevision, NativeRevision = nativeRevision, Decision = decision, Reason = reason })` |
| `StepContext.Create(workflowId, stepName, phase)` | `new StepContext { WorkflowId = workflowId, StepName = stepName, CurrentPhase = phase }`. `CorrelationId`, `ExecutionId` and `Timestamp` get new values when you omit them. |

## Hosting

| Before | After |
|---|---|
| `app.MapBifrostJobHttp(maxBodyBytes: 65_536)` | `app.MapBifrostJobHttp(options => options.MaxBodyBytes = 65_536)`. The default stays 1 MiB. |
| `services.AddBifrostDurableWorker(role, activation, deployed, json, capabilities)` | `services.AddBifrostDurableWorker(role, activation, deployed, json).WithCapabilities(capabilities)` |
| `services.AddBifrostJobClient(AppJson.Default.Options)` | Either form works. `AddBifrostJobClient`, `AddDurableWorkflowStarts` and `AddBifrostDurableWorker` also accept the `JsonSerializerContext`. |

## Knowledge (valkyrie, dynatoi)

| Before | After |
|---|---|
| `writer.RelateAsync(srcDescriptor, srcId, link, tgtDescriptor, tgtId)` | `writer.RelateAsync(new RelateRequest { SourceDescriptor = srcDescriptor, SourceId = srcId, LinkName = link, TargetDescriptor = tgtDescriptor, TargetId = tgtId })`. `UnrelateAsync` changes the same way. |
| `writer.RelateAsync(srcDescriptor, srcId, link, tgtDescriptor, tgtId, associationDescriptor, association)` | `writer.RelateAsync(relation, associationDescriptor, association)`, with `relation` a `RelateRequest`. |
| `writer.UnrelateAsync(srcDescriptor, srcId, link, tgtDescriptor, tgtId, associationDescriptor, associationId)` | `writer.UnrelateAsync(relation, new RelationAssociation { Descriptor = associationDescriptor, Id = associationId })` |
| `new OntologyNodeRef("trading", "Order", "ORD-1")` | `new OntologyNodeRef { Domain = "trading", ObjectTypeName = "Order", Key = "ORD-1" }` |
| `query.GetCandidateActions(domain, objectType, facts)`, `query.GetActionConstraintReport(domain, objectType, facts)` | `query.GetCandidateActions(new OntologyNodeRef { Domain = domain, ObjectTypeName = objectType }, facts)`, and the same for `GetActionConstraintReport`. The simple-name overloads do not change. |
| `query.GetCandidateActionsAsync(principal, domain, objectType, objectId, facts)`, `query.GetValidActionsAsync(...)` | `query.GetCandidateActionsAsync(principal, new OntologyNodeRef { Domain = domain, ObjectTypeName = objectType, Key = objectId }, facts)`. A target without `Key` throws `ArgumentException` for `target`. |

A custom `IObjectSetWriter` or `IOntologyQuery` implementation must change its signatures to match.

## Behavior to check

- `Bind` and `BindPipeline` without a work class bind the job to `PoolWorkClass.Default`, as in 4.1.0-rc.7. This is now the GA decision. Pass `PoolWorkClass.Batch` or `PoolWorkClass.Interactive` to select another class.
- A local run with a `Generation` of zero or less throws `ArgumentOutOfRangeException` for `scope`.
- An argument check on a scope or signal record names the record parameter (`scope`, `signal`, `target`, `relation` or `association`), not the old string parameter.
- The relate and unrelate methods write and remove the same rows, and the PostgreSQL provider sends the same SQL.
