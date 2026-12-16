# LevelUp.Bifrost.AspNetCore

Register `AddBifrostJobHttp`, typed jobs from the dispatcher manifest, and an `IJobAdmissionStore`. Map the endpoints with `MapBifrostJobHttp`. The host authenticates callers and configures authorization for each job operation.

## Getting started

Expose the documents job from the [LevelUp.Bifrost getting-started example](../../eng/packaging/Bifrost/README.md) over HTTP. The application's authentication supplies the tenant claim (`JobHttpClaimsResolver.TenantClaim`); an `IJobStartPolicy` decides which callers may start, recover and read each job. A caller the policy conceals sees `NotFound`, as if the job did not exist.

<!-- snippet: http-policy -->
```csharp
public sealed class TenantJobPolicy : IJobStartPolicy
{
    public ValueTask<JobStartAccess> AuthorizeAsync(RemoteJobPrincipal caller, JobKeyV1 job, JobStartOperation operation,
        CancellationToken cancellationToken) =>
        ValueTask.FromResult(caller.TenantId == "tenant-a" ? JobStartAccess.Allowed : JobStartAccess.Concealed);
}
```

<!-- snippet: http-host -->
```csharp
builder.Services.AddBifrostJobHttp();
builder.Services.AddSingleton<IJobStartPolicy, TenantJobPolicy>();
builder.Services.AddBifrost(Documents.CompiledService, AppJson.Default)
    .UseLocalExecution()
    .For(Documents.Jobs.RenderV1).Use<PdfRenderer>();

var app = builder.Build();
app.UseAuthentication();
app.UseAuthorization();
app.MapBifrostJobHttp();
```

The [LevelUp.Bifrost.Client](../Bifrost.Client/README.md) example starts the job from another process.

## Reference

Use `UseBifrostRemoteJobAdmission` to select a carrier-independent `IRemoteJobAdmission` backend. For a visit already issued by a durable coordinator, the dispatcher host can use `AddBifrostDurableRemoteJobAdmission` and register `IRemoteWorkflowVisitAccess` to check the authenticated producer against the exact tenant, scope and generation. It admits and looks up the same allocator receipt as Wolverine delivery.

When an `IRemoteJobStatus` reader is registered, `MapBifrostJobHttp` also maps `POST /bifrost/v1/jobs/status`. Configure `JobHttpOperation.Status` in the job policy. The request uses the original `JobRequestV1` and `Idempotency-Key` header. The durable reader applies the same current visit policy as receipt lookup and returns the exact retained receipt, live state and committed outcome revision. Missing, pruned or inaccessible visits return no status.


For a workflow start, register `AddBifrostWorkflowHttpIngress` and a named authorization policy for `WorkflowHttpStartResource`. Check the authenticated actor against the exact workflow, tenant, scope, and generation according to the application's grant rules. Require authentication on the application route and validate its input. Call `context.StartBifrostWorkflowAsync(policyName, run, initialState, inputs, coordinator.StartAuthenticatedAsync)` with the authorized target and return a forbidden response for a denied start. The helper resolves the actor from the authenticated principal. The durable coordinator persists it for isolated inference. Existing job routes continue to admit visits already issued by a coordinator. A route for a standalone producer can call `IssueBifrostWorkflowJobAsync` with `coordinator.IssueWorkflowJobAsync` and return the result using `WireJson.Serialize`. Preserve the application-owned run identity, initial state, activation inputs and authenticated actor for start retries. A start with no first job in the requested scope can return HTTP 204.

A registered `IRemoteJobStatusByWorkId` reader also enables `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/status`. Configure `JobHttpOperation.Status` for the versioned job. The durable reader resolves the allocation inside the authenticated tenant, authorizes the current actor against its original workflow visit, then checks that the exact receipt is still retained. Unknown or unauthorized work receives the same empty 404 response.

A registered `IRemoteJobOutcomeHistory` reader enables `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/history?after=0&limit=50` under the same job status and current visit policy. A retained admission with no committed outcomes returns an empty page. The outcome projection carries only revision, kind, and committed timestamp. Lease activity has its own authorized history route.

A registered `IRemoteJobAttemptHistory` reader enables `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/attempts` under the same current visit policy. Its page size defaults to 50 and is capped at 200. Entries show a tracked attempt number, sequence, event kind, and recorded timestamp. Allocations from older versions may have no tracked events.

Register `AddBifrostDurableWorkSearch<TAccess>` in the Durable host and opt in to HTTP with `UseBifrostScopedWorkSearch`. The latter maps `POST /bifrost/v1/jobs/search` when the scope search port is available. The job's status policy, the application's scope discovery and census grant, and the current visit policy apply. A search requires the authenticated tenant, exact job, workflow scope and generation, a UTC admission window of at most 31 days, and 1 to 100 items. It can filter by current state. The returned cursor uses ASP.NET Data Protection and is bound to the original filter and authenticated actor. Hosts spanning processes must share their chosen Data Protection key ring and application discriminator to continue pages across those processes. An inaccessible scope or unavailable cursor position returns an empty 404. A changed query or invalid protected cursor returns 400. A scope census that exceeds the scan budget returns 422. The caller can narrow the admission window and restart the search.


Register `AddBifrostDurablePoolWorkSearch<TAccess>` with the application's separate native pool discovery and census grant. Opt in with `UseBifrostPoolWorkSearch` to map `POST /bifrost/v1/jobs/search/pool`. This route uses the job status policy, the authenticated tenant and current visit visibility. Supply the exact physical pool, exact versioned job, UTC admission window of at most 31 days, and 1 to 100 items. The route returns newest first and uses a separate Data Protection purpose for its actor- and filter-bound cursor. Use a shared key ring and application discriminator across HTTP hosts that serve the same pool. An inaccessible pool or cursor position returns an empty 404, a changed filter or invalid cursor returns 400, and a census over the scan budget returns 422.

Registering an `IRemoteJobAttemptHistoryV2` reader exposes `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/attempts/v2` under the same work-ID authorization as the original attempts route. The response includes tracked lease grants, observed expirations and committed finishes. A finish links its lease attempt to the exact `outcomeRevision` returned by the committed outcome history route. Interim supervisor launch retries leave the allocator lease open. Later operator decisions use the outcome history route.

To expose committed work decisions, register `AddBifrostDurableWorkActionAudit<TAccess>` with the application's operator audit policy and call `MapBifrostWorkActionAudit`. The route `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/actions/{decisionId}` uses the authenticated tenant, job status policy, current visit permission and separate exact decision audit grant. It returns the stored actor, authored decision reason when it fits the 1,024-byte audit limit, expected and committed revisions, disposition and commit time. Unknown, inaccessible and pruned admissions return an empty no-store 404.

For a protected operator rerun, register `AddBifrostDurableRemoteEffectFreeReruns` with the application's exact operator grant and map `MapBifrostEffectFreeReruns`. `BifrostEffectFreeRerunClient` submits the parent work ID, reviewed revision, decision ID and reason. Keep these values stable on retry to recover the original child ID. The command checks current visit and operator grants. It accepts a reviewed, closed, pinned effect-free launch or an exact operator cancellation for which the durable allocator proves that no lease was ever issued. Both paths check the retained visit for effect cases. The host refuses to start when that registration has no pinned effect plan and effect journal; to replace only cancelled work that never launched, register `AddBifrostDurableRemoteCancelledWorkReruns` instead. An application can separately register the authorized lineage reader.

For in-process pool readiness, call `AddHealthChecks().AddBifrostLocalPoolHealth(poolKey)` after configuring the compiled local dispatcher. A queue above 95% pending capacity reports degraded. A missing, paused or stopped pool reports unhealthy. The host chooses the health endpoint and its access policy. The check reports only aggregate pool counts.

A host with compiled local schedules can call `AddHealthChecks().AddBifrostLocalScheduleHealth()`. The check observes the actual delivery loop, including an overdue pass, a planned retry and an exhausted restart budget. It reports unhealthy if more than half of its last 100 observed dispatches failed. It uses counts from the hosted scheduler and leaves endpoint mapping to the host.
A host migrating the old `GET /pools/{pool}/work/{workId}/status/v2` caller can register `AddBifrostDurableLegacyWorkStatus()` and its own `ILegacyWorkStatusAliasResolver`, then call `MapBifrostLegacyWorkStatus()`. Each alias must resolve one exact job and physical pool for the authenticated caller. The normal job and visit grants still apply, and ancestry also requires the separate lineage grant. The legacy projection carries retained native status, attempt count, cancellation and authorized lineage. Historical retry times, provider result references and legacy retention fields have no projection on this route.

A host can also register `AddBifrostDurableLegacyWorkStopAudit<TAccess>()` and map `MapBifrostLegacyWorkStopAudit()`. The historical `GET /pools/{pool}/work/{workId}/actions/{actionId}` URL uses the same alias resolver and checks the current operator audit grant. This projection returns a committed stop with its original actor, reason, decision ID and receipt. An ordinary allocator outcome alone does not establish that the operator requested a stop.

To expose the audit of an already-issued effect-free replacement, also register `AddBifrostDurableLegacyWorkRerunAudit<TAccess>()` and the separate lineage grant. Map the historical URL once with `MapBifrostLegacyWorkAudit()`. The lookup checks the committed parent decision and discloses the child only under current lineage visibility.

A host can register `AddBifrostDurableRemoteExternalReruns<TAccess>()` with its scoped external-transfer policy and map `MapBifrostExternalReruns()`. Post the same reviewed work revision and reason to the work URL followed by `/effects/{caseId}/revisions/{caseRevision}/reruns/{decisionId}`. The reviewed case must cover the single effect pinned at launch, with verified exclusion of its last send and time left in its original replay window. The replacement keeps the original effect identity, journal and replay deadline. Read the returned child work ID through the normal lineage and status APIs. Older launches without the pinned effect declaration remain ineligible.

An archive host can call `MapBifrostArchivedWork()` after registering its principal
resolver and retained Bifrost journal. Its authenticated GET endpoints are
`/bifrost/v1/archive/{sourceSchema}/work/{workId}/history?pool=...&after=...&limit=...`
and `/bifrost/v1/archive/{sourceSchema}/work/{workId}/actions/{actionId}?pool=...`.
These read original journal entries and original action receipts. The source
schema must match the host registration. The journal derives tenant scope from
the authenticated principal and checks its history or action grant on each read.

### Process-local operator APIs

Set a positive `LocalPoolLimits.TerminalHistoryCapacity` on each pool to manage. Register `AddBifrostLocalWorkManagement<TAccess>()` together with the normal compiled local dispatcher and typed HTTP job declarations. The policy receives the authenticated actor, tenant, job, physical pool, operation and the retained work or requested scope. A count grant discloses all the tenant's retained state counts in that pool. Search rechecks read permission on every returned item.

Use `MapBifrostJobHttp()` for status by work ID, attempt and outcome history, and tenant counts. Register `UseBifrostPoolWorkSearch()` and `UseBifrostScopedWorkSearch()` for paginated discovery. Map `MapBifrostWorkStop()`, `MapBifrostWorkActionAudit()`, `MapBifrostEffectFreeReruns()` and `MapBifrostWorkRerunLineage()` for their separately granted operations. Standalone work uses generation one. Set `Scope` and `Generation` on an originating workflow request to enable scope search.

Local queue entries already have work IDs, so `ReservedPending` and `AdmittedPending` describe the same queued population. Each local handler start, completion and accepted queued stop is visible. A queued cancellation commits outcome revision one. A replacement of a retained, never-started command commits revision two on the cancelled parent, with its own decision ID, actor, reason, and child. Use `TryDispatchRetained` to capture immutable input for this operation. Terminal records, decisions and replay rights end at eviction or process exit. Use durable execution for work that must survive a host replacement.

An operator can pass the observed wire outcome revision to `BifrostWorkStopClient.RequestStopAsync(new WorkDecisionTarget { Job = job, WorkId = workId, DecisionId = decisionId }, expectedRevision, reason)`. The checked route is `/actions/{decisionId}/revisions/{expectedRevision}/stop` beneath the work URL. Pending work has outcome revision zero. A different revision conflicts, including when supplied on a retry. Repeating the original decision returns its retained audit receipt. The original stop route remains available for callers that always request cancellation of eligible work.

### Schedule operators

Register the local or PostgreSQL schedule journal, call `AddBifrostScheduleOperator<TAccess>()`, and map `MapBifrostScheduleOperator()` on the authenticated host. Implement `IScheduleOperatorAccess.AllowsAsync` for the current actor, operation, service, tenant and calendar. The host resolves an approved compiled definition for each requested target generation. Register creates an absent calendar or a newer generation of a removed calendar. Replace, pause, resume, remove and manual trigger require the original generation and revision.

The public client returns the original occurrence ID on a repeated trigger. After replacement, the same request cannot create work in the next generation. Read the receipt by its occurrence ID to see its committed disposition. Previously claimed, superseded occurrences cannot settle a newer generation.

Use `MapBifrostImportedWorkStop()` on a host with `AddDurableImportedWorkStop<TAccess>()`, a read-only historical journal and a native work stop policy. Load a manifest from the approved handoff after fencing the original writer. Each manifest entry binds its original tenant, ledger, pool, work, revision, payload and lineage to an exact native receipt and activation. The authenticated POST checks the handoff and native grants again before recording the stop.
