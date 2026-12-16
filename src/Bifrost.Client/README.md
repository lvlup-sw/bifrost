# LevelUp.Bifrost.Client

Create `BifrostClient` with an authenticated `HttpClient`. Use `client.Jobs(jsonOptions)` to start or recover typed jobs, `client.Inspection` to read capabilities, native or archived history, and `client.Operations` for stop, rerun and effect decisions. Each request uses that same authenticated transport. The host checks the grant for the requested operation. Preserve the original request, operation key, and deadline when retrying. After an ambiguous response the client looks up the exact retained receipt once.

## Getting started

Start the documents job on a host that maps `MapBifrostJobHttp` (see the [LevelUp.Bifrost.AspNetCore](../Bifrost.AspNetCore/README.md) example). Pass an `HttpClient` that carries the caller's credentials and the same source-generated JSON metadata the host uses. The calls are the ones an in-process producer makes on `IJobClient`. A start that the policy conceals from this caller is rejected as NotFound.

<!-- snippet: http-client -->
```csharp
var jobs = new BifrostClient(http).Jobs(AppJson.Default);
var start = await jobs.StartJobAsync(Documents.Jobs.RenderV1, new RenderRequest("invoice-42"), "invoice-42", cancellationToken);
if (start is not JobStartResult<Pdf>.Accepted { Ticket: var ticket })
{
    return null;
}

var status = await jobs.GetStatusAsync(ticket, cancellationToken);
```

## Reference

Call `client.Inspection.GetCapabilitiesAsync(job)` before offering optional actions. The reply describes the host. Each operator request still requires its own grant for the job and tenant.

| Carrier | Receipts and history | Operator actions |
| --- | --- | --- |
| Local | Retained in memory for the configured lifetime. Restart ends the receipt history. | Managed tracking can enable stop and effect-free rerun. |
| PostgreSQL | Retained across restart according to the active route. Outcome and attempt histories have separate cursors. | The host enables stop, effect-free rerun, external rerun and effect review independently. A status-only host advertises `Management = false`. |
| Historical archive | Read the migrated work ID and its original history through the archive inspection APIs. | Use the action supported by the historical record. Incomplete external-effect evidence can require operator review. |

Use `FindStatusAsync(originalRequest)` to read state for a retained admission from a host that authorizes status. The response pairs the original receipt with the current state and outcome revision. All unfinished states have revision zero. Pool and scope search accept waiting, scheduled retry, due retry, and unclassified as state filters. The call does not admit work.

Use `FindStatusByWorkIdAsync(job, workId)` when an application retains the allocated ID and exact versioned job key. This sends a read-only authenticated request. The host uses the current caller's tenant and permission to inspect the original visit. Missing, pruned, and inaccessible work return null.

Use `FindOutcomeHistoryByWorkIdAsync(job, workId, after, limit)` to read a page of committed outcomes for retained work. Start with `after = 0`. If the response has `NextAfter`, pass it as the exclusive cursor for the next page. The default page size is 50 and the maximum is 200. Each entry contains the revision, outcome kind, and committed timestamp.

Use `FindAttemptHistoryByWorkIdAsync(job, workId, after, limit)` to read tracked claim activity for retained work. Attempt history has its own exclusive cursor, starting at zero. An expiration is recorded when a later successful claim observes that a tracked lease expired. Use outcome history for committed results.

Use `SearchScopeAsync(query)` to discover retained work in one exact workflow scope and generation on an opted-in host. Pass the same versioned job, tenant, scope, generation, admission window, limit and optional state for the next page, along with the returned cursor. Use the same authenticated actor on each request. A host uses its current scope and visit policies on every page.

Use `SearchPoolAsync(query)` on a host that opted into physical pool discovery. Supply the exact job, authenticated tenant, native physical pool, UTC admission window and optional state. Keep the original query and actor when passing the returned cursor. The client verifies the pool and newest-first visible results. Narrow the admission window if the server returns 422.

Use `SearchPoolByClassAsync(query, workClass)` to select visits whose original durable route
declared that class. The caller must retain the same class across pages. Older unclassified
visits are available through the ordinary pool search.

Use `FindAttemptHistoryV2ByWorkIdAsync` to include completion correlations for authorized retained work. The `outcomeRevision` on a finished entry identifies the matching committed revision from `FindOutcomeHistoryByWorkIdAsync`. Attempt history pagination uses the event sequence.

Use `BifrostWorkActionAuditClient.GetActionAuditAsync` with the application's operator credentials to read one exact committed decision on a retained work item. Supply a `WorkDecisionTarget` with the job key, allocated work ID, and original decision ID. Hosts must opt in to the audit route.

For a worker that polls an external service, compose its outbound client with
`new RetryAfterHandler(TimeSpan.FromSeconds(30)) { InnerHandler = transport }`.
Set `HttpClient.Timeout = Timeout.InfiniteTimeSpan` so the handler owns the
total budget. Caller cancellation still applies. A bodyless GET, HEAD, OPTIONS
or TRACE receiving 429 or 503 may retry a valid Retry-After once by default.
The budget includes earlier attempts and delays. If the requested delay
reaches the remaining budget, the caller receives the original response and
can use its Retry-After to schedule a durable retry. Keep the original
operation identity and external deadline when rescheduling.

Use `ReadArchivedHistoryAsync` and `ReadArchivedActionAsync` on an archive-enabled
host. Supply the expected tenant, configured original source schema, pool and work
ID. Resume original history with the last original revision. A pruned journal
reports `HistoryExpired`. Native outcome and attempt cursors are distinct.

Use `SearchArchivedWorkAsync` to discover original IDs by pool, source-native
state or class code, original job type and a bounded UTC acceptance window.
The service requires a separate grant for the entire summary query. Exact work
history and action evidence keep their own grants. Preserve the query and actor
when resuming with a protected continuation. Use a shared data-protection key
ring for archive readers that serve the same source on multiple hosts.

On a host with `MapBifrostEffectReviews()`, use `DecideEffectAsync` with the original work ID,
case ID, decision ID, expected case revision and typed observation. Supply the expected work
revision when also committing a terminal outcome. An exact replay returns the original receipt.
Use `ReadEffectReviewAuditAsync` for the recorded actor, reason and evidence with audit credentials.

On a host that opted into `AddBifrostDurableWorkerLaunchHistory()`, use
`FindExternalWaitHistoryAsync(tenant, job, workId)` for the operator-visible
wait reason, next check, original external deadline, and number of polls observed
under the same launch. The page carries the retained work receipt. Use its
`NextAfter` launch number for continuation. Repeated polls in one launch
increase its observation count while preserving the failure budget.


`FindDependencyHistoryAsync(tenant, job, workId, after, limit)` returns current retained dependency ownership and a page of committed supervisor transitions. Use `nextAfter` for the next page. `recordedFromFirstLaunch` is false for work whose earlier launches predate recording. The dispatcher authorizes the original receipt on each read. Claim-only capacity is released on park and is excluded from retained ownership.

`Inspection.FindWorkHistoryAsync(tenant, job, workId, after, limit)` pages the immutable native work timeline by its exclusive, per-work revision. The revision orders admission, lease grants and observed expirations, supervisor state and committed outcomes in their PostgreSQL write order. Each entry carries the state, counters and external dependency facts known at that revision. The failure code uses the native classifications `ExecutionFailed` and `DeadlineElapsed`. Reconciliation identity and evidence require the current grant for that exact decision.

Existing native receipts can have `recordedFromAdmission: false`; earlier mutations have no shared revision and cannot be backfilled from timestamps. Quiesce pre-v17 writers before admitting new work for a complete cutover. Read portable archive receipts with `ReadArchivedHistoryAsync` to retain their original revisions, state codes and source-defined failure codes.

`OperateScheduleAsync(new ScheduleOperatorRequestV1(1, service, tenant, key, ScheduleOperatorActionV1.State))` reads the authorized calendar through the host's schedule operator. Use its generation and revision for guarded controls. Supply the hosted target generation for registration or replacement, and a stable request ID for manual triggers. A concealed grant returns null.

Use `ScheduleOperatorActionV1.History` to read typed changes. Pass both `Through` and `HistoryId` from the previous response as `After` and `HistoryId`. A partial page identifies an expired cursor, a different calendar incarnation, or a pre-v11 history prefix that was never recorded. Local history follows the process lifetime and the configured event-log capacity. PostgreSQL retains 1,024 changes per calendar across normal host restarts. Read `Occurrence` for the original work identity and current delivery disposition.

For an approved historical handoff, call `client.Operations.StopImportedWorkAsync(tenant, new ImportedWorkStop { Work = originalWork, SourceRevision = sourceRevision, NativeRevision = nativeRevision, Decision = decisionId, Reason = reason })`. Keep both observed revisions and reuse the decision ID after a lost response. The response contains the native stop audit. A changed revision or handoff pin yields a conflict. A missing binding or grant yields `NotFound`.
