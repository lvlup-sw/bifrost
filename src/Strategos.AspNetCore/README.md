# LevelUp.Bifrost.AspNetCore

Register `AddBifrostJobHttp`, typed jobs from the dispatcher manifest, and an `IJobAdmissionStore`. Map the endpoints with `MapBifrostJobHttp`. The host authenticates callers and configures authorization for each job operation.

Use `UseBifrostRemoteJobAdmission` to select a carrier-independent `IRemoteJobAdmission` backend. For a visit already issued by a durable coordinator, the dispatcher host can use `AddStrategosDurableRemoteJobAdmission` and register `IRemoteWorkflowVisitAccess` to check the authenticated producer against the exact tenant, scope and generation. It admits and looks up the same allocator receipt as Wolverine delivery.

When an `IRemoteJobStatus` reader is registered, `MapBifrostJobHttp` also maps `POST /bifrost/v1/jobs/status`. Configure `JobHttpOperation.Status` in the job policy. The request uses the original `JobRequestV1` and `Idempotency-Key` header. The durable reader applies the same current visit policy as receipt lookup and returns the exact retained receipt, live state and committed outcome revision. Missing, pruned or inaccessible visits return no status.


For a workflow start, register `AddBifrostWorkflowHttpIngress` and a named authorization policy for `WorkflowHttpStartResource`. Check the authenticated actor against the exact workflow, tenant, scope, and generation according to the application's grant rules. Require authentication on the application route and validate its input. Call `context.StartBifrostWorkflowAsync(policyName, run, initialState, inputs, coordinator.StartAuthenticatedAsync)` with the authorized target and return a forbidden response for a denied start. The helper resolves the actor from the authenticated principal. The durable coordinator persists it for isolated inference. Existing job routes continue to admit visits already issued by a coordinator.

A registered `IRemoteJobStatusByWorkId` reader also enables `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/status`. Configure `JobHttpOperation.Status` for the versioned job. The durable reader resolves the allocation inside the authenticated tenant, authorizes the current actor against its original workflow visit, then checks that the exact receipt is still retained. Unknown or unauthorized work receives the same empty 404 response.

A registered `IRemoteJobOutcomeHistory` reader enables `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/history?after=0&limit=50` under the same job status and current visit policy. A retained admission with no committed outcomes returns an empty page. The outcome projection carries only revision, kind, and committed timestamp. The lease and attempt event journal is a separate internal surface.

A registered `IRemoteJobAttemptHistory` reader enables `GET /bifrost/v1/jobs/by-work/{service}/{job}/{version}/{workId}/attempts` under the same current visit policy. Its page size defaults to 50 and is capped at 200. Entries show a tracked attempt number, sequence, event kind, and recorded timestamp. Allocations from older versions may have no tracked events.
