# LevelUp.Bifrost.AspNetCore

Register `AddBifrostJobHttp`, typed jobs from the dispatcher manifest, and an `IJobAdmissionStore`. Map the endpoints with `MapBifrostJobHttp`. The host authenticates callers and configures submit and lookup authorization per job.

Use `UseBifrostRemoteJobAdmission` to select a carrier-independent `IRemoteJobAdmission` backend. For a visit already issued by a durable coordinator, the dispatcher host can use `AddStrategosDurableRemoteJobAdmission` and register `IRemoteWorkflowVisitAccess` to check the authenticated producer against the exact tenant, scope and generation. It admits and looks up the same allocator receipt as Wolverine delivery.


For a workflow start, register `AddBifrostWorkflowHttpIngress` and a named authorization policy for `WorkflowHttpStartResource`. Check the authenticated actor against the exact workflow, tenant, scope, and generation according to the application's grant rules. Require authentication on the application route and validate its input. Call `context.StartBifrostWorkflowAsync(policyName, run, initialState, inputs, coordinator.StartAuthenticatedAsync)` with the authorized target and return a forbidden response for a denied start. The helper resolves the actor from the authenticated principal. The durable coordinator persists it for isolated inference. Existing job routes continue to admit visits already issued by a coordinator.
