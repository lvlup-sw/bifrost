# LevelUp.Bifrost.AspNetCore

Register `AddBifrostJobHttp`, typed jobs from the dispatcher manifest, and an `IJobAdmissionStore`. Map the endpoints with `MapBifrostJobHttp`. The host authenticates callers and configures submit and lookup authorization per job.

Use `UseBifrostRemoteJobAdmission` to select a carrier-independent `IRemoteJobAdmission` backend. For a visit already issued by a durable coordinator, the dispatcher host can use `AddStrategosDurableRemoteJobAdmission` and register `IRemoteWorkflowVisitAccess` to check the authenticated producer against the exact tenant, scope and generation. It admits and looks up the same allocator receipt as Wolverine delivery.
