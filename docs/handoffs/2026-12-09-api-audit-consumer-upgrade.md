# Getting-started API audit: consumer-upgrade notice

**Date:** 2026-12-09
**Status:** Shipped in 4.1.0-rc.7. Requires `LevelUp.Bifrost.Contracts` 0.22.0.
**Source:** [#441](https://github.com/lvlup-sw/bifrost/issues/441)

The audit replaced the public shapes that compiled when called wrongly, or that made the first job harder to write than the README suggested. Every change is a clean break: the old member is gone and the compiler names each call site. No persisted data or wire format changes.

## Replace each call

| Before | After |
|---|---|
| `new Job<TRequest, TResult>("render", 1, "render.input.v1", "render.result.v1") { HandlerKey = "render", Pool = Renders }` | `new Job<TRequest, TResult>("render", 1) { Pool = Renders }`. Keep `InputSchema`, `ResultSchema` or `HandlerKey` as init properties only when they differ from `render.input.v1`, `render.result.v1` and `render`. |
| `services.AddScoped<PdfRenderer>(); ... .For(job).Use<PdfRenderer>()` | `.For(job).Use<PdfRenderer>()`. The registration is no longer needed; an existing one is kept. |
| `UseLocalExecution(new Dictionary<string, LocalPoolLimits> { ["renders"] = new(16, 16, 1, TimeSpan.Zero) }, new LocalReceiptOptions(16, TimeSpan.FromMinutes(5)))` | `UseLocalExecution(options => { options.ReceiptCapacity = 16; options.ReceiptLifetime = TimeSpan.FromMinutes(5); options.ConfigurePool(Documents.Renders, limits => limits with { Pending = 16, PendingPerTenant = 16, Concurrency = 1 }); })` |
| `new LocalPoolLimits(64, 16, 4, TimeSpan.Zero)`, `new PendingCapacity(32, 8, 64)`, `new AllocationLimits(2, 2)` | `new LocalPoolLimits { Pending = 64, PendingPerTenant = 16, Concurrency = 4 }`, `new PendingCapacity { Default = 32, Minimum = 8, Maximum = 64 }`, `new AllocationLimits { Pool = 2, PerTenant = 2 }`. The same applies to `WorkflowPendingLimits`, `DurableFairnessLimits`, `DurableClassWatermarks`, `PortableScheduleSourceSettings` and the local priority, autoscaling, fairness and observation types. |
| `AddBifrostHostProfile(profile, file: "Program.cs", line: 12)` | `AddBifrostHostProfile(profile, HostConfigurationSource.CSharp("Program.cs", 12))`, or omit the source. |
| `AddBifrost(service, AppJson.Default.Options)` | Either form works; `AddBifrost(service, AppJson.Default)` also accepts the context. |
| `AddScoped(_ => new RemoteJobPrincipal { TenantId = "local", ActorId = "in-process" }); AddSingleton<IJobStartPolicy, AllowAll>()` for in-process producers | Remove both. Local execution allows in-process callers until the application registers its own principal and policy. |
| `jobs.GetStatusAsync(job, Guid.Parse(receipt.WorkId))`, `jobs.GetResultAsync(job, Guid.Parse(receipt.WorkId))` | `var ticket = job.Ticket(receipt);` then `jobs.GetStatusAsync(ticket)` and `jobs.GetResultAsync(ticket)`. Use `job.Ticket(workId)` for scheduled or recovered work. |
| `new SupervisorLimits("budget", 1, 1, 10, 2, 1, wait, lease, timeout)`, `new SupervisorPollingPolicy(interval, 2, 8)`, `new WorkerScalingPolicy(0, 8, 4)`, `new AgentLimits(0, 0, 16)` | `new SupervisorLimits { Budget = "budget", CpuSlots = 1, ... }`, `new SupervisorPollingPolicy { Interval = interval, MaxOwned = 2, ScanBatch = 8 }`, `new WorkerScalingPolicy { MinWorkers = 0, MaxWorkers = 8, ResourceCapacity = 4 }`, `new AgentLimits { EvidenceItems = 0, EvidenceBytes = 0, ToolCalls = 16 }` |
| `IJobResultTransport`, `IStandaloneJobResults` | Implement `GetResultAsync` on `IJobStartTransport` or `IStandaloneJobStore`. |
| `options.UseBifrostDurableWorkflow(connection, "docs", "messages", "queues", roles)` | `options.UseBifrostDurableWorkflow(connection, new DurableWorkflowSchemas { Documents = "docs", Messages = "messages", Queues = "queues" }, roles)`. `UseBifrostWorkflowPostgresql` takes the same type. |

## Behavior to check

- `Bind` and `BindPipeline` without a work class now admit as `PoolWorkClass.Default`, not `Batch`. Pass `PoolWorkClass.Batch` where batch priority was intended.
- A host that registers its own `RemoteJobPrincipal`, or calls `AddBifrostJobHttp`, with local execution and no `IJobStartPolicy` now fails at startup instead of denying every caller.
- `job.Ticket(receipt)` checks that the receipt belongs to the job handle and throws `ArgumentException` otherwise.
- `SupervisorLimits`, `SupervisorPollingPolicy` and `WorkerScalingPolicy` check their cross-field rules when the supervisor or scaler is registered or built, not when the object is created.
