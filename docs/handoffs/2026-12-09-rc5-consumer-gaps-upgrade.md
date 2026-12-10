# rc.5 consumer gaps: consumer-upgrade notice

**Date:** 2026-12-09
**Status:** Shipped in 4.1.0-rc.7.
**Source:** the 4.1.0-rc.5 consumer gap register; design [2026-12-09-rc5-consumer-gaps](../designs/2026-12-09-rc5-consumer-gaps.md).

This release closes the consumer gaps that were still open on main. One change breaks source: the isolated worker launcher contract. One change breaks binaries only: the `InProcessWorkerLauncher` constructor gains an optional logger, so rebuild any code that constructs it. Everything else is new surface or a behavior change that is listed under "Behavior to check". Workflow schedule targets (S1), the schedule `occurrences` operator action (S6) and generated schedule bindings (S7) are also in this release. The [schedules notice](2026-12-09-schedule-workflow-targets-consumer-upgrade.md) covers them. This notice replaces the launcher section of the [4.0.0 follow-up notice](2026-12-07-rc-after-4.0.0-consumer-upgrade.md).

## Replace each call

| Before | After |
|---|---|
| `LookupAsync(Guid launchId, ct)`, `LookupAsync(Guid launchId, string? externalReference, ct)` | `LookupAsync(IsolatedWorkerLaunch launch, ct)`. `launch.Request` is the stored `IsolatedWorkerRequest`; `launch.ExternalReference` is the provider reference; `launch.LaunchId` is the ID. |
| `StartAsync(IsolatedWorkerRequest request, SupervisedClaim claim, ct)` | `StartAsync(IsolatedWorkerLaunch launch, SupervisedClaim claim, ct)` |
| `StopAsync(Guid launchId, SupervisedClaim claim, ct)`, `StopAsync(Guid launchId, SupervisedClaim claim, RecoveryEpoch epoch, ct)`, `StopRetiredAsync(Guid launchId, RecoveryScope scope, ct)` and their `externalReference` overloads | `StopAsync(IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, ct)`. `stop.Authority` is the live claim, or null for a retirement (`stop.Retired`); `stop.Scope` is always set; `stop.Epoch` is set on a recovery-protected host. |
| A launcher's own map from launch ID to request | Remove it. Read `launch.Request`. |
| A launcher's own map from launch ID to provider job ID | Read `launch.ExternalReference` first. It is null until a start or lookup returns one, for example after a start that timed out. If the provider cannot find a job by its launch ID, keep the map and use it when `ExternalReference` is null. |
| `new InProcessWorkerLauncher(handlers, scopes, outputs, clock)` in a binary built against an earlier package | Rebuild against this release. The source call compiles unchanged. The constructor now ends with an optional `ILogger<InProcessWorkerLauncher>`, and the old signature is removed. |
| Throwing or returning `Unknown` when the provider is rate limiting | `return IsolatedWorkerObservation.Deferred(DateTimeOffset retryAt, "rate limited");` from `StartAsync`. |
| `AddBifrostEffectFreeWorkReruns<TAccess>()` or `AddBifrostDurableRemoteEffectFreeReruns<TAccess>()` on a host without an effect plan, used only to replace cancelled work | `AddBifrostCancelledWorkReruns<TAccess>()` or `AddBifrostDurableRemoteCancelledWorkReruns<TAccess>()`. |
| `ChangeBifrostDependencyQuotaAsync(key, expected, replacement)` after reading the old quota out of band | `GetBifrostDependencyQuotaAsync(key)` to read it, or `ChangeBifrostDependencyQuotaAsync(key, replacement)` without it. First register the replacement quota on the host that makes the call. If that host still declares the old quota, the call throws before it changes storage. |
| A loop over `dispatcher.Schedules` calling `RegisterAsync(new WorkflowSchedule(..., anchor))` on every deployment | `journal.InstallCatalogSchedulesAsync(new CatalogScheduleInstallation { Dispatcher = dispatcher, GraphDigest = graphDigest, Service = service, Tenant = tenant, Anchor = anchor })`. It keeps each stored anchor. |
| Bumping a schedule's generation only because the graph digest changed | Keep the generation. The registration answers `Rebound` and the cadence carries over. |
| Deleting `bifrost_schedule.capacity` rows by hand to change schedule limits | `journal.ChangeScheduleLimitsAsync(service, replacement)`, then deploy hosts configured with the replacement. |
| A hand-copied list of meter and activity source names | `BifrostTelemetry.MeterNames` and `BifrostTelemetry.ActivitySourceNames`. |

A launcher before and after:

```csharp
// Before
public async ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, SupervisedClaim claim, CancellationToken ct)
{
    var job = this.jobs[launchId];               // the launcher's own table
    await provider.CancelAsync(job, ct);
    return IsolatedWorkerObservation.Stopped(...);
}

// After
public async ValueTask<IsolatedWorkerObservation> StopAsync(IsolatedWorkerLaunch launch, IsolatedWorkerStop stop, CancellationToken ct)
{
    // ExternalReference is null until the provider returns one. This provider names each job by its launch ID.
    // A provider that assigns its own job IDs keeps its map and reads it here when ExternalReference is null.
    var job = launch.ExternalReference ?? launch.LaunchId.ToString("N");
    await (stop.Retired ? provider.RetireAsync(job, ct) : provider.CancelAsync(job, ct));
    return IsolatedWorkerObservation.Stopped(...);
}
```

## Behavior to check

- **Launcher calls are bounded.** `SupervisorLimits.LauncherCallTimeout` must be below half the heartbeat lease, or registration fails. A start that throws or hangs keeps its claim and is looked up again; it is no longer treated as failed. An `Unknown` lookup is rechecked after one second, doubling to one minute.
- **External deadline.** A confirmed stop at the external deadline goes to review unless the route sets `ExternalDeadlineOutcome = ExternalDeadlineOutcome.Fail`, which fails the step with `ExternalDeadlineElapsed`.
- **Deferral.** A deferral does not spend an attempt and refunds the dependency token. A retry at or past the external deadline fails the step with `DeferredPastDeadline`. A deferral without a time, or from a lookup, is read as `Unknown`.
- **Reconciler routing.** A routed launcher that implements `IWorkerEffectReconciler` now answers for its own launches instead of the host's reconciler.
- **Typed start over the limit.** `StartWorkflowAsync` over the pending limit returns `WorkflowStartResult.Rejected(JobStartFailure.Full)` and leaves no run, visit or case, also inside a caller transaction. Before, the run was created and its first visit overloaded.
- **Repeated starts.** A start with the same run identity and state by a different actor or work class is a duplicate and returns the first start's dispatch. The first actor and class stay on the run. A different state still throws `WorkflowStartConflictException`.
- **Rerun registration.** A host that registers effect-free reruns without `IWorkerEffectPlan` and `WorkflowEffectJournal` now fails at startup, naming the missing service.
- **Work class.** The class always selects the pending watermark and `RoutePerTenant`. It changes grant order only on a pool with `AllocationLimits.VirtualPriority`. The 4.1 changelog said otherwise and is corrected.
- **Tenant counts** are a pool-wide census of the physical pool. Put a job on its own physical pool to count or cap it alone.
- **Aspire.** `WithBifrostTelemetry` sets its experimental variables only in run mode, so a published manifest no longer carries them.
- **Hosts.** Configure the PostgreSQL data source with the `UseBifrostWorkflowPostgresql` overload that takes `Action<IServiceProvider, NpgsqlDataSourceBuilder>`. Durable routes supply their pools and dependencies to host preflight through `IHostResourceSource`; do not copy them into `HostRegistration.Resources`.
- **Schedule health.** Add `AddBifrostPostgresScheduleHealth(maxLag: ...)` to the health checks of a host that delivers schedules.
