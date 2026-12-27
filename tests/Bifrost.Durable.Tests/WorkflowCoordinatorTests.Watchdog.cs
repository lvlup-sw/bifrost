using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    private sealed class BlockedWorkerTarget : IWorkerTarget
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task<int> GetTargetAsync(string pool, CancellationToken cancellationToken)
        {
            this.Entered.TrySetResult();
            await this.Release.Task.WaitAsync(cancellationToken);
            return 4;
        }
    }

    // Admit through a separate producer so the stalled replica cannot prevent the enqueue itself.
    [Test]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task WatchdogDistinguishesIdleFromStuck()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = timeout.Token;
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { SpendLimit = 40 };
        var blocked = new BlockedWorkerTarget();
        var schema = "p" + Guid.NewGuid().ToString("N");
        var pool = Pool + schema;
        var window = TimeSpan.FromMilliseconds(300);
        try
        {
            await using var host = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner,
                supervisedLimits: limits, terminalFirst: true, allocationLimits: new() { Pool = 4, PerTenant = 4 },
                polling: new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(25), MaxOwned = 4, ScanBatch = 4 },
                configureProducer: services =>
                {
                    services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(1));
                    services.AddKeyedSingleton<IWorkerTarget>(pool, blocked);
                    services.AddHealthChecks().AddBifrostSupervisorWatchdog(pool, 1, window);
                });
            var health = host.Services.GetRequiredService<HealthCheckService>();
            await blocked.Entered.Task.WaitAsync(ct);
            await HealthyAcrossWindowAsync(health);
            await using var producer = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner,
                supervisedLimits: limits, terminalFirst: true, allocationLimits: new() { Pool = 4, PerTenant = 4 });
            var original = (await producer.StageDispatchAsync(producer.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct, actor: "supervisor-test"))!;
            var receipt = (await producer.Dispatcher.AdmitAsync(new(original.Address))).Receipt!;
            var first = (await producer.Supervisor.ClaimAsync(original.Address, receipt.WorkId, ct))!;
            var other = (await producer.StageDispatchAsync(producer.NewRun(), Json(5), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), ct, actor: "supervisor-test"))!;
            var work = (await producer.Dispatcher.AdmitAsync(new(other.Address))).Receipt!.WorkId;
            var demand = host.Services.GetRequiredService<IWorkerDemandSource>();
            var snapshot = await demand.GetDemandAsync(pool, 1, ct);
            await Assert.That(snapshot.Blocked).IsEqualTo(1);
            await Assert.That(snapshot.Runnable).IsZero();
            await HealthyAcrossWindowAsync(health);
            await host.ExpireLeaseAsync(first);
            await Assert.That((await demand.GetDemandAsync(pool, 1, ct)).Runnable).IsGreaterThan(0);
            await Assert.That((await health.CheckHealthAsync(ct)).Status).IsEqualTo(HealthStatus.Healthy);
            await Task.Delay(window + TimeSpan.FromMilliseconds(50), ct);
            await Assert.That((await health.CheckHealthAsync(ct)).Status).IsEqualTo(HealthStatus.Unhealthy);
            await Assert.That(host.Services.GetRequiredService<DurableWorkerDrain>().IsAccepting).IsFalse();
            blocked.Release.SetResult();
            await Assert.That(await host.Supervisor.ClaimAsync(first.Address, first.WorkId, ct)).IsNull();
            await using var peer = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner,
                supervisedLimits: limits, terminalFirst: true, allocationLimits: new() { Pool = 4, PerTenant = 4 },
                configureProducer: services =>
                {
                    services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(1));
                    services.AddHealthChecks().AddBifrostSupervisorWatchdog(pool, 1, window);
                });
            var supervisor = peer.Supervisor;
            runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
            var replacement = (await supervisor.ClaimAsync(first.Address, first.WorkId, ct))!;
            await Assert.That(replacement.LeaseId).IsNotEqualTo(first.LeaseId);
            await Assert.That((await supervisor.AdvanceAsync(first, ct)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
            var launch = (await supervisor.AdvanceAsync(replacement, ct)).LaunchId!.Value;
            runner.Succeed(launch, 27);
            await Assert.That((await supervisor.AdvanceAsync(replacement, ct)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That(runner.StartCount).IsEqualTo(1);
            peer.Services.GetRequiredService<DurableWorkerDrain>().BeginDrain();
            await Assert.That(await supervisor.ClaimAsync(other.Address, work, ct)).IsNull();
            await HealthyAcrossWindowAsync(peer.Services.GetRequiredService<HealthCheckService>());
        }
        finally
        {
            blocked.Release.TrySetResult();
            await DropCarrierSchemasAsync(schema);
        }

        async Task HealthyAcrossWindowAsync(HealthCheckService service)
        {
            await Assert.That((await service.CheckHealthAsync(ct)).Status).IsEqualTo(HealthStatus.Healthy);
            await Task.Delay(window + TimeSpan.FromMilliseconds(50), ct);
            await Assert.That((await service.CheckHealthAsync(ct)).Status).IsEqualTo(HealthStatus.Healthy);
        }
    }
}
