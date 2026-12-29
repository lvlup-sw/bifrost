using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "117")]
    public async Task DependenciesReadyBeforeReplay()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var token = timeout.Token;
        var schema = "p" + Guid.NewGuid().ToString("N");
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { SpendLimit = 30 };
        var ready = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var services = new ServiceCollection();
        services.AddBifrostWorkerDrain(TimeSpan.FromSeconds(1));
        await Assert.ThrowsAsync<ArgumentException>(() => Task.FromResult(
            services.AddBifrostWorkerDependency("invalid identity", (_, _) => Task.FromResult<string?>(null))));

        void RegisterDependency(IServiceCollection collection) =>
            collection.AddBifrostWorkerDrain(TimeSpan.FromSeconds(1))
                .AddBifrostWorkerDependency("inventory", (_, ct) => ready.Task.WaitAsync(ct));

        try
        {
            await using var producer = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner,
                supervisedLimits: limits, terminalFirst: true);
            var intent = (await producer.Coordinator.StartAsync(producer.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5)), token)) ?? throw new InvalidOperationException("Expected non-null value.");
            var original = await ClaimSupervisedAsync(producer, intent, token);
            var work = original.WorkId;
            await producer.ExpireLeaseAsync(original);
            await using var host = await Fixture.StartAsync(providerSchema: schema, supervisedRunner: runner,
                supervisedLimits: limits, terminalFirst: true, configureProducer: RegisterDependency);
            var supervisor = host.Supervisor;
            runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
            var drain = host.Services.GetRequiredService<DurableWorkerDrain>();
            await Assert.That(drain.IsAccepting).IsFalse();
            await Assert.That(host.Services.GetRequiredService<IHostApplicationLifetime>().ApplicationStarted.IsCancellationRequested).IsTrue();
            await Assert.That(await supervisor.ClaimAsync(intent.Address, work, token)).IsNull();
            await Assert.That(runner.StartCount).IsZero();
            ready.SetResult("inventory");
            await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
                _ => Task.FromResult(drain.IsAccepting),
                TimeSpan.FromSeconds(30),
                token);
            var recovered = TestValue.Required(await supervisor.ClaimAsync(intent.Address, work, token));
            var launch = (await supervisor.AdvanceAsync(recovered, token)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
            runner.Succeed(launch, 27);
            await Assert.That((await supervisor.AdvanceAsync(recovered, token)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
            await Assert.That(runner.StartCount).IsEqualTo(1);
        }
        finally
        {
            await DropCarrierSchemasAsync(schema);
        }
    }
}
