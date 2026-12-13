using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Tests;

// An operator can always read and replace a stored dependency quota, without knowing the old value; hosts still refuse to start
// against a stored quota they do not declare.
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task OperatorReadsAndReplacesAStoredQuotaWithoutTheOldValue()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var dependency = "metered-" + Guid.NewGuid().ToString("N");
        var stored = new DurableDependencyQuota { MaximumConcurrent = 2, Burst = 5, StartsPerSecond = 5m };
        var declared = new DurableDependencyQuota { MaximumConcurrent = 2, Burst = 10, StartsPerSecond = 10m };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            service: Compile(dependency: dependency),
            configureRoute: route => route with { Dependency = dependency, DependencyQuota = declared });
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        await Assert.That(await fixture.Services.GetBifrostDependencyQuotaAsync(dependency)).IsNull();
        await using (var session = fixture.Documents.LightweightSession())
        {
            session.Store(new WorkflowDependencyBucket(dependency, stored, stored.Burst, DateTimeOffset.UtcNow));
            await session.SaveChangesAsync();
        }

        await Assert.That(await fixture.Services.GetBifrostDependencyQuotaAsync(dependency)).IsEqualTo(stored);
        var startup = fixture.Services.GetServices<IHostedService>().OfType<IHostedLifecycleService>()
            .Single(service => service.GetType().Name == "SupervisorStartup");
        await Assert.That(async () => await startup.StartingAsync(CancellationToken.None)).Throws<InvalidOperationException>();
        await Assert.That(async () => await fixture.Services.ChangeBifrostDependencyQuotaAsync(dependency, new() { MaximumConcurrent = 3, Burst = 10, StartsPerSecond = 10m }))
            .Throws<InvalidOperationException>();

        await fixture.Services.ChangeBifrostDependencyQuotaAsync(dependency, declared);

        await Assert.That(await fixture.Services.GetBifrostDependencyQuotaAsync(dependency)).IsEqualTo(declared);
        await using (var session = fixture.Documents.QuerySession())
        {
            var bucket = (await session.LoadAsync<WorkflowDependencyBucket>(dependency))!;
            await Assert.That(bucket.PreviousQuota).IsEqualTo(stored);
            await Assert.That(bucket.AdjustedAt).IsNotNull();
            await Assert.That(bucket.Tokens).IsLessThanOrEqualTo(declared.Burst);
        }

        await startup.StartingAsync(CancellationToken.None);
        var claim = await StartSupervisedAsync(fixture);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).LaunchId).IsNotNull();
    }
}
