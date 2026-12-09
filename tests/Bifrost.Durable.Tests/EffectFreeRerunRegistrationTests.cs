using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Bifrost.Durable.Tests;

// Effect-free reruns need the pinned effect plan and its journal; without them only unlaunched cancelled work could be replaced,
// so the host does not start. Replacing only that work is its own registration.
public sealed class EffectFreeRerunRegistrationTests
{
    [Test]
    public async Task EffectFreeRerunsWithoutAnEffectPlanFailStartupNamingIt()
    {
        using var host = Build(plan: false, journal: true);
        var refused = await Assert.That(async () => await host.StartAsync()).Throws<InvalidOperationException>();
        await Assert.That(refused!.Message).Contains(nameof(IWorkerEffectPlan));
    }

    [Test]
    public async Task EffectFreeRerunsWithoutAnEffectJournalFailStartupNamingIt()
    {
        using var host = Build(plan: true, journal: false);
        var refused = await Assert.That(async () => await host.StartAsync()).Throws<InvalidOperationException>();
        await Assert.That(refused!.Message).Contains(nameof(WorkflowEffectJournal));
    }

    [Test]
    public async Task EffectFreeRerunsWithThePlanAndJournalStart()
    {
        using var host = Build(plan: true, journal: true);
        await host.StartAsync();
        await host.StopAsync();
    }

    [Test]
    public async Task CancelledWorkRerunsNeedNoEffectPlanAndRegisterTheSameIssuer()
    {
        using var host = Build(plan: false, journal: false, cancelledOnly: true);
        await host.StartAsync();
        await Assert.That(host.Services.GetRequiredService<IServiceProviderIsService>().IsService(typeof(DurableWorkReruns))).IsTrue();
        await host.StopAsync();
    }

    [Test]
    public async Task RemoteEffectFreeRerunsCarryTheSameStartupCheck()
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddBifrostDurableRemoteEffectFreeReruns<AllowAll>();
        await Assert.That(builder.Services.Any(service => service.ServiceType == typeof(IHostedService) &&
            service.ImplementationType?.Name == "EffectFreeRerunPreflight")).IsTrue();
    }

    // Registration is what the check reads; the journal factory throws because it is never resolved.
    private static IHost Build(bool plan, bool journal, bool cancelledOnly = false)
    {
        var builder = Host.CreateApplicationBuilder();
        if (cancelledOnly)
        {
            builder.Services.AddBifrostCancelledWorkReruns<AllowAll>();
        }
        else
        {
            builder.Services.AddBifrostEffectFreeWorkReruns<AllowAll>();
        }

        if (plan)
        {
            builder.Services.AddSingleton<IWorkerEffectPlan, EffectFreePlan>();
        }

        if (journal)
        {
            builder.Services.AddSingleton<WorkflowEffectJournal>(_ => throw new InvalidOperationException("not resolved"));
        }

        return builder.Build();
    }

    private sealed class EffectFreePlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => [];
    }

    private sealed class AllowAll : IWorkflowWorkRerunAccess
    {
        public ValueTask<bool> AllowsAsync(
            RemoteJobPrincipal principal, DispatchIntent intent, WorkflowWorkRerun rerun, CancellationToken cancellationToken) =>
            ValueTask.FromResult(true);
    }
}
