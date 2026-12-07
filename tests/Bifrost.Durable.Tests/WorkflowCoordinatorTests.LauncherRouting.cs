using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

using Microsoft.Extensions.DependencyInjection;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task LauncherExternalReferenceIsStoredAndPassedToEveryLaterLookupAndStop()
    {
        var runner = new SupervisorRunner { LoseResponse = false, ReportedReference = "provider-job-17" };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);

        var started = await fixture.Supervisor.AdvanceAsync(claim);
        await Assert.That(started.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(runner.ReceivedReferences.Single()).IsEqualTo(("lookup", (string?)null));

        await fixture.ExpireLeaseAsync(claim);
        var replacement = fixture.NewSupervisor(runner, limits);
        runner.VerifyAuthority = replacement.VerifyLaunchAuthorityAsync;
        var takeover = (await replacement.ClaimAsync(claim.Address, claim.WorkId))!;
        await Assert.That((await replacement.AdvanceAsync(takeover)).LaunchId).IsEqualTo(started.LaunchId);
        runner.Fail(started.LaunchId!.Value);
        await Assert.That((await replacement.AdvanceAsync(takeover)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        var calls = runner.ReceivedReferences.ToArray();
        await Assert.That(calls.Skip(1).Select(call => call.Reference)).All().Satisfy(reference => reference.IsEqualTo("provider-job-17"));
        await Assert.That(calls.Select(call => call.Call)).Contains("stop");
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
    }

    [Test]
    public async Task RoutedLauncherServesItsJobWhileTheDefaultLauncherServesNone()
    {
        var fallback = new SupervisorRunner { LoseResponse = false };
        var routed = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: fallback, supervisedLimits: limits);
        var visit = await StartSupervisedAsync(fixture);
        var job = (await fixture.ReadVisitAsync(visit.Address.InvocationId))!.Visit.Intent.Job.Name;
        await fixture.ExpireLeaseAsync(visit);
        var supervisor = fixture.NewRoutedSupervisor(fallback, limits, new IsolatedWorkerLaunchers(
            new Dictionary<string, IIsolatedWorkerLauncher> { [job] = routed }));
        fallback.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        routed.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = (await supervisor.ClaimAsync(visit.Address, visit.WorkId))!;

        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(routed.StartCount).IsEqualTo(1);
        await Assert.That(fallback.StartCount).IsEqualTo(0);
    }

    [Test]
    public async Task RoutedLaunchersRegisterOncePerJob()
    {
        var services = new ServiceCollection();
        var runner = new SupervisorRunner();
        services.AddBifrostIsolatedWorkerLauncher("render", _ => runner);
        services.AddBifrostIsolatedWorkerLauncher("index", _ => runner);
        await Assert.That(() => services.AddBifrostIsolatedWorkerLauncher("render", _ => runner)).Throws<InvalidOperationException>();
        await using var provider = services.BuildServiceProvider();
        var launchers = provider.GetRequiredService<IsolatedWorkerLaunchers>();
        await Assert.That(launchers.Find("render")).IsSameReferenceAs(runner);
        await Assert.That(launchers.Find("other")).IsNull();
    }
}
