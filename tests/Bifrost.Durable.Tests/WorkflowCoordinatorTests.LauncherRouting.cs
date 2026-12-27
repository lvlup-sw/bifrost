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
        var takeover = (await replacement.ClaimAsync(claim.Address, claim.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That((await replacement.AdvanceAsync(takeover)).LaunchId).IsEqualTo(started.LaunchId);
        runner.Fail(TestValue.Required(started.LaunchId));
        await Assert.That((await replacement.AdvanceAsync(takeover)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        var calls = runner.ReceivedReferences.ToArray();
        await Assert.That(calls.Skip(1).Select(call => (call.Reference ?? throw new InvalidOperationException("Expected non-null value.")))).All().Satisfy(reference => reference.IsEqualTo("provider-job-17"));
        await Assert.That(calls.Select(call => call.Call)).Contains("stop");
        var issued = runner.RequestFor(started.LaunchId.Value);
        var handed = runner.Received.Where(call => call.Call is "lookup" or "stop").ToArray();
        await Assert.That(handed.Length).IsGreaterThanOrEqualTo(2);
        foreach (var (_, launch, stop) in handed)
        {
            await Assert.That(launch.LaunchId).IsEqualTo(issued.LaunchId);
            await Assert.That((launch.Request.Address, launch.Request.EffectId, launch.Request.Executable, launch.Request.ExecutionDeadline))
                .IsEqualTo((issued.Address, issued.EffectId, issued.Executable, issued.ExecutionDeadline));
            await Assert.That(stop is null || stop.Authority == takeover).IsTrue();
        }

        await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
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
        var job = ((await fixture.ReadVisitAsync(visit.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent.Job.Name;
        await fixture.ExpireLeaseAsync(visit);
        var supervisor = fixture.NewRoutedSupervisor(fallback, limits, new IsolatedWorkerLaunchers(
            new Dictionary<string, IIsolatedWorkerLauncher> { [job] = routed }));
        fallback.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        routed.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = (await supervisor.ClaimAsync(visit.Address, visit.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");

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

    [Test]
    public async Task RoutedLauncherVerifiesItsOwnResultsInsteadOfTheHostVerifier()
    {
        var fallback = new SupervisorRunner { LoseResponse = false };
        var routed = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: fallback, supervisedLimits: limits);
        var visit = await StartSupervisedAsync(fixture);
        var job = ((await fixture.ReadVisitAsync(visit.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent.Job.Name;
        await fixture.ExpireLeaseAsync(visit);
        var supervisor = fixture.NewRoutedSupervisor(fallback, limits, new IsolatedWorkerLaunchers(
            new Dictionary<string, IIsolatedWorkerLauncher> { [job] = routed }), new RejectingVerifier());
        routed.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = (await supervisor.ClaimAsync(visit.Address, visit.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");

        var started = await supervisor.AdvanceAsync(claim);
        routed.Succeed(started.LaunchId ?? throw new InvalidOperationException("Expected non-null value."), 27);

        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(routed.VerifiedArtifact?.ObjectVersion).IsEqualTo("version-one");
    }

    [Test]
    public async Task RoutedLauncherThatReconcilesIsTheOnlyReconcilerAskedAboutItsLaunches()
    {
        var fallback = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.Unknown };
        var routed = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: fallback, supervisedLimits: limits);
        var visit = await StartSupervisedAsync(fixture);
        var job = ((await fixture.ReadVisitAsync(visit.Address.InvocationId)) ?? throw new InvalidOperationException("Expected non-null value.")).Visit.Intent.Job.Name;
        await fixture.ExpireLeaseAsync(visit);
        var supervisor = fixture.NewRoutedSupervisor(fallback, limits, new IsolatedWorkerLaunchers(
            new Dictionary<string, IIsolatedWorkerLauncher> { [job] = routed }));
        routed.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = (await supervisor.ClaimAsync(visit.Address, visit.WorkId)) ?? throw new InvalidOperationException("Expected non-null value.");

        var started = await supervisor.AdvanceAsync(claim);
        routed.Fail(started.LaunchId ?? throw new InvalidOperationException("Expected non-null value."));
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(routed.Reconciled).IsEqualTo(1);
        await Assert.That(fallback.Reconciled).IsEqualTo(0);
        await Assert.That(((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Failed);
    }

    [Test]
    public async Task InProcessWorkerKeepsAHostVerifierForRoutedLaunchers()
    {
        var host = new RejectingVerifier();
        var before = new ServiceCollection();
        before.AddSingleton<IWorkerArtifactVerifier>(host);
        before.AddBifrostInProcessWorker();
        var after = new ServiceCollection();
        after.AddBifrostInProcessWorker();
        after.AddSingleton<IWorkerArtifactVerifier>(host);

        await Assert.That(before.Last(service => service.ServiceType == typeof(IWorkerArtifactVerifier)).ImplementationInstance)
            .IsSameReferenceAs(host);
        await Assert.That(after.Last(service => service.ServiceType == typeof(IWorkerArtifactVerifier)).ImplementationInstance)
            .IsSameReferenceAs(host);
        await Assert.That(before.Count(service => service.ServiceType == typeof(IIsolatedWorkerLauncher))).IsEqualTo(1);
    }

    private sealed class RejectingVerifier : IWorkerArtifactVerifier
    {
        public ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, System.Text.Json.JsonElement result,
            CancellationToken cancellationToken) => ValueTask.FromResult(false);
    }
}
