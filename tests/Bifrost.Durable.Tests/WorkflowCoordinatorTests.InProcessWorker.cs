using Microsoft.Extensions.DependencyInjection;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;
using Bifrost.Execution.Continuation;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task InProcessWorkerRunsSupervisedStepsBesideTheSupervisor()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var seen = new TaskCompletionSource<JobAttemptContext>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (input, attempt, _) =>
            {
                seen.TrySetResult(attempt);
                return ValueTask.FromResult(27);
            });
        var supervisor = fixture.Supervisor;
        var claim = await StartSupervisedAsync(fixture);
        var started = await supervisor.AdvanceAsync(claim, ct);
        var attempt = await seen.Task.WaitAsync(ct);
        await Assert.That(attempt.WorkId).IsEqualTo(claim.WorkId);
        await Assert.That(attempt.AttemptId).IsEqualTo(started.LaunchId!.Value);

        var disposition = SupervisorDisposition.Waiting;
        while (disposition == SupervisorDisposition.Waiting)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(20), ct);
            disposition = (await supervisor.AdvanceAsync(claim, ct)).Disposition;
        }

        await Assert.That(disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!;
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);
    }

    [Test]
    public async Task InProcessWorkerCancelsAStoppedStepAndReportsItStopped()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: async (input, _, token) =>
            {
                entered.TrySetResult();
                using var registration = token.Register(() => cancelled.TrySetResult());
                await Task.Delay(System.Threading.Timeout.InfiniteTimeSpan, token);
                return input;
            });
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId!.Value;
        await entered.Task.WaitAsync(ct);

        await using var scope = fixture.OpenEffectScope();
        var launcher = scope.ServiceProvider.GetRequiredService<InProcessWorkerLauncher>();
        await Assert.That((await launcher.LookupAsync(launch, ct)).State).IsEqualTo(IsolatedWorkerState.Running);
        var stopped = await launcher.StopRetiredAsync(launch, ct);
        await cancelled.Task.WaitAsync(ct);
        await Assert.That(stopped.State).IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That(stopped.ActualSpend).IsEqualTo(0L);
        await Assert.That((await launcher.LookupAsync(launch, ct)).State).IsEqualTo(IsolatedWorkerState.Stopped);
        await Assert.That((await launcher.StopRetiredAsync(Guid.NewGuid(), ct)).State).IsEqualTo(IsolatedWorkerState.Stopped);
    }

    [Test]
    public async Task InProcessWorkerReplacesOnlyAnUnregisteredDefaultLauncher()
    {
        var services = new ServiceCollection();
        services.AddBifrostInProcessWorker();
        services.AddBifrostInProcessWorker();
        await Assert.That(services.Count(service => service.ServiceType == typeof(IIsolatedWorkerLauncher))).IsEqualTo(1);

        var isolated = new ServiceCollection();
        isolated.AddSingleton<IIsolatedWorkerLauncher>(new SupervisorRunner());
        await Assert.That(() => isolated.AddBifrostInProcessWorker()).Throws<InvalidOperationException>();
    }
}
