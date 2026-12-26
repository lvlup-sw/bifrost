using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task InProcessFinalFailureEndsTheStepFailedWithItsReasonAndNoRetry()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        int invocations = 0;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            supervisedRetry: true, effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (_, _, _) =>
            {
                Interlocked.Increment(ref invocations);
                throw new NonRetryableJobException("description is not valid JSON");
            });
        var claim = await StartSupervisedAsync(fixture);
        await fixture.Supervisor.AdvanceAsync(claim, ct);

        var disposition = await AdvanceWhileWaitingAsync(fixture, claim, ct);

        await Assert.That(disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Outcome.Reason).IsEqualTo("description is not valid JSON");
        await Assert.That(Volatile.Read(ref invocations)).IsEqualTo(1);
    }

    [Test]
    public async Task InProcessOrdinaryFailureStillSchedulesARetry()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(40));
        var ct = timeout.Token;
        int invocations = 0;
        await using var fixture = await Fixture.StartAsync(supervisedLimits: NewSupervisorLimits(), terminalFirst: true, effects: true,
            supervisedRetry: true, effectPlan: new FixtureRerunEffectPlan(), inProcessWorker: (_, _, _) =>
            {
                Interlocked.Increment(ref invocations);
                throw new InvalidOperationException("provider unavailable");
            });
        var claim = await StartSupervisedAsync(fixture);
        var first = (await fixture.Supervisor.AdvanceAsync(claim, ct)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");

        var launch = await ReadLaunchWhenClosedAsync(fixture, claim, first, ct);

        await Assert.That(launch.RetryAt).IsNotNull();
        await Assert.That(launch.FinalFailureReason).IsNull();
        await Assert.That(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).IsNull();
    }

    [Test]
    public async Task RoutedFinalFailureWithSafeRetryEndsFailedWithoutASecondLaunch()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), supervisedRetry: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.FailFinally(launch, "repositories unknown");

        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Outcome.Reason).IsEqualTo("repositories unknown");
        await Assert.That(runner.StartCount).IsEqualTo(1);
    }

    [Test]
    public async Task RoutedFinalFailureKeepsItsMarkWhenTheStopIsConfirmedLater()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry, ConfirmStop = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), supervisedRetry: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.FailFinally(launch, "catalog says the KPI does not exist");

        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        runner.ConfirmStop = true;
        runner.Stop(launch);
        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Outcome.Reason).IsEqualTo("catalog says the KPI does not exist");
        await Assert.That(runner.StartCount).IsEqualTo(1);
    }

    [Test]
    public async Task RoutedFinalFailureGoesToReviewWhenTheEffectOccurred()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.Occurred };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), supervisedRetry: true);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await fixture.Supervisor.AdvanceAsync(claim)).LaunchId ?? throw new InvalidOperationException("Expected non-null value.");
        runner.FailFinally(launch, "repositories unknown");

        await Assert.That((await fixture.Supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);

        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(outcome.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
    }

    [Test]
    public async Task FinalFailureReasonIsBoundedAndNeverEmpty()
    {
        await Assert.That(SupervisorStore.BoundFinalReason(null)).IsEqualTo(SupervisorStore.DefaultFinalFailureReason);
        await Assert.That(SupervisorStore.BoundFinalReason(" ")).IsEqualTo(SupervisorStore.DefaultFinalFailureReason);
        await Assert.That(SupervisorStore.BoundFinalReason(new string('x', 256)).Length).IsEqualTo(256);
        await Assert.That(SupervisorStore.BoundFinalReason(new string('x', 257)).Length).IsEqualTo(256);
        await Assert.That(SupervisorStore.BoundFinalReason("short")).IsEqualTo("short");
    }

    private static async Task<SupervisorDisposition> AdvanceWhileWaitingAsync(Fixture fixture, SupervisedClaim claim, CancellationToken ct)
    {
        var disposition = SupervisorDisposition.Waiting;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                disposition = (await fixture.Supervisor.AdvanceAsync(claim, token)).Disposition;
                return disposition != SupervisorDisposition.Waiting;
            },
            TimeSpan.FromMinutes(1),
            ct);

        return disposition;
    }

    private static async Task<WorkflowSupervisorLaunch> ReadLaunchWhenClosedAsync(
        Fixture fixture, SupervisedClaim claim, Guid launchId, CancellationToken ct)
    {
        WorkflowSupervisorLaunch? closed = null;
        await Bifrost.Tests.Shared.DeterministicLatch.PollUntilAsync(
            async token =>
            {
                await fixture.Supervisor.AdvanceAsync(claim, token);
                var launch = (await SqlSupervisorAndBatchStore.LoadLaunchAsync(fixture.Documents, launchId, token))
                    ?? throw new InvalidOperationException("Expected non-null value.");
                if (launch.Phase == SupervisorLaunchPhase.Closed)
                {
                    closed = launch;
                    return true;
                }

                return false;
            },
            TimeSpan.FromMinutes(1),
            ct);
        return closed ?? throw new InvalidOperationException("Expected closed launch.");
    }

    private sealed partial class SupervisorRunner
    {
        public void FailFinally(Guid launchId, string reason) => this.Observe(launchId, IsolatedWorkerObservation.FinalFailure(reason));

        public void Stop(Guid launchId) => this.Observe(launchId, new(IsolatedWorkerState.Stopped, ActualSpend: 1));
    }
}
