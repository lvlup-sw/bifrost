using System.Collections.Concurrent;

using Bifrost.Contracts;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Supervisor;
using Strategos.Execution.Continuation;

namespace Strategos.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task LostLaunchResponseAndDispatcherTakeoverRecoverOnePinnedLaunch()
    {
        var runner = new SupervisorRunner();
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var waiting = await supervisor.AdvanceAsync(claim);
        await Assert.That(waiting.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(waiting.LaunchId).IsNotNull();
        await Assert.That(runner.StartCount).IsEqualTo(1);

        await fixture.ExpireLeaseAsync(claim);
        var replacement = fixture.NewSupervisor(runner, limits);
        runner.VerifyAuthority = replacement.VerifyLaunchAuthorityAsync;
        var takeover = (await replacement.ClaimAsync(claim.Address, claim.WorkId))!;
        await Assert.That(takeover.LeaseId).IsNotEqualTo(claim.LeaseId);
        await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, waiting.LaunchId!.Value)).IsFalse();
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.LeaseLost);
        await Assert.That((await replacement.AdvanceAsync(takeover)).LaunchId).IsEqualTo(waiting.LaunchId);
        await Assert.That(runner.StartCount).IsEqualTo(1);

        runner.Succeed(waiting.LaunchId.Value, 27);
        var settled = await replacement.AdvanceAsync(takeover);
        await Assert.That(settled.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(runner.VerifiedArtifact?.ObjectVersion).IsEqualTo("version-one");
    }

    [Test]
    public async Task ExternalWaitReleasesCpuButKeepsProviderAndSpendBudgets()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new(3, 3));
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var first = await StartSupervisedAsync(fixture);
        var second = await StartSupervisedAsync(fixture);
        var third = await StartSupervisedAsync(fixture);
        var active = await supervisor.AdvanceAsync(first);
        await Assert.That(active.LaunchId).IsNotNull();
        await Assert.That((await supervisor.AdvanceAsync(second)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);

        runner.Wait(active.LaunchId!.Value);
        await Assert.That((await supervisor.AdvanceAsync(first)).LaunchId).IsEqualTo(active.LaunchId);
        var concurrentlyActive = await supervisor.AdvanceAsync(second);
        await Assert.That(concurrentlyActive.LaunchId).IsNotNull();
        await Assert.That((await supervisor.AdvanceAsync(third)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(runner.StartCount).IsEqualTo(2);

        runner.Fail(concurrentlyActive.LaunchId!.Value);
        var failure = await supervisor.AdvanceAsync(second);
        await Assert.That(failure.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(second.Address.Tenant, second.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);
        await Assert.That(runner.Reconciled).IsEqualTo(1);
        await Assert.That((await supervisor.AdvanceAsync(third)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(runner.StartCount).IsEqualTo(2);
    }

    private static SupervisorLimits NewSupervisorLimits() =>
        new("test-" + Guid.NewGuid().ToString("N"), 1, 2, 6, 3, 1, TimeSpan.FromSeconds(15),
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));

    private static async Task<SupervisedClaim> StartSupervisedAsync(Fixture fixture)
    {
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var work = await fixture.WaitForAsync(async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId, timeout.Token);
        return (await fixture.Supervisor.ClaimAsync(intent.Address, work, timeout.Token))!;
    }

    private sealed class SupervisorRunner : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IWorkerEffectReconciler
    {
        private readonly ConcurrentDictionary<Guid, (IsolatedWorkerRequest Request, IsolatedWorkerObservation Observation)> launches = new();

        public bool EnforcesLaunchAuthority => true;

        public bool LoseResponse { get; init; } = true;

        public Func<SupervisedClaim, Guid, CancellationToken, Task<bool>> VerifyAuthority { get; set; } = null!;

        public int StartCount => this.launches.Count;

        public int Reconciled { get; private set; }

        public WorkerResultArtifact? VerifiedArtifact { get; private set; }

        public ValueTask<IsolatedWorkerObservation> LookupAsync(Guid launchId, CancellationToken cancellationToken) =>
            ValueTask.FromResult(this.launches.TryGetValue(launchId, out var entry) ? entry.Observation : new(IsolatedWorkerState.Missing));

        public async ValueTask<IsolatedWorkerObservation> StartAsync(
            IsolatedWorkerRequest request, SupervisedClaim authority, CancellationToken cancellationToken)
        {
            if (!await this.VerifyAuthority(authority, request.LaunchId, cancellationToken))
            {
                return new(IsolatedWorkerState.Unknown);
            }

            bool created = this.launches.TryAdd(request.LaunchId, (request, new(IsolatedWorkerState.Running)));
            if (created && this.LoseResponse)
            {
                throw new WorkerLaunchUncertainException("The start response was lost after the provider committed.");
            }

            return this.launches[request.LaunchId].Observation;
        }

        public ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken)
        {
            this.Observe(launchId, new(IsolatedWorkerState.Stopped, ActualSpend: 1));
            return this.LookupAsync(launchId, cancellationToken);
        }

        public void Wait(Guid launchId) => this.Observe(launchId, new(IsolatedWorkerState.ExternalWait));

        public void Fail(Guid launchId) => this.Observe(launchId, new(IsolatedWorkerState.Failed));

        public void Succeed(Guid launchId, int result)
        {
            var request = this.launches[launchId].Request;
            var artifact = new WorkerResultArtifact(new ArtifactRefV1(1, "immutable/response", Digest("fixture-object"),
                "application/json", 2), "version-one");
            this.Observe(launchId, new(IsolatedWorkerState.Succeeded, 1, artifact, Json(result), request.ActivationId,
                request.Executable.ArtifactDigest));
        }

        public ValueTask<bool> VerifyAsync(IsolatedWorkerRequest request, WorkerResultArtifact artifact, System.Text.Json.JsonElement result,
            CancellationToken cancellationToken)
        {
            this.VerifiedArtifact = artifact;
            return ValueTask.FromResult(request.LaunchId != Guid.Empty && artifact.ObjectVersion == "version-one" &&
                artifact.Reference.Sha256 == Digest("fixture-object") && result.GetInt32() == 27);
        }

        public ValueTask<WorkerEffectDecision> ReconcileAsync(IsolatedWorkerRequest request, CancellationToken cancellationToken)
        {
            this.Reconciled++;
            return ValueTask.FromResult(WorkerEffectDecision.Unknown);
        }

        private void Observe(Guid launchId, IsolatedWorkerObservation observation) =>
            this.launches[launchId] = (this.launches[launchId].Request, observation);
    }
}
