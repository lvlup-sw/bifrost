using System.Collections.Concurrent;

using Bifrost.Contracts;

using Strategos.Durable.Allocation;
using Strategos.Durable.Workflow;
using Strategos.Durable.Workflow.Effects;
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

    [Test]
    public async Task SupersessionReclaimsTheRetiredLaunchOnlyAfterTheRunnerStopsIt()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var run = fixture.NewRun();
        var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
        var intent = (await fixture.Coordinator.StartAsync(run, Json(2), window))!;
        var admission = await fixture.Dispatcher.AdmitAsync(new(intent.Address));
        var claim = (await supervisor.ClaimAsync(intent.Address, admission.Receipt!.WorkId))!;
        var started = await supervisor.AdvanceAsync(claim);
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(0);
        await fixture.ExpireLeaseAsync(claim);
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(0);

        var replacement = (await fixture.Coordinator.StartAsync(run with { Generation = run.Generation + 1 }, Json(2), window))!;
        var next = await fixture.Dispatcher.AdmitAsync(new(replacement.Address));
        var nextClaim = (await supervisor.ClaimAsync(replacement.Address, next.Receipt!.WorkId))!;
        await Assert.That((await supervisor.AdvanceAsync(nextClaim)).Disposition).IsEqualTo(SupervisorDisposition.Throttled);
        await Assert.That(await supervisor.VerifyRetirementAuthorityAsync(started.LaunchId!.Value)).IsTrue();
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(1);
        await Assert.That(await supervisor.SweepRetiredAsync(1)).IsEqualTo(0);
        await Assert.That((await supervisor.AdvanceAsync(nextClaim)).LaunchId).IsNotEqualTo(started.LaunchId);
        await Assert.That(runner.StartCount).IsEqualTo(2);
    }

    [Test]
    public async Task ExactReconciledRetryUsesTheSameEffectIdentityAndSeparateLaunch()
    {
        var runner = new SupervisorRunner { LoseResponse = false, EffectDecision = WorkerEffectDecision.SafeToRetry };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, supervisedRetry: true);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var original = await supervisor.AdvanceAsync(claim);
        runner.Fail(original.LaunchId!.Value);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).IsNull();
        var next = await supervisor.AdvanceAsync(claim);
        await Assert.That(next.LaunchId).IsNotEqualTo(original.LaunchId);
        await Assert.That(runner.EffectIdFor(next.LaunchId!.Value)).IsEqualTo(runner.EffectIdFor(original.LaunchId.Value));
        runner.Fail(next.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(runner.StartCount).IsEqualTo(2);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Failed);
    }

    [Test]
    public async Task JournalBackedRetryRequiresAllExactEffectsToExcludeTheOriginalSend()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            allocationLimits: new(2, 2), supervisedRetry: true, effects: true, effectPlan: new SupervisorEffectPlan());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var incomplete = await StartSupervisedAsync(fixture);
        var first = await supervisor.AdvanceAsync(incomplete);
        await ExcludeSendAsync(incomplete, runner.EffectIdFor(first.LaunchId!.Value), "first");
        runner.Fail(first.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(incomplete)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(incomplete.Address.Tenant, incomplete.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.ReviewRequired);

        var complete = await StartSupervisedAsync(fixture);
        var second = await supervisor.AdvanceAsync(complete);
        Guid occurrence = runner.EffectIdFor(second.LaunchId!.Value);
        await ExcludeSendAsync(complete, occurrence, "first");
        await ExcludeSendAsync(complete, occurrence, "second");
        runner.Fail(second.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(complete)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(await fixture.FindOutcomeAsync(complete.Address.Tenant, complete.WorkId, 1)).IsNull();

        var retry = await supervisor.AdvanceAsync(complete);
        await Assert.That(retry.LaunchId).IsNotEqualTo(second.LaunchId);
        await Assert.That(runner.EffectIdFor(retry.LaunchId!.Value)).IsEqualTo(occurrence);

        async Task ExcludeSendAsync(SupervisedClaim claim, Guid effectId, string item)
        {
            var authority = new WorkflowEffectClaim(claim.Address, claim.WorkId, claim.LeaseId);
            var effect = SupervisorEffectPlan.Create(effectId, item);
            var allowed = await fixture.Effects.AuthorizeExternalAsync(authority, effect);
            await Assert.That(allowed.Disposition).IsEqualTo(WorkflowEffectDisposition.SendAuthorized);
            var excluded = await fixture.Effects.ObserveAsync(authority, allowed.Case!.Id, allowed.Case.Revision, Exclude(allowed.Case));
            await Assert.That(excluded.Disposition).IsEqualTo(WorkflowEffectDisposition.Recorded);
        }
    }

    private sealed class SupervisorEffectPlan : IWorkerEffectPlan
    {
        public IReadOnlyCollection<WorkflowEffectIntent> Describe(IsolatedWorkerRequest request) =>
            [Create(request.EffectId, "first"), Create(request.EffectId, "second")];

        public static WorkflowEffectIntent Create(Guid effect, string item) =>
            new(new WorkflowEffectKey(effect, item), EffectDestination, Digest(item), TimeSpan.FromMinutes(5));
    }

    [Test]
    public async Task ConfiguredDispatcherAutomaticallyPollsTheExistingDurableAdmission()
    {
        var runner = new SupervisorRunner();
        var limits = NewSupervisorLimits();
        var polling = new SupervisorPollingPolicy(TimeSpan.FromMilliseconds(100), maxOwned: 1, scanBatch: 8);
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, polling: polling);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var launch = await fixture.WaitForAsync("automatic launch", () => Task.FromResult(runner.LaunchFor(intent.Address)));
        var work = (await fixture.ReadVisitAsync(intent.InvocationId))!.Visit.WorkId!.Value;
        runner.Succeed(launch, 27);
        var recorded = await fixture.WaitForAsync("automatic committed outcome", async () =>
            (await fixture.FindOutcomeAsync(intent.Run.Tenant, work, 1))?.Outcome.Kind == AllocationOutcomeKind.Succeeded
                ? launch : null);
        await Assert.That(recorded).IsEqualTo(launch);
        await Assert.That(runner.CountFor(intent.Address)).IsEqualTo(1);
    }

    private static SupervisorLimits NewSupervisorLimits() =>
        new("test-" + Guid.NewGuid().ToString("N"), 1, 2, 6, 3, 1, TimeSpan.FromSeconds(15),
            TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(1));

    private static async Task<SupervisedClaim> StartSupervisedAsync(Fixture fixture)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var work = await fixture.WaitForAsync("supervised visit admission", async () => (await fixture.ReadVisitAsync(intent.InvocationId))?.Visit.WorkId);
        return (await fixture.Supervisor.ClaimAsync(intent.Address, work, timeout.Token))!;
    }

    private sealed class SupervisorRunner : IIsolatedWorkerLauncher, IWorkerArtifactVerifier, IWorkerEffectReconciler
    {
        private readonly ConcurrentDictionary<Guid, (IsolatedWorkerRequest Request, IsolatedWorkerObservation Observation)> launches = new();

        public bool EnforcesLaunchAuthority => true;

        public bool LoseResponse { get; init; } = true;

        public WorkerEffectDecision EffectDecision { get; init; } = WorkerEffectDecision.Unknown;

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

        public ValueTask<IsolatedWorkerObservation> StopAsync(Guid launchId, SupervisedClaim authority, CancellationToken cancellationToken) =>
            this.StopRetiredAsync(launchId, cancellationToken);

        public ValueTask<IsolatedWorkerObservation> StopRetiredAsync(Guid launchId, CancellationToken cancellationToken)
        {
            this.Observe(launchId, new(IsolatedWorkerState.Stopped, ActualSpend: 1));
            return this.LookupAsync(launchId, cancellationToken);
        }

        public Guid? LaunchFor(DispatchAddress address) => this.launches.Values
            .FirstOrDefault(value => value.Request.Address == address).Request?.LaunchId;

        public int CountFor(DispatchAddress address) => this.launches.Values.Count(value => value.Request.Address == address);

        public Guid EffectIdFor(Guid launchId) => this.launches[launchId].Request.EffectId;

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

        public ValueTask<WorkerEffectDecision> ReconcileAsync(
            WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest request, CancellationToken cancellationToken)
        {
            this.Reconciled++;
            return ValueTask.FromResult(this.EffectDecision);
        }

        private void Observe(Guid launchId, IsolatedWorkerObservation observation) =>
            this.launches[launchId] = (this.launches[launchId].Request, observation);
    }
}
