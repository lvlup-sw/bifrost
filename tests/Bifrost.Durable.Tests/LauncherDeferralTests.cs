using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Effects;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Execution;

namespace Bifrost.Durable.Tests;

// A provider that refuses a start for now defers it: the launch closes with nothing held and no attempt spent, and a step's
// route decides whether an elapsed external deadline fails the step or sends it to review.
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task FiveDeferralsThenSuccessFinishOnTheFirstAttemptWithEveryTokenRefunded()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        var dependency = "deferring-" + Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            service: Compile(supervisedRetry: true, dependency: dependency),
            configureRoute: route => route with { Dependency = dependency, DependencyQuota = new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 0.0001m } });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        int deferrals = 0;
        runner.StartAnswer = _ => Interlocked.Increment(ref deferrals) <= 5
            ? IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddMinutes(1), "provider rate limit") : null;
        var claim = await StartSupervisedAsync(fixture);

        for (int deferral = 1; deferral <= 5; deferral++)
        {
            var deferred = await supervisor.AdvanceAsync(claim);
            await Assert.That(deferred.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
            var occupancy = await supervisor.ReadProviderOccupancyAsync(claim.Address.Tenant);
            await Assert.That(occupancy.Total).IsEqualTo(0);
            var stored = await fixture.ReadSupervisorLaunchAsync(deferred.LaunchId!.Value);
            await Assert.That(stored.GetProperty("Deferred").GetBoolean()).IsTrue();
            await Assert.That(stored.GetProperty("Number").GetInt32()).IsEqualTo(deferral);
            await Assert.That(stored.TryGetProperty("Outcome", out var outcome) && outcome.ValueKind != System.Text.Json.JsonValueKind.Null).IsFalse();
            await Assert.That(stored.GetProperty("DependencyKey").GetString()).IsEqualTo(dependency);
            await using (var session = fixture.Documents.QuerySession())
            {
                var bucket = (await session.LoadAsync<WorkflowDependencyBucket>(dependency))!;
                await Assert.That(bucket.Tokens).IsGreaterThanOrEqualTo(1m);
                var budget = (await session.LoadAsync<WorkflowSupervisorBudget>(limits.Budget))!;
                await Assert.That((budget.Cpu, budget.Providers, budget.Spend)).IsEqualTo((0, 0, 0L));
            }

            var retryAt = stored.GetProperty("RetryAt").GetDateTimeOffset();
            await Assert.That(retryAt).IsGreaterThan(DateTimeOffset.UtcNow.AddSeconds(30));
            claim = await ReclaimDeferredAsync(fixture, supervisor, claim, deferred.LaunchId.Value);
        }

        var started = await supervisor.AdvanceAsync(claim);
        await Assert.That(started.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var final = await fixture.ReadSupervisorLaunchAsync(started.LaunchId!.Value);
        await Assert.That(final.GetProperty("Number").GetInt32()).IsEqualTo(6);
        await Assert.That(final.GetProperty("DeferredLaunches").GetInt32()).IsEqualTo(5);
        runner.Succeed(started.LaunchId.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
        await Assert.That(runner.StartCount).IsEqualTo(1);
    }

    // A deferred start ran no handler, so a resumable handler's first real execution still sees attempt 1 and no previous yield.
    // A launch that did run and failed still advances the attempt for the retry after it.
    [Test]
    public async Task DeferredResumableStartDoesNotAdvanceTheHandlerAttempt()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            supervisedRetry: true, effects: true, effectPlan: new EffectFreeReentryPlan(),
            configureRoute: route => route with { HandlerReentryPolicy = EffectFreeReentryPlan.Policy });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        int starts = 0;
        runner.StartAnswer = _ => Interlocked.Increment(ref starts) == 1
            ? IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddMinutes(1), "provider rate limit") : null;
        var claim = await StartSupervisedAsync(fixture);

        var first = await supervisor.AdvanceAsync(claim);
        await Assert.That(first.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        var stored = await fixture.ReadSupervisorLaunchAsync(first.LaunchId!.Value);
        await Assert.That(stored.GetProperty("Deferred").GetBoolean()).IsTrue();
        claim = await ReclaimDeferredAsync(fixture, supervisor, claim, first.LaunchId.Value);

        var started = await supervisor.AdvanceAsync(claim);
        await Assert.That(started.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var request = runner.RequestFor(started.LaunchId!.Value);
        await Assert.That(request.PreviousYield).IsNull();
        await Assert.That(request.DurableProgress).IsEqualTo(new DurableAttemptProgress(1, 0, 0, null));

        runner.Fail(started.LaunchId.Value);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var retried = await supervisor.AdvanceAsync(claim);
        await Assert.That(retried.LaunchId).IsNotEqualTo(started.LaunchId);
        await Assert.That(runner.ProgressFor(retried.LaunchId!.Value)).IsEqualTo(new DurableAttemptProgress(2, 1, 0, null));
    }

    // A resumable policy over an effect-free job that never yields, so every launch is a first execution or a retry.
    private sealed class EffectFreeReentryPlan : IWorkerHandlerReentryPlan
    {
        internal const string Policy = "fixture-effect-free-reentry-v1";

        public bool Supports(IsolatedWorkerRequest request) => request.HandlerReentryPolicy == Policy;

        public IReadOnlyCollection<WorkflowEffectIntent>? Describe(IsolatedWorkerRequest request) => [];

        public DurableHandlerYield? ReadYield(IsolatedWorkerRequest request, JsonElement verifiedResult) => null;

        public ValueTask<bool> CanResumeAsync(WorkflowTransactionContext context, SupervisedClaim claim, IsolatedWorkerRequest previous,
            WorkerResultArtifact artifact, CancellationToken cancellationToken) => ValueTask.FromResult(false);
    }

    // A deferred launch resumes only once its retry time has passed on the database clock. Move the stored retry time to
    // that clock's present instead of waiting for it, then make the recheck due.
    private static async Task<SupervisedClaim> ReclaimDeferredAsync(
        Fixture fixture, AttemptSupervisor supervisor, SupervisedClaim claim, Guid launchId)
    {
        var now = await DatabaseNowAsync(fixture);
        await using (var session = fixture.Documents.LightweightSession())
        {
            var launch = (await session.LoadAsync<WorkflowSupervisorLaunch>(launchId))!;
            session.Store(launch with { RetryAt = now });
            await session.SaveChangesAsync();
        }

        await fixture.ExecuteEffectFixtureSqlAsync(
            "UPDATE bifrost_allocation.intent SET supervisor_retry_at = $3 WHERE tenant = $1 AND work_id = $2 AND supervisor_retry_at IS NOT NULL",
            claim.Address.Tenant, claim.WorkId, now);
        return await ReclaimAsync(fixture, supervisor, claim);
    }

    // The external deadline is pinned on the stored launch and compared with the database clock. Move it, and the recheck it
    // bounds, to that clock's present instead of waiting for it.
    private static async Task ElapseExternalDeadlineAsync(Fixture fixture, SupervisedClaim claim, Guid launchId)
    {
        var now = await DatabaseNowAsync(fixture);
        await using (var session = fixture.Documents.LightweightSession())
        {
            var launch = (await session.LoadAsync<WorkflowSupervisorLaunch>(launchId))!;
            session.Store(launch with { WaitUntil = now, RecheckAt = now });
            await session.SaveChangesAsync();
        }

        await fixture.MakeExternalRecheckDueAsync(claim);
    }

    private static async Task<DateTimeOffset> DatabaseNowAsync(Fixture fixture) =>
        new((DateTime)(await fixture.ExecuteEffectFixtureSqlAsync("SELECT clock_timestamp()"))!, TimeSpan.Zero);

    [Test]
    public async Task DeferralAtOrPastTheExternalDeadlineFailsTheWork()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            externalWork: _ => new(TimeSpan.FromMinutes(2)));
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        runner.StartAnswer = _ => IsolatedWorkerObservation.Deferred(DateTimeOffset.UtcNow.AddHours(1));
        var claim = await StartSupervisedAsync(fixture);

        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome;
        await Assert.That(outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Reason).IsEqualTo("DeferredPastDeadline");
        await Assert.That((await supervisor.ReadProviderOccupancyAsync(claim.Address.Tenant)).Total).IsEqualTo(0);
    }

    [Test]
    public async Task DeferralWithoutATimeIsNotADeferral()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        runner.StartAnswer = _ => new IsolatedWorkerObservation(IsolatedWorkerState.Deferred);
        var claim = await StartSupervisedAsync(fixture);

        var untimed = await supervisor.AdvanceAsync(claim);
        await Assert.That(untimed.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, untimed.LaunchId!.Value)).IsTrue();
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(untimed.LaunchId.Value)).GetProperty("Deferred").GetBoolean()).IsFalse();

        runner.StartAnswer = null;
        var started = await supervisor.AdvanceAsync(claim);
        await Assert.That(started.LaunchId).IsEqualTo(untimed.LaunchId);
        runner.DeferWithoutATime(started.LaunchId!.Value);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(started.LaunchId.Value)).GetProperty("Deferred").GetBoolean()).IsFalse();
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(started.LaunchId.Value)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(1);
    }

    // A launcher that starts its provider work in the background reports Running, then learns of a refusal on a later lookup.
    // With no provider identity, that deferral gets the same refunds as a deferred start and spends no attempt.
    [Test]
    public async Task LookupDeferralOfALaunchWithoutAProviderIdentityClosesItWithEverythingRefunded()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        var dependency = "lookup-deferring-" + Guid.NewGuid().ToString("N");
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            service: Compile(supervisedRetry: true, dependency: dependency),
            configureRoute: route => route with { Dependency = dependency, DependencyQuota = new() { MaximumConcurrent = 1, Burst = 1, StartsPerSecond = 0.0001m } });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var started = await supervisor.AdvanceAsync(claim);
        await Assert.That(started.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        var launch = started.LaunchId!.Value;

        runner.Defer(launch, DateTimeOffset.UtcNow.AddMinutes(1));
        var deferred = await supervisor.AdvanceAsync(claim);
        await Assert.That(deferred.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That(deferred.LaunchId).IsEqualTo(launch);
        await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
        var stored = await fixture.ReadSupervisorLaunchAsync(launch);
        await Assert.That(stored.GetProperty("Deferred").GetBoolean()).IsTrue();
        await Assert.That(stored.GetProperty("RetryAt").GetDateTimeOffset()).IsGreaterThan(DateTimeOffset.UtcNow.AddSeconds(30));
        await Assert.That((await supervisor.ReadProviderOccupancyAsync(claim.Address.Tenant)).Total).IsEqualTo(0);
        await using (var session = fixture.Documents.QuerySession())
        {
            await Assert.That((await session.LoadAsync<WorkflowDependencyBucket>(dependency))!.Tokens).IsGreaterThanOrEqualTo(1m);
            var budget = (await session.LoadAsync<WorkflowSupervisorBudget>(limits.Budget))!;
            await Assert.That((budget.Cpu, budget.Providers, budget.Spend)).IsEqualTo((0, 0, 0L));
        }

        claim = await ReclaimDeferredAsync(fixture, supervisor, claim, launch);
        var next = await supervisor.AdvanceAsync(claim);
        await Assert.That(next.LaunchId).IsNotEqualTo(launch);
        var second = await fixture.ReadSupervisorLaunchAsync(next.LaunchId!.Value);
        await Assert.That(second.GetProperty("Number").GetInt32()).IsEqualTo(2);
        await Assert.That(second.GetProperty("DeferredLaunches").GetInt32()).IsEqualTo(1);
        await Assert.That(runner.EffectIdFor(next.LaunchId.Value)).IsEqualTo(runner.EffectIdFor(launch));
        runner.Succeed(next.LaunchId.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome.Kind)
            .IsEqualTo(AllocationOutcomeKind.Succeeded);
    }

    // Once the provider has identified the launch, provider work may exist, so a lookup deferral is not proof that nothing ran.
    [Test]
    public async Task LookupDeferralOfALaunchWithAProviderIdentityReadsAsUnknown()
    {
        var runner = new SupervisorRunner { LoseResponse = false, ReportedReference = "provider-job-7" };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("ExternalReference").GetString())
            .IsEqualTo("provider-job-7");

        runner.Defer(launch, DateTimeOffset.UtcNow.AddMinutes(1));
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        var stored = await fixture.ReadSupervisorLaunchAsync(launch);
        await Assert.That(stored.GetProperty("Deferred").GetBoolean()).IsFalse();
        await Assert.That(stored.GetProperty("UnknownCount").GetInt32()).IsEqualTo(1);
        await Assert.That((await supervisor.ReadProviderOccupancyAsync(claim.Address.Tenant)).Total).IsEqualTo(1);
    }

    [Test]
    public async Task LookupDeferralAtOrPastTheExternalDeadlineFailsTheWork()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(),
            externalWork: _ => new(TimeSpan.FromMinutes(2)));
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;

        runner.Defer(launch, DateTimeOffset.UtcNow.AddHours(1));
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome;
        await Assert.That(outcome.Kind).IsEqualTo(AllocationOutcomeKind.Failed);
        await Assert.That(outcome.Reason).IsEqualTo("DeferredPastDeadline");
        await Assert.That((await supervisor.ReadProviderOccupancyAsync(claim.Address.Tenant)).Total).IsEqualTo(0);
    }

    [Test]
    [Arguments(ExternalDeadlineOutcome.Fail, true, AllocationOutcomeKind.Failed)]
    [Arguments(ExternalDeadlineOutcome.Fail, false, AllocationOutcomeKind.ReviewRequired)]
    [Arguments(ExternalDeadlineOutcome.Review, true, AllocationOutcomeKind.ReviewRequired)]
    public async Task ExternalDeadlineOutcomeDecidesAConfirmedStopAtTheDeadline(
        ExternalDeadlineOutcome policy, bool confirmed, AllocationOutcomeKind expected)
    {
        var runner = new SupervisorRunner { LoseResponse = false, ConfirmStop = confirmed };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits,
            configureRoute: route => route with { ExternalDeadlineOutcome = policy });
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        var pinned = (await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("DeadlineOutcome");
        await Assert.That(pinned.ToString()).IsEqualTo(policy == ExternalDeadlineOutcome.Fail ? "1" : "0").Or.IsEqualTo(policy.ToString());

        runner.Wait(launch, DateTimeOffset.UtcNow.AddMinutes(30));
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
        await ElapseExternalDeadlineAsync(fixture, claim, launch);
        var due = (await supervisor.ClaimAsync(claim.Address, claim.WorkId))!;
        await Assert.That((await supervisor.AdvanceAsync(due)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var outcome = (await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1))!.Outcome;
        await Assert.That(outcome.Kind).IsEqualTo(expected);
        if (expected == AllocationOutcomeKind.Failed)
        {
            await Assert.That(outcome.Reason).IsEqualTo("ExternalDeadlineElapsed");
            await Assert.That(runner.Reconciled).IsEqualTo(0);
        }
    }
}
