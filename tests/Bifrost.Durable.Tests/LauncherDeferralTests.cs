using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow;
using Bifrost.Durable.Workflow.Supervisor;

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
            configureRoute: route => route with { Dependency = dependency, DependencyQuota = new(1, 1, 0.0001m) });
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
    public async Task DeferralFromALookupOrWithoutATimeIsNotADeferral()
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
        runner.Defer(started.LaunchId!.Value, DateTimeOffset.UtcNow.AddSeconds(30));
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(started.LaunchId.Value)).GetProperty("Deferred").GetBoolean()).IsFalse();
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(started.LaunchId.Value)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(1);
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
