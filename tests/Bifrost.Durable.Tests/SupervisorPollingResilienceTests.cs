using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Recovery;
using Bifrost.Durable.Workflow.Supervisor;

namespace Bifrost.Durable.Tests;

// The supervisor's resilience to its launcher: a launcher that throws, hangs or cannot answer never stops the host, never loses a
// claim to an exception, and never stalls the claims beside it.
public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    public async Task LauncherCallTimeoutAtOrAboveHalfTheHeartbeatLeaseIsRefused()
    {
        var lease = TimeSpan.FromSeconds(9);
        var baseline = NewSupervisorLimits();
        SupervisorLimits Limits(TimeSpan? timeout) => baseline with { HeartbeatLease = lease, LauncherCallTimeout = timeout };

        await Assert.That(() => Limits(TimeSpan.FromMilliseconds(4500)).Validated()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => Limits(TimeSpan.FromSeconds(6)).Validated()).Throws<ArgumentOutOfRangeException>();
        await Assert.That(Limits(TimeSpan.FromMilliseconds(4499)).Validated().EffectiveLauncherCallTimeout)
            .IsEqualTo(TimeSpan.FromMilliseconds(4499));
        await Assert.That(Limits(null).EffectiveLauncherCallTimeout).IsEqualTo(TimeSpan.FromSeconds(3));
        await Assert.That((baseline with { HeartbeatLease = TimeSpan.FromMinutes(5) }).EffectiveLauncherCallTimeout)
            .IsEqualTo(TimeSpan.FromSeconds(30));
        await Assert.That(Limits(TimeSpan.FromSeconds(1)).Pinned).IsEqualTo(Limits(TimeSpan.FromSeconds(2)).Pinned);
    }

    [Test]
    public async Task ThrowingLauncherStartKeepsTheClaimAndTheNextAdvanceRecovers()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits();
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        runner.Interpose = (call, _, _) => call == "start" ? throw new InvalidOperationException("provider exploded") : Task.CompletedTask;
        var claim = await StartSupervisedAsync(fixture);

        var faulted = await supervisor.AdvanceAsync(claim);
        await Assert.That(faulted.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
        await Assert.That(faulted.LaunchId).IsNotNull();
        await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, faulted.LaunchId!.Value)).IsTrue();
        await Assert.That(runner.StartCount).IsEqualTo(0);

        runner.Interpose = null;
        var recovered = await supervisor.AdvanceAsync(claim);
        await Assert.That(recovered.LaunchId).IsEqualTo(faulted.LaunchId);
        await Assert.That(runner.StartCount).IsEqualTo(1);
        runner.Succeed(faulted.LaunchId.Value, 27);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
    }

    [Test]
    public async Task HungLauncherStartIsAbandonedAtTheCallTimeout()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { LauncherCallTimeout = TimeSpan.FromMilliseconds(200) };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.Interpose = (call, _, _) => call == "start" ? release.Task : Task.CompletedTask;
        var claim = await StartSupervisedAsync(fixture);
        try
        {
            var started = DateTimeOffset.UtcNow;
            var hung = await supervisor.AdvanceAsync(claim);
            await Assert.That(hung.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
            await Assert.That(DateTimeOffset.UtcNow - started).IsLessThan(TimeSpan.FromSeconds(10));
            await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, hung.LaunchId!.Value)).IsTrue();
        }
        finally
        {
            release.TrySetResult();
        }
    }

    // A launcher's own bound replaces the host bound for its calls, so its provider timeout and the supervisor's do not race.
    [Test]
    public async Task LauncherOwnCallTimeoutBoundsItsCallsInsteadOfTheHostBound()
    {
        var runner = new SupervisorRunner { LoseResponse = false, CallTimeout = TimeSpan.FromMilliseconds(200) };
        var limits = NewSupervisorLimits() with { LauncherCallTimeout = TimeSpan.FromSeconds(20) };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        runner.Interpose = (call, _, _) => call == "start" ? release.Task : Task.CompletedTask;
        var claim = await StartSupervisedAsync(fixture);
        try
        {
            var started = DateTimeOffset.UtcNow;
            var hung = await supervisor.AdvanceAsync(claim);
            await Assert.That(hung.Disposition).IsEqualTo(SupervisorDisposition.Waiting);
            await Assert.That(DateTimeOffset.UtcNow - started).IsLessThan(TimeSpan.FromSeconds(5));
            await Assert.That(await supervisor.VerifyLaunchAuthorityAsync(claim, hung.LaunchId!.Value)).IsTrue();
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    [Arguments(30_000)]
    [Arguments(45_000)]
    [Arguments(0)]
    public async Task LauncherCallTimeoutOutsideTheLeaseBoundIsRefusedAtConstruction(int milliseconds)
    {
        var runner = new SupervisorRunner { LoseResponse = false, CallTimeout = TimeSpan.FromMilliseconds(milliseconds) };
        Fixture? fixture = null;
        try
        {
            await Assert.That(async () =>
            {
                fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
                _ = fixture.Supervisor;
            }).Throws<ArgumentOutOfRangeException>().WithMessageContaining(nameof(SupervisorRunner));
        }
        finally
        {
            if (fixture is not null)
            {
                await fixture.DisposeAsync();
            }
        }
    }

    [Test]
    public async Task UnknownReleasesTheClaimUntilItsRecheckOrBacksOffFromOneSecondToAMinute()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;

        runner.Interpose = (call, _, _) => call == "lookup" ? throw new HttpRequestException("lookup refused") : Task.CompletedTask;
        foreach (var expected in new[] { 1, 2, 4 })
        {
            var before = DateTimeOffset.UtcNow;
            var unknown = await supervisor.AdvanceAsync(claim);
            await Assert.That(unknown.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
            var delay = await RecheckAtAsync(fixture, claim) - before;
            await Assert.That(delay).IsGreaterThanOrEqualTo(TimeSpan.FromSeconds(expected) - TimeSpan.FromMilliseconds(250));
            await Assert.That(delay).IsLessThan(TimeSpan.FromSeconds(expected) + TimeSpan.FromSeconds(2));
            await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(expected switch { 1 => 1, 2 => 2, _ => 3 });
            claim = await ReclaimAsync(fixture, supervisor, claim);
        }

        runner.Interpose = null;
        var requested = DateTimeOffset.UtcNow.AddSeconds(20);
        runner.Unknown(launch, requested);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That((await RecheckAtAsync(fixture, claim) - requested).Duration()).IsLessThan(TimeSpan.FromMilliseconds(5));
        claim = await ReclaimAsync(fixture, supervisor, claim);

        runner.Wait(launch);
        runner.Succeed(launch, 27);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
    }

    // The HTTP launcher reports a lost connection, an elapsed response or a malformed body as an uncertain launch. On a lookup
    // that is still only Unknown: the claim backs off and is released, while a recovery gate still stops the supervisor.
    [Test]
    public async Task UncertainLauncherLookupReadsAsUnknownAndBacksOff()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits());
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;

        runner.Interpose = (call, _, _) => call == "lookup"
            ? throw new WorkerLaunchUncertainException("The runner did not confirm its operation.") : Task.CompletedTask;
        var unknown = await supervisor.AdvanceAsync(claim);
        await Assert.That(unknown.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(1);
        claim = await ReclaimAsync(fixture, supervisor, claim);

        runner.Interpose = (call, _, _) => call == "lookup"
            ? throw new RecoveryGateException("The recovery epoch moved.") : Task.CompletedTask;
        await Assert.That(async () => await supervisor.AdvanceAsync(claim))
            .Throws<RecoveryGateException>();

        runner.Interpose = null;
        runner.Succeed(launch, 27);
        await Assert.That((await supervisor.AdvanceAsync(claim)).Disposition).IsEqualTo(SupervisorDisposition.Committed);
    }

    [Test]
    public async Task UnknownBackoffStopsDoublingAtOneMinute()
    {
        await Assert.That(SupervisorStore.UnknownBackoff(0)).IsEqualTo(TimeSpan.FromSeconds(1));
        await Assert.That(SupervisorStore.UnknownBackoff(1)).IsEqualTo(TimeSpan.FromSeconds(2));
        await Assert.That(SupervisorStore.UnknownBackoff(5)).IsEqualTo(TimeSpan.FromSeconds(32));
        await Assert.That(SupervisorStore.UnknownBackoff(6)).IsEqualTo(TimeSpan.FromSeconds(60));
        await Assert.That(SupervisorStore.UnknownBackoff(int.MaxValue)).IsEqualTo(TimeSpan.FromSeconds(60));
    }

    [Test]
    public async Task HungLauncherCallDoesNotStopOtherClaimsInTheSamePoll()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var limits = NewSupervisorLimits() with { CpuSlots = 2, ProviderPermits = 2, SpendLimit = 12, HeartbeatLease = TimeSpan.FromSeconds(3) };
        var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(40), MaxOwned = 2, ScanBatch = 8 };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits, polling: polling,
            allocationLimits: new() { Pool = 2, PerTenant = 2 });
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Guid? blocked = null;
        var gate = new Lock();
        runner.Interpose = (call, launch, _) =>
        {
            lock (gate)
            {
                blocked ??= call == "start" ? launch : null;
                return blocked == launch ? release.Task : Task.CompletedTask;
            }
        };
        try
        {
            var window = Inputs(DateTimeOffset.UtcNow.AddMinutes(5));
            await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(1), window);
            await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), window);
            var free = await fixture.WaitForAsync("launch beside the hung call", () =>
                Task.FromResult(runner.StartCount == 1 ? runner.Assignment(runner.OnlyLaunch()).LaunchId : (Guid?)null));
            var request = runner.Assignment(free);
            runner.Succeed(free, 27);
            await fixture.WaitForAsync("outcome beside the hung call", async () =>
                (await fixture.FindOutcomeAsync(request.Address.Tenant, request.WorkId, 1))?.Outcome.Kind == AllocationOutcomeKind.Succeeded
                    ? free : (Guid?)null);
            await Assert.That(release.Task.IsCompleted).IsFalse();
        }
        finally
        {
            release.TrySetResult();
        }
    }

    [Test]
    public async Task ThrowingLauncherNeverStopsTheHostedPoll()
    {
        var runner = new SupervisorRunner { LoseResponse = false };
        var polling = new SupervisorPollingPolicy { Interval = TimeSpan.FromMilliseconds(40), MaxOwned = 1, ScanBatch = 8 };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: NewSupervisorLimits(), polling: polling);
        runner.VerifyAuthority = fixture.Supervisor.VerifyLaunchAuthorityAsync;
        int failures = 0;
        runner.Interpose = (call, _, _) => call == "start" && Interlocked.Increment(ref failures) <= 3
            ? throw new InvalidOperationException("provider exploded") : Task.CompletedTask;
        var intent = (await fixture.Coordinator.StartAsync(fixture.NewRun(), Json(2), Inputs(DateTimeOffset.UtcNow.AddMinutes(5))))!;
        var launch = await fixture.WaitForAsync("launch after launcher faults", () => Task.FromResult(runner.LaunchFor(intent.Address)));
        var work = (await fixture.ReadAssignedWorkAsync(intent))!.Value;
        runner.Succeed(launch, 27);
        await fixture.WaitForAsync("outcome after launcher faults", async () =>
            (await fixture.FindOutcomeAsync(intent.Run.Tenant, work, 1))?.Outcome.Kind == AllocationOutcomeKind.Succeeded ? launch : (Guid?)null);
        await Assert.That(Volatile.Read(ref failures)).IsGreaterThan(3);
        await Assert.That(runner.CountFor(intent.Address)).IsEqualTo(1);
    }

    [Test]
    public async Task KnownJobLookupTimeoutPreservesConfiguredIntervalAndClampsToDeadline()
    {
        var runner = new SupervisorRunner
        {
            LoseResponse = false,
            KnownJobUnknownRecheckInterval = TimeSpan.FromMinutes(2),
        };
        var limits = NewSupervisorLimits() with
        {
            ExternalWait = TimeSpan.FromMinutes(10),
            ExecutionTimeout = TimeSpan.FromMinutes(10),
        };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;

        using (var lookup = new PausedLookup(runner))
        {
            var beforeNoRef = DateTimeOffset.UtcNow;
            var noRefResult = await supervisor.AdvanceAsync(claim);
            await Assert.That(noRefResult.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            var noRefDelay = await RecheckAtAsync(fixture, claim) - beforeNoRef;
            await Assert.That(noRefDelay).IsLessThan(TimeSpan.FromSeconds(10));
            await Assert.That(lookup.Observed).IsTrue();
        }

        claim = await ReclaimAsync(fixture, supervisor, claim);
        runner.ReportedReference = "agency-job-42";
        runner.Wait(launch, DateTimeOffset.UtcNow.AddMinutes(2));
        var waiting = await supervisor.AdvanceAsync(claim);
        await Assert.That(waiting.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        claim = await ReclaimAsync(fixture, supervisor, claim);

        using (var lookup = new PausedLookup(runner))
        {
            var beforeKnown = DateTimeOffset.UtcNow;
            var knownResult = await supervisor.AdvanceAsync(claim);
            await Assert.That(knownResult.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
            var knownDelay = await RecheckAtAsync(fixture, claim) - beforeKnown;
            await Assert.That(knownDelay).IsGreaterThanOrEqualTo(TimeSpan.FromMinutes(2) - TimeSpan.FromSeconds(2));
            await Assert.That(knownDelay).IsLessThan(TimeSpan.FromMinutes(2) + TimeSpan.FromSeconds(5));
            var launchDoc = await fixture.ReadSupervisorLaunchAsync(launch);
            await Assert.That(launchDoc.GetProperty("ExternalReference").GetString()).IsEqualTo("agency-job-42");
            await Assert.That(launchDoc.GetProperty("UnknownCount").GetInt32()).IsEqualTo(1);
            await Assert.That(lookup.Observed).IsTrue();
        }

        claim = await ReclaimAsync(fixture, supervisor, claim);
        runner.Succeed(launch, 27);
        var committed = await supervisor.AdvanceAsync(claim);
        await Assert.That(committed.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(0);

        var clampedRunner = new SupervisorRunner
        {
            LoseResponse = false,
            KnownJobUnknownRecheckInterval = TimeSpan.MaxValue,
            ReportedReference = "agency-job-clamped",
        };
        var clampedLimits = NewSupervisorLimits() with
        {
            ExternalWait = TimeSpan.FromSeconds(30),
            ExecutionTimeout = TimeSpan.FromSeconds(30),
        };
        await using var clampedFixture = await Fixture.StartAsync(supervisedRunner: clampedRunner, supervisedLimits: clampedLimits);
        var clampedSupervisor = clampedFixture.Supervisor;
        clampedRunner.VerifyAuthority = clampedSupervisor.VerifyLaunchAuthorityAsync;
        var clampedClaim = await StartSupervisedAsync(clampedFixture);
        var clampedLaunch = (await clampedSupervisor.AdvanceAsync(clampedClaim)).LaunchId!.Value;
        clampedRunner.Wait(clampedLaunch, DateTimeOffset.UtcNow.AddSeconds(15));
        await Assert.That((await clampedSupervisor.AdvanceAsync(clampedClaim)).Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        clampedClaim = await ReclaimAsync(clampedFixture, clampedSupervisor, clampedClaim);

        using (var lookup = new PausedLookup(clampedRunner))
        {
            var clampedResult = await clampedSupervisor.AdvanceAsync(clampedClaim);
            await Assert.That(clampedResult.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            var launchJson = await clampedFixture.ReadSupervisorLaunchAsync(clampedLaunch);
            var persistedDeadline = launchJson.GetProperty("Request").GetProperty("ExecutionDeadline").GetDateTimeOffset();
            if (launchJson.TryGetProperty("ExternalDeadline", out var extProp) && extProp.ValueKind == System.Text.Json.JsonValueKind.String)
            {
                HandleGetDateTimeOffset(ref persistedDeadline, extProp);
            }

            var scheduledRecheck = await RecheckAtAsync(clampedFixture, clampedClaim);
            await Assert.That((scheduledRecheck - persistedDeadline).Duration()).IsLessThan(TimeSpan.FromMilliseconds(5));
            await Assert.That(lookup.Observed).IsTrue();
        }

        static void HandleGetDateTimeOffset(ref DateTimeOffset persistedDeadline, JsonElement extProp)
        {
            var externalDeadline = extProp.GetDateTimeOffset();
            if (externalDeadline < persistedDeadline)
            {
                persistedDeadline = externalDeadline;
            }
        }
    }

    /// <summary>Only the intentionally blocked lookup gets the short budget. Launch still verifies its authority.</summary>
    [Bifrost.Conventions.ResourcePrimitive]
    [Bifrost.Conventions.MustScopeResource]
    private sealed class PausedLookup : IDisposable
    {
        private readonly SupervisorRunner runner;
        private readonly TaskCompletionSource gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TimeSpan? previousTimeout;

        internal PausedLookup(SupervisorRunner runner)
        {
            this.runner = runner;
            this.previousTimeout = runner.CallTimeout;
            runner.CallTimeout = TimeSpan.FromMilliseconds(200);
            runner.Interpose = this.PauseAsync;
        }

        public bool Observed { get; private set; }

        public void Dispose()
        {
            this.runner.Interpose = null;
            this.runner.CallTimeout = this.previousTimeout;
            this.gate.TrySetResult();
        }

        private Task PauseAsync(string call, Guid launch, CancellationToken token)
        {
            if (call != "lookup")
            {
                return Task.CompletedTask;
            }

            this.Observed = true;
            return this.gate.Task;
        }
    }

    [Test]
    public async Task HungOrTransientArtifactVerificationIsBoundedAndRepeatableWithoutRecreating()
    {
        var runner = new SupervisorRunner
        {
            LoseResponse = false,
            CallTimeout = TimeSpan.FromMilliseconds(200),
            VerificationTimeout = TimeSpan.FromMilliseconds(200),
        };
        var limits = NewSupervisorLimits() with
        {
            LauncherCallTimeout = TimeSpan.FromMilliseconds(200),
            VerificationTimeout = TimeSpan.FromMilliseconds(200),
        };
        await using var fixture = await Fixture.StartAsync(supervisedRunner: runner, supervisedLimits: limits);
        var supervisor = fixture.Supervisor;
        runner.VerifyAuthority = supervisor.VerifyLaunchAuthorityAsync;
        var claim = await StartSupervisedAsync(fixture);
        var launch = (await supervisor.AdvanceAsync(claim)).LaunchId!.Value;
        runner.Succeed(launch, 27);

        var releaseVerify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        bool tokenAliveAfterTimeout = false;
        runner.VerifyInterpose = async (_, token) =>
        {
            await releaseVerify.Task.WaitAsync(TimeSpan.FromSeconds(5));
            var waitHandle = token.WaitHandle;
            tokenAliveAfterTimeout = waitHandle is not null;
        };
        try
        {
            var timedOut = await supervisor.AdvanceAsync(claim).WaitAsync(TimeSpan.FromSeconds(5));
            await Assert.That(timedOut.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
            await Assert.That(await supervisor.ClaimAsync(claim.Address, claim.WorkId)).IsNull();
            await Assert.That(await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1)).IsNull();
            await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(1);
        }
        finally
        {
            releaseVerify.TrySetResult();
            runner.VerifyInterpose = null;
        }

        await fixture.WaitForAsync("abandoned verify callback completes", () =>
            Task.FromResult(Volatile.Read(ref tokenAliveAfterTimeout) ? launch : (Guid?)null));

        claim = await ReclaimAsync(fixture, supervisor, claim);
        runner.VerifyInterpose = (_, _) => throw new HttpRequestException("artifact store unavailable");
        var transient = await supervisor.AdvanceAsync(claim);
        await Assert.That(transient.Disposition).IsEqualTo(SupervisorDisposition.ScheduledRecheck);
        await Assert.That((await fixture.ReadSupervisorLaunchAsync(launch)).GetProperty("UnknownCount").GetInt32()).IsEqualTo(2);
        await Assert.That(runner.StartCount).IsEqualTo(1);
        runner.VerifyInterpose = null;

        claim = await ReclaimAsync(fixture, supervisor, claim);
        using (var cancelCts = new CancellationTokenSource())
        {
            runner.VerifyInterpose = (_, ct) =>
            {
                cancelCts.Cancel();
                ct.ThrowIfCancellationRequested();
                return Task.CompletedTask;
            };
            await Assert.That(async () => await supervisor.AdvanceAsync(claim, cancelCts.Token))
                .Throws<OperationCanceledException>();
            runner.VerifyInterpose = null;
        }

        var succeeded = await supervisor.AdvanceAsync(claim);
        await Assert.That(succeeded.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        await Assert.That(runner.StartCount).IsEqualTo(1);
        var outcome = await fixture.FindOutcomeAsync(claim.Address.Tenant, claim.WorkId, 1);
        await Assert.That(outcome!.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.Succeeded);

        var secondClaim = await StartSupervisedAsync(fixture);
        var secondLaunch = (await supervisor.AdvanceAsync(secondClaim)).LaunchId!.Value;
        runner.Succeed(secondLaunch, 27);
        runner.ForceVerifyFalse = true;
        var rejected = await supervisor.AdvanceAsync(secondClaim);
        await Assert.That(rejected.Disposition).IsEqualTo(SupervisorDisposition.Committed);
        var rejectedOutcome = await fixture.FindOutcomeAsync(secondClaim.Address.Tenant, secondClaim.WorkId, 1);
        await Assert.That(rejectedOutcome!.Outcome.Kind).IsEqualTo(AllocationOutcomeKind.ReviewRequired);
    }

    private static async Task<DateTimeOffset> RecheckAtAsync(Fixture fixture, SupervisedClaim claim) =>
        new((DateTime)(await fixture.ExecuteEffectFixtureSqlAsync(
            "SELECT external_recheck_at FROM bifrost_allocation.intent WHERE tenant = $1 AND work_id = $2",
            claim.Address.Tenant, claim.WorkId))!, TimeSpan.Zero);

    private static async Task<SupervisedClaim> ReclaimAsync(Fixture fixture, AttemptSupervisor supervisor, SupervisedClaim claim)
    {
        await fixture.MakeExternalRecheckDueAsync(claim);
        return (await supervisor.ClaimAsync(claim.Address, claim.WorkId))!;
    }
}
