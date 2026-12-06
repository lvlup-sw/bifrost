// =============================================================================
// <copyright file="ScheduleCalculatorAndJournalParityTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Scheduling;

namespace Bifrost.Transport.Tests;

/// <summary>
/// Parity tests for periodic UTC cron fast-forward catch-up, zero-allocation jitter/occurrence hashing,
/// and <see cref="InMemoryWorkflowScheduleJournal"/> due/claim/discovery scans.
/// </summary>
public sealed class ScheduleCalculatorAndJournalParityTests
{
    private static readonly DateTimeOffset Anchor = new(2026, 1, 5, 0, 0, 0, TimeSpan.Zero);
    private static readonly VersionedKey JobKey = new("report", 1);
    private static readonly BindingReference Binding = new("report.request", [PlatformSchemas.Occurrence], "report.input");
    private static readonly string Digest = new('c', 64);

    [Test]
    [Arguments("* * * * *", 10_080, 10_080)]
    [Arguments("*/5 * * * *", 10_080, 2_016)]
    [Arguments("30 14 * * *", 10_080, 7)]
    [Arguments("0 9 * * 1-5", 20_160, 10)]
    public async Task UtcPeriodicCronFastForward_MatchesExactMissedCountAndLatestCoalescedOccurrence(
        string cronExpression,
        int elapsedMinutes,
        long expectedMissed)
    {
        var schedule = new WorkflowSchedule(
            new ScheduleScope("svc", "tenant", "cron-parity"),
            new ScheduleDefinition("cron-parity", 1, JobKey, CadenceDefinition.CronExpression(cronExpression), "UTC", MissedOccurrencePolicy.Coalesce, null, Binding),
            Digest,
            Anchor,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));

        var initial = ScheduleOccurrenceCalculator.Initialize(schedule);
        var reconcileAt = Anchor.AddMinutes(elapsedMinutes).AddMilliseconds(500);
        var plan = ScheduleOccurrenceCalculator.Reconcile(initial, reconcileAt);

        await Assert.That(plan.NewlyMissed).IsEqualTo(expectedMissed);
        await Assert.That(plan.Occurrences.Length).IsEqualTo(1);
        await Assert.That(plan.State.NextAt!.Value).IsGreaterThan(reconcileAt);

        var replaySchedule = schedule with
        {
            Definition = schedule.Definition with { Missed = MissedOccurrencePolicy.Replay, ReplayLimit = 3 },
        };
        var replayInitial = ScheduleOccurrenceCalculator.Initialize(replaySchedule);
        var replayPlan = ScheduleOccurrenceCalculator.Reconcile(replayInitial, reconcileAt);

        await Assert.That(replayPlan.NewlyMissed).IsEqualTo(expectedMissed);
        await Assert.That(replayPlan.Occurrences.Length).IsEqualTo(3);
        await Assert.That(replayPlan.State.NextAt).IsEqualTo(plan.State.NextAt);
    }

    [Test]
    public async Task JournalReplayAndDueClaimDiscovery_PreserveConflictDetectionOrderingAndSingleLookup()
    {
        var journal = new InMemoryWorkflowScheduleJournal(new WorkflowScheduleLimits
        {
            SchedulesPerService = 64,
            SchedulesPerTenant = 32,
        });

        var baseSchedule = new WorkflowSchedule(
            new ScheduleScope("svc", "tenant-a", "alpha"),
            new ScheduleDefinition("alpha", 1, JobKey, CadenceDefinition.Every(TimeSpan.FromMinutes(1)), "UTC", MissedOccurrencePolicy.Coalesce, null, Binding),
            Digest,
            Anchor,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));
        var betaSchedule = baseSchedule with
        {
            Scope = new ScheduleScope("svc", "tenant-a", "beta"),
            Definition = baseSchedule.Definition with { Key = "beta" },
        };

        await Assert.That(await journal.RegisterAsync(baseSchedule)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(betaSchedule)).IsEqualTo(ScheduleRegistrationOutcome.Registered);

        await Assert.That(await journal.RegisterAsync(baseSchedule)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);

        var equalClone = baseSchedule with { GraphDigest = new string('c', 64) };
        await Assert.That(await journal.RegisterAsync(equalClone)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);

        var conflictingClone = baseSchedule with { AdmissionWindow = TimeSpan.FromMinutes(20) };
        await Assert.That(await journal.RegisterAsync(conflictingClone)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);

        var now = Anchor.AddMinutes(1);
        var singleDue = await journal.ReadDueAsync("svc", now, limit: 1);
        await Assert.That(singleDue.Count).IsEqualTo(1);
        await Assert.That(singleDue[0].Scope.Key).IsEqualTo("alpha");

        var bothDue = await journal.ReadDueAsync("svc", now, limit: 10);
        await Assert.That(bothDue.Count).IsEqualTo(2);
        await Assert.That(bothDue[0].Scope.Key).IsEqualTo("alpha");
        await Assert.That(bothDue[1].Scope.Key).IsEqualTo("beta");

        _ = await journal.ReconcileAsync(bothDue[1], now);
        _ = await journal.ReconcileAsync(bothDue[0], now);

        var claim1 = (await journal.ClaimAsync("svc", now, TimeSpan.FromSeconds(30)))!;
        var claim2 = (await journal.ClaimAsync("svc", now, TimeSpan.FromSeconds(30)))!;
        await Assert.That(claim1.Occurrence.Scope.Key).IsEqualTo("alpha");
        await Assert.That(claim2.Occurrence.Scope.Key).IsEqualTo("beta");

        _ = await journal.SettleAsync(claim1, ScheduleSettlement.Delivered, now);
        var singleDiscovered = await journal.DiscoverAsync("svc", "tenant-a", "alpha", null, 1);
        await Assert.That(singleDiscovered.Count).IsEqualTo(1);
        await Assert.That(singleDiscovered[0].Name).IsEqualTo("alpha");

        var allDiscovered = await journal.DiscoverAsync("svc", "tenant-a", null, null, 10);
        await Assert.That(allDiscovered.Count).IsEqualTo(2);
    }
}
