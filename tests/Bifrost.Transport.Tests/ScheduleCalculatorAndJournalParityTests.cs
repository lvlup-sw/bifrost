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

    [Test]
    public async Task MonthRelativeWeekdayCrons_DoNotUseSevenDayFastForward_AndMatchExactCronosOccurrences()
    {
        var secondMondaySchedule = new WorkflowSchedule(
            new ScheduleScope("svc", "tenant", "second-monday"),
            new ScheduleDefinition("second-monday", 1, JobKey, CadenceDefinition.CronExpression("0 9 * * 1#2"), "UTC", MissedOccurrencePolicy.Coalesce, null, Binding),
            Digest,
            Anchor,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));

        var secondMondayInitial = ScheduleOccurrenceCalculator.Initialize(secondMondaySchedule);
        var reconcileAt = Anchor.AddDays(180);
        var secondMondayPlan = ScheduleOccurrenceCalculator.Reconcile(secondMondayInitial, reconcileAt);

        await Assert.That(secondMondayPlan.NewlyMissed).IsEqualTo(6L);
        await Assert.That(secondMondayPlan.Occurrences.Length).IsEqualTo(1);
        await Assert.That(secondMondayPlan.Occurrences[0].NominalAt).IsEqualTo(new DateTimeOffset(2026, 6, 8, 9, 0, 0, TimeSpan.Zero));
        await Assert.That(secondMondayPlan.State.NextAt).IsEqualTo(new DateTimeOffset(2026, 7, 13, 9, 0, 0, TimeSpan.Zero));

        var lastFridaySchedule = new WorkflowSchedule(
            new ScheduleScope("svc", "tenant", "last-friday"),
            new ScheduleDefinition("last-friday", 1, JobKey, CadenceDefinition.CronExpression("0 9 * * 5L"), "UTC", MissedOccurrencePolicy.Coalesce, null, Binding),
            Digest,
            Anchor,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));

        var lastFridayInitial = ScheduleOccurrenceCalculator.Initialize(lastFridaySchedule);
        var lastFridayPlan = ScheduleOccurrenceCalculator.Reconcile(lastFridayInitial, reconcileAt);

        await Assert.That(lastFridayPlan.NewlyMissed).IsEqualTo(6L);
        await Assert.That(lastFridayPlan.Occurrences.Length).IsEqualTo(1);
        await Assert.That(lastFridayPlan.Occurrences[0].NominalAt).IsEqualTo(new DateTimeOffset(2026, 6, 26, 9, 0, 0, TimeSpan.Zero));
        await Assert.That(lastFridayPlan.State.NextAt).IsEqualTo(new DateTimeOffset(2026, 7, 31, 9, 0, 0, TimeSpan.Zero));
    }

    [Test]
    public async Task UnalignedScheduleStateNextAt_SnapsToExactCronGridWithoutDriftOrDoubleCount()
    {
        var janFirst = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var everyMinuteSchedule = new WorkflowSchedule(
            new ScheduleScope("svc", "tenant", "unaligned-minute"),
            new ScheduleDefinition("unaligned-minute", 1, JobKey, CadenceDefinition.CronExpression("* * * * *"), "UTC", MissedOccurrencePolicy.Coalesce, null, Binding),
            Digest,
            janFirst,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));

        var unalignedMinuteState = ScheduleOccurrenceCalculator.Initialize(everyMinuteSchedule) with
        {
            NextAt = new DateTimeOffset(2026, 1, 1, 0, 0, 30, TimeSpan.Zero),
        };
        var minutePlan = ScheduleOccurrenceCalculator.Reconcile(
            unalignedMinuteState,
            new DateTimeOffset(2026, 1, 1, 0, 10, 15, TimeSpan.Zero));

        await Assert.That(minutePlan.NewlyMissed).IsEqualTo(11L);
        await Assert.That(minutePlan.Occurrences.Length).IsEqualTo(1);
        await Assert.That(minutePlan.Occurrences[0].NominalAt).IsEqualTo(new DateTimeOffset(2026, 1, 1, 0, 10, 0, TimeSpan.Zero));
        await Assert.That(minutePlan.State.NextAt).IsEqualTo(new DateTimeOffset(2026, 1, 1, 0, 11, 0, TimeSpan.Zero));

        var dailySchedule = new WorkflowSchedule(
            new ScheduleScope("svc", "tenant", "unaligned-daily"),
            new ScheduleDefinition("unaligned-daily", 1, JobKey, CadenceDefinition.CronExpression("0 9 * * *"), "UTC", MissedOccurrencePolicy.Coalesce, null, Binding),
            Digest,
            janFirst,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));

        var unalignedDailyState = ScheduleOccurrenceCalculator.Initialize(dailySchedule) with
        {
            NextAt = new DateTimeOffset(2026, 1, 1, 8, 0, 0, TimeSpan.Zero),
        };
        var dailyPlan = ScheduleOccurrenceCalculator.Reconcile(
            unalignedDailyState,
            new DateTimeOffset(2026, 1, 10, 10, 0, 0, TimeSpan.Zero));

        await Assert.That(dailyPlan.NewlyMissed).IsEqualTo(11L);
        await Assert.That(dailyPlan.Occurrences.Length).IsEqualTo(1);
        await Assert.That(dailyPlan.Occurrences[0].NominalAt).IsEqualTo(new DateTimeOffset(2026, 1, 10, 9, 0, 0, TimeSpan.Zero));
        await Assert.That(dailyPlan.State.NextAt).IsEqualTo(new DateTimeOffset(2026, 1, 11, 9, 0, 0, TimeSpan.Zero));
    }
}
