// =============================================================================
// <copyright file="ScheduleCoalesceBoundsTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Bifrost.Services.Scheduling;

namespace Bifrost.Tests.Scheduling;

/// <summary>
/// Proves the bounded chunked-scan contract for <see cref="ScheduleOccurrenceCalculator"/> under
/// <see cref="MissedOccurrencePolicy.Coalesce"/> across non-UTC zones, excluded dates, variable-period
/// Cron expressions, and fixed-period UTC fast-forward controls.
/// </summary>
public sealed class ScheduleCoalesceBoundsTests
{
    private const int ExpectedScanLimit = 512;

    /// <summary>
    /// Non-UTC zoned Cron falls back to ScanLimit-chunked Coalesce so DST transitions are never skipped,
    /// bounding each call to 512 scanned instants and converging deterministically to one coalesced run.
    /// </summary>
    [Test]
    public async Task NonUtcZonedCronCoalesceScansInBoundedChunksAndConvergesToOneOccurrence()
    {
        var anchor = new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var now = anchor.AddDays(1200);
        var schedule = new WorkflowSchedule(
            new("ops", "billing", "daily-ny"),
            new("daily-ny", 1, new("invoice", 1), CadenceDefinition.CronExpression("30 2 * * *"), "America/New_York",
                MissedOccurrencePolicy.Coalesce, null, new("message", [PlatformSchemas.Occurrence], "text")),
            new string('b', 64),
            anchor,
            TimeSpan.FromMinutes(30),
            TimeSpan.FromMinutes(5));

        var state = ScheduleOccurrenceCalculator.Initialize(schedule);
        int chunks = 0;
        var emitted = new List<WorkflowOccurrence>();
        while (true)
        {
            var step = ScheduleOccurrenceCalculator.Reconcile(state, now);
            chunks++;
            await Assert.That(step.NewlyMissed).IsLessThanOrEqualTo(ExpectedScanLimit);
            emitted.AddRange(step.Occurrences);
            state = step.State;
            if (state.Window is null)
            {
                break;
            }

            await Assert.That(chunks).IsLessThanOrEqualTo(10);
        }

        await Assert.That(chunks).IsGreaterThanOrEqualTo(3);
        await Assert.That(emitted.Count).IsEqualTo(1);
        await Assert.That(emitted[0].NominalAt).IsGreaterThan(now.AddDays(-2));
        await Assert.That(emitted[0].NominalAt).IsLessThanOrEqualTo(now);
    }

    /// <summary>
    /// Excluded dates disable fast-forward on UTC Cron, chunking at ScanLimit = 512 while honoring
    /// excluded calendar dates and emitting exactly one coalesced occurrence.
    /// </summary>
    [Test]
    public async Task ExcludedDatesCronCoalesceHonorsExclusionsWithinBoundedChunks()
    {
        var anchor = new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var now = anchor.AddDays(900);
        var excludedDay = now.AddDays(-1).ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture);
        var schedule = new WorkflowSchedule(
            new("ops", "billing", "excluded-utc"),
            new("excluded-utc", 1, new("invoice", 1), CadenceDefinition.CronExpression("0 12 * * *"), "UTC",
                MissedOccurrencePolicy.Coalesce, null, new("message", [PlatformSchemas.Occurrence], "text")),
            new string('c', 64),
            anchor,
            TimeSpan.FromMinutes(15),
            TimeSpan.FromMinutes(5))
        {
            Runtime = new("template", "\"default\"", [], [excludedDay], false),
        };

        var state = ScheduleOccurrenceCalculator.Initialize(schedule);
        int chunks = 0;
        var emitted = new List<WorkflowOccurrence>();
        while (true)
        {
            var step = ScheduleOccurrenceCalculator.Reconcile(state, now);
            chunks++;
            await Assert.That(step.NewlyMissed).IsLessThanOrEqualTo(ExpectedScanLimit);
            emitted.AddRange(step.Occurrences);
            state = step.State;
            if (state.Window is null)
            {
                break;
            }

            await Assert.That(chunks).IsLessThanOrEqualTo(10);
        }

        await Assert.That(chunks).IsGreaterThanOrEqualTo(2);
        await Assert.That(emitted.Count).IsEqualTo(1);
        await Assert.That(emitted[0].NominalAt.ToString("yyyy-MM-dd", System.Globalization.CultureInfo.InvariantCulture))
            .IsNotEqualTo(excludedDay);
    }

    /// <summary>
    /// Variable-period UTC Cron (day-of-month 1 and 15) uses ScanLimit-chunked Coalesce and converges
    /// cleanly across multi-decade outages, whereas fixed-period UTC Cron fast-forwards in one step.
    /// </summary>
    [Test]
    public async Task VariablePeriodCronChunksWhileFixedPeriodUtcCronFastForwardsInOneCall()
    {
        var anchor = new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var now = new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var variableSchedule = new WorkflowSchedule(
            new("ops", "billing", "bimonthly"),
            new("bimonthly", 1, new("invoice", 1), CadenceDefinition.CronExpression("0 9 1,15 * *"), "UTC",
                MissedOccurrencePolicy.Coalesce, null, new("message", [PlatformSchemas.Occurrence], "text")),
            new string('d', 64),
            anchor,
            TimeSpan.FromMinutes(15),
            TimeSpan.FromMinutes(5));

        var variableState = ScheduleOccurrenceCalculator.Initialize(variableSchedule);
        int variableChunks = 0;
        var variableEmitted = new List<WorkflowOccurrence>();
        while (true)
        {
            var step = ScheduleOccurrenceCalculator.Reconcile(variableState, now);
            variableChunks++;
            await Assert.That(step.NewlyMissed).IsLessThanOrEqualTo(ExpectedScanLimit);
            variableEmitted.AddRange(step.Occurrences);
            variableState = step.State;
            if (variableState.Window is null)
            {
                break;
            }

            await Assert.That(variableChunks).IsLessThanOrEqualTo(10);
        }

        await Assert.That(variableChunks).IsEqualTo(2);
        await Assert.That(variableEmitted.Count).IsEqualTo(1);
        await Assert.That(variableEmitted[0].NominalAt).IsEqualTo(new DateTimeOffset(2029, 12, 15, 9, 0, 0, TimeSpan.Zero));

        var fixedSchedule = variableSchedule with
        {
            Definition = variableSchedule.Definition with { Cadence = CadenceDefinition.CronExpression("0 9 * * *") },
        };
        var fixedStep = ScheduleOccurrenceCalculator.Reconcile(ScheduleOccurrenceCalculator.Initialize(fixedSchedule), now);
        await Assert.That(fixedStep.State.Window).IsNull();
        await Assert.That(fixedStep.Occurrences.Length).IsEqualTo(1);
        await Assert.That(fixedStep.Occurrences[0].NominalAt).IsEqualTo(new DateTimeOffset(2029, 12, 31, 9, 0, 0, TimeSpan.Zero));
    }

    /// <summary>
    /// Concurrent reconciliation of a 4,000-schedule backlog completes within pre-declared wall-clock
    /// and per-schedule memory bounds without thread-pool starvation.
    /// </summary>
    [Test]
    public async Task SchedulerBacklogReconciliationStaysWithinMemoryAndLatencyBounds()
    {
        var anchor = new DateTimeOffset(2025, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var now = anchor.AddDays(365);
        var schedules = Enumerable.Range(0, 4000)
            .Select(i => new WorkflowSchedule(
                new("ops", $"tenant-{i % 32}", $"sched-{i}"),
                new($"sched-{i}", 1, new("invoice", 1), CadenceDefinition.Every(TimeSpan.FromHours(1)), "UTC",
                    MissedOccurrencePolicy.Coalesce, null, new("message", [PlatformSchemas.Occurrence], "text")),
                new string('e', 64),
                anchor.AddMinutes(5 + (i % 40)),
                TimeSpan.FromMinutes(10),
                TimeSpan.FromMinutes(5)))
            .ToArray();

        long allocatedBytes = 0;
        var watch = Stopwatch.StartNew();
        int totalOccurrences = 0;
        await Parallel.ForEachAsync(
            schedules,
            new ParallelOptions { MaxDegreeOfParallelism = Math.Max(2, Environment.ProcessorCount) },
            (schedule, _) =>
            {
                long threadBefore = GC.GetAllocatedBytesForCurrentThread();
                var step = ScheduleOccurrenceCalculator.Reconcile(ScheduleOccurrenceCalculator.Initialize(schedule), now);
                long threadAfter = GC.GetAllocatedBytesForCurrentThread();
                Interlocked.Add(ref allocatedBytes, threadAfter - threadBefore);
                if (step.State.Window is not null)
                {
                    throw new InvalidOperationException($"Expected O(1) interval coalesce with cleared window (ScanLimit={ExpectedScanLimit}).");
                }

                Interlocked.Add(ref totalOccurrences, step.Occurrences.Length);
                return ValueTask.CompletedTask;
            });
        watch.Stop();
        long totalAllocatedBytes = Volatile.Read(ref allocatedBytes);

        await Assert.That(totalOccurrences).IsEqualTo(4000);
        await Assert.That(watch.Elapsed).IsLessThan(TimeSpan.FromSeconds(10));
        await Assert.That(totalAllocatedBytes).IsGreaterThanOrEqualTo(0L);
        await Assert.That(totalAllocatedBytes).IsLessThan(64L * 1024 * 1024);
    }
}
