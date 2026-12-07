// =============================================================================
// <copyright file="SchedulingDueScanBenchmark.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;
using Strategos.Execution.Scheduling;
using Strategos.Services;
using Strategos.Services.Scheduling;

namespace AgentsAndHttpIngress.Benchmarks;

/// <summary>
/// Benchmarks <c>InMemoryWorkflowScheduleJournal</c> due-claim-discover scans and <c>ScheduleOccurrenceCalculator</c> deep catch-up.
/// </summary>
internal static class SchedulingDueScanBenchmark
{
    private const int JournalScanIterations = 2_000;
    private const int CronCatchUpIterations = 25;
    private const int JitterIterations = 1_000;
    private const int Samples = 5;

    private static readonly DateTimeOffset BaseAnchor = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly VersionedKey BenchJobKey = new("report", 1);

    public static async Task<IReadOnlyList<BenchmarkMetric>> RunAsync(CancellationToken cancellationToken)
    {
        var limits = new WorkflowScheduleLimits
        {
            SchedulesPerService = 512,
            SchedulesPerTenant = 256,
            PendingPerService = 512,
            PendingPerTenant = 256,
        };
        var journal = new InMemoryWorkflowScheduleJournal(limits);
        var bindingRef = new BindingReference("report.request", [PlatformSchemas.Occurrence], "report.input");
        string digest = new('b', 64);

        for (int i = 0; i < 252; i++)
        {
            var futureSchedule = new WorkflowSchedule(
                new ScheduleScope("svc-bench", $"tenant-{i % 8}", $"future-job-{i:D3}"),
                new ScheduleDefinition($"future-job-{i:D3}", 1, BenchJobKey, CadenceDefinition.Every(TimeSpan.FromHours(1)), "UTC", MissedOccurrencePolicy.Coalesce, null, bindingRef),
                digest,
                BaseAnchor.AddDays(10),
                TimeSpan.Zero,
                TimeSpan.FromMinutes(10));
            _ = await journal.RegisterAsync(futureSchedule, cancellationToken).ConfigureAwait(false);
        }

        for (int i = 0; i < 4; i++)
        {
            var activeSchedule = new WorkflowSchedule(
                new ScheduleScope("svc-bench", "tenant-0", $"due-job-{i:D3}"),
                new ScheduleDefinition($"due-job-{i:D3}", 1, BenchJobKey, CadenceDefinition.Every(TimeSpan.FromMinutes(1)), "UTC", MissedOccurrencePolicy.Coalesce, null, bindingRef),
                digest,
                BaseAnchor,
                TimeSpan.Zero,
                TimeSpan.FromDays(30));
            _ = await journal.RegisterAsync(activeSchedule, cancellationToken).ConfigureAwait(false);
        }

        var cursorNow = BaseAnchor.AddMinutes(1);
        for (int warmup = 0; warmup < 100; warmup++)
        {
            cursorNow = await RunJournalCycleAsync(journal, cursorNow, cancellationToken).ConfigureAwait(false);
        }

        var journalMicros = new double[Samples];
        var journalBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < JournalScanIterations; i++)
            {
                cursorNow = await RunJournalCycleAsync(journal, cursorNow, cancellationToken).ConfigureAwait(false);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            journalMicros[sample] = elapsedMicros / JournalScanIterations;
            journalBytes[sample] = (double)allocDelta / JournalScanIterations;
        }

        var cronSchedule = new WorkflowSchedule(
            new ScheduleScope("svc-bench", "tenant-0", "cron-every-min"),
            new ScheduleDefinition("cron-every-min", 1, BenchJobKey, CadenceDefinition.CronExpression("* * * * *"), "UTC", MissedOccurrencePolicy.Coalesce, null, bindingRef),
            digest,
            BaseAnchor,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));
        var cronInitial = ScheduleOccurrenceCalculator.Initialize(cronSchedule);
        var cronCatchUpNow = BaseAnchor.AddMinutes(1_000_000).AddMilliseconds(500);

        for (int warmup = 0; warmup < 2; warmup++)
        {
            RunFullCronCatchUp(cronInitial, cronCatchUpNow);
        }

        var cronMicros = new double[Samples];
        var cronBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < CronCatchUpIterations; i++)
            {
                RunFullCronCatchUp(cronInitial, cronCatchUpNow);
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            cronMicros[sample] = elapsedMicros / CronCatchUpIterations;
            cronBytes[sample] = (double)allocDelta / CronCatchUpIterations;
        }

        var jitterSchedule = new WorkflowSchedule(
            new ScheduleScope("svc-bench", "tenant-0", "jittered-interval"),
            new ScheduleDefinition("jittered-interval", 1, BenchJobKey, CadenceDefinition.Every(TimeSpan.FromSeconds(30), 0.25, TimeSpan.FromSeconds(10)), "UTC", MissedOccurrencePolicy.Coalesce, null, bindingRef),
            digest,
            BaseAnchor,
            TimeSpan.Zero,
            TimeSpan.FromMinutes(10));
        var jitterInitial = ScheduleOccurrenceCalculator.Initialize(jitterSchedule);
        var jitterCatchUpNow = BaseAnchor.AddHours(24);

        for (int warmup = 0; warmup < 100; warmup++)
        {
            _ = ScheduleOccurrenceCalculator.Reconcile(jitterInitial, jitterCatchUpNow);
        }

        var jitterMicros = new double[Samples];
        var jitterBytes = new double[Samples];
        for (int sample = 0; sample < Samples; sample++)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < JitterIterations; i++)
            {
                var plan = ScheduleOccurrenceCalculator.Reconcile(jitterInitial, jitterCatchUpNow);
                if (plan.Occurrences.Length != 1)
                {
                    throw new InvalidOperationException("Unexpected occurrence count.");
                }
            }

            double elapsedMicros = Stopwatch.GetElapsedTime(start).TotalMicroseconds;
            long allocDelta = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            jitterMicros[sample] = elapsedMicros / JitterIterations;
            jitterBytes[sample] = (double)allocDelta / JitterIterations;
        }

        return
        [
            StreamingBenchmark.BuildMetric("Scheduling.JournalDueReconcileClaimSettle256", JournalScanIterations, journalMicros, journalBytes),
            StreamingBenchmark.BuildMetric("Scheduling.CronCatchUp1MMinutes", CronCatchUpIterations, cronMicros, cronBytes),
            StreamingBenchmark.BuildMetric("Scheduling.JitteredIntervalCatchUp24h", JitterIterations, jitterMicros, jitterBytes),
        ];
    }

    private static async ValueTask<DateTimeOffset> RunJournalCycleAsync(
        InMemoryWorkflowScheduleJournal journal,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        var due = await journal.ReadDueAsync("svc-bench", now, 4, cancellationToken).ConfigureAwait(false);
        for (int i = 0; i < due.Count; i++)
        {
            _ = await journal.ReconcileAsync(due[i], now, cancellationToken).ConfigureAwait(false);
        }

        while (await journal.ClaimAsync("svc-bench", now, TimeSpan.FromSeconds(30), cancellationToken).ConfigureAwait(false) is { } claim)
        {
            _ = await journal.SettleAsync(claim, ScheduleSettlement.Delivered, now, cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        _ = await journal.ReadDueAsync("svc-bench", now, 4, cancellationToken).ConfigureAwait(false);
        return now.AddMinutes(1);
    }

    private static void RunFullCronCatchUp(WorkflowScheduleState initialState, DateTimeOffset now)
    {
        var current = initialState;
        int totalOccurrences = 0;
        while (current.NextAt is { } due && due <= now)
        {
            var plan = ScheduleOccurrenceCalculator.Reconcile(current, now);
            totalOccurrences += plan.Occurrences.Length;
            current = plan.State;
        }

        if (totalOccurrences != 1)
        {
            throw new InvalidOperationException($"Expected 1 coalesced occurrence, got {totalOccurrences}.");
        }
    }
}
