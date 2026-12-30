// =============================================================================
// <copyright file="ScheduleOccurrenceBenchmarks.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using BenchmarkDotNet.Attributes;

using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Benchmarks.Subsystems.Scheduling;

/// <summary>Measures the calendar decision for an overdue hourly schedule.</summary>
[MemoryDiagnoser]
public class ScheduleOccurrenceBenchmarks
{
    private static readonly DateTimeOffset Anchor = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly DateTimeOffset Cutoff = Anchor.AddDays(1);
    private static readonly WorkflowScheduleState State = ScheduleOccurrenceCalculator.Initialize(new(
        new("ops", "billing", "hourly"),
        new("hourly", 1, new("invoice", 1), CadenceDefinition.Every(TimeSpan.FromHours(1)), "UTC",
            MissedOccurrencePolicy.Coalesce, null, new("message", [PlatformSchemas.Occurrence], "text")),
        new string('a', 64),
        Anchor,
        TimeSpan.FromMinutes(10),
        TimeSpan.FromMinutes(5)));

    /// <summary>Coalesces a day of missed occurrences into one delivery.</summary>
    [Benchmark]
    public WorkflowSchedulePlan CoalesceHourlyBacklog() => ScheduleOccurrenceCalculator.Reconcile(State, Cutoff);
}
