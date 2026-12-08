// =============================================================================
// <copyright file="BoundedScheduleCacheTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;

using Microsoft.Extensions.DependencyInjection;

using Bifrost.Execution.Scheduling;
using Bifrost.Services.Scheduling;

namespace Bifrost.Tests.Scheduling;

/// <summary>
/// Tests verifying bounded BitFaster caches in <see cref="ScheduleOccurrenceCalculator"/>
/// and <see cref="WorkflowScheduleCadences"/>.
/// </summary>
[Property("Category", "Unit")]
public sealed class BoundedScheduleCacheTests
{
    private static readonly DateTimeOffset Anchor = new(2026, 1, 5, 0, 0, 0, TimeSpan.Zero);
    private static readonly VersionedKey JobKey = new("report", 1);
    private static readonly BindingReference Binding = new("report.request", [PlatformSchemas.Occurrence], "report.input");
    private static readonly string Digest = new('c', 64);

    /// <summary>
    /// Verifies that parsing more than <see cref="ScheduleOccurrenceCalculator.MaxCachedExpressions"/>
    /// distinct cron expressions stays strictly bounded at capacity.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [NotInParallel]
    public async Task ScheduleOccurrenceCalculator_ManyDistinctCronExpressions_BoundsCacheAtMaxCapacity()
    {
        var parsedCount = 0;
        for (var day = 1; day <= 4 && parsedCount < ScheduleOccurrenceCalculator.MaxCachedExpressions + 250; day++)
        {
            for (var hour = 0; hour < 24 && parsedCount < ScheduleOccurrenceCalculator.MaxCachedExpressions + 250; hour++)
            {
                for (var minute = 0; minute < 60 && parsedCount < ScheduleOccurrenceCalculator.MaxCachedExpressions + 250; minute++)
                {
                    var cron = $"{minute} {hour} {day} * *";
                    var definition = new ScheduleDefinition(
                        "cron-cap",
                        1,
                        JobKey,
                        CadenceDefinition.CronExpression(cron),
                        "UTC",
                        MissedOccurrencePolicy.Coalesce,
                        null,
                        Binding);

                    await Assert.That(ScheduleOccurrenceCalculator.IsValid(definition)).IsTrue();
                    parsedCount++;
                }
            }
        }

        await Assert.That(ScheduleOccurrenceCalculator.CachedCronCount)
            .IsLessThanOrEqualTo(ScheduleOccurrenceCalculator.MaxCachedExpressions);
        await Assert.That(ScheduleOccurrenceCalculator.CachedTimeZoneCount)
            .IsLessThanOrEqualTo(ScheduleOccurrenceCalculator.MaxCachedExpressions);
    }

    /// <summary>
    /// Verifies that <see cref="WorkflowScheduleCadences"/> bounds its faulted-wake cache
    /// when many distinct schedules fail reconciliation.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WorkflowScheduleCadences_ManyFaultedScopes_BoundsFaultedWakeCache()
    {
        var cadence = new FaultingCadence();
        var cadences = new WorkflowScheduleCadences(new TestScopeFactory(cadence));

        var totalScopes = WorkflowScheduleCadences.MaxFaultedWakes + 128;
        for (var i = 0; i < totalScopes; i++)
        {
            var scope = new ScheduleScope("svc", "tenant", $"sched-{i}");
            var schedule = new WorkflowSchedule(
                scope,
                new ScheduleDefinition(
                    $"sched-{i}",
                    1,
                    JobKey,
                    CadenceDefinition.Custom(
                        FaultingCadence.CadenceKey.Name,
                        FaultingCadence.CadenceKey.Version,
                        "{}",
                        TimeSpan.FromMinutes(1)),
                    "UTC",
                    MissedOccurrencePolicy.Coalesce,
                    null,
                    Binding),
                Digest,
                Anchor,
                TimeSpan.Zero,
                TimeSpan.FromMinutes(10));

            var state = cadences.Initialize(schedule);
            await Assert.That(() => cadences.Reconcile(state, Anchor.AddMinutes(5)))
                .Throws<InvalidOperationException>();
        }

        await Assert.That(cadences.FaultedWakeCount)
            .IsLessThanOrEqualTo(WorkflowScheduleCadences.MaxFaultedWakes);
    }

    private sealed class TestScopeFactory(IWorkflowScheduleCadence cadence)
        : IServiceScopeFactory, IServiceScope, IServiceProvider
    {
        private readonly IWorkflowScheduleCadence[] _cadences = [cadence];

        public IServiceProvider ServiceProvider => this;

        public IServiceScope CreateScope() => this;

        public void Dispose()
        {
        }

        public object? GetService(Type serviceType)
            => serviceType == typeof(IEnumerable<IWorkflowScheduleCadence>) ? _cadences : null;
    }

    private sealed class FaultingCadence : IWorkflowScheduleCadence
    {
        internal static readonly VersionedKey CadenceKey = new("faulting", 1);

        private int _calls;

        public VersionedKey Key => CadenceKey;

        public void Validate(JsonElement payload, TimeSpan minimumSpacing)
        {
        }

        public DateTimeOffset? Next(JsonElement payload, DateTimeOffset exclusiveAfter)
        {
            if (Interlocked.Increment(ref _calls) % 2 == 1)
            {
                return exclusiveAfter.AddMinutes(1);
            }

            throw new InvalidOperationException("Simulated calendar calculation failure.");
        }
    }
}
