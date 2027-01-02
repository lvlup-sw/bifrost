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

    [Test]
    public async Task RegisteredCadenceRequiresWellFormedUtf16()
    {
        static bool Valid(string payload)
        {
            var cadence = new CadenceDefinition(CadenceKind.Custom)
            {
                Registration = new RegisteredCadence(JobKey, payload, TimeSpan.FromMinutes(1)),
            };
            return ScheduleOccurrenceCalculator.IsValid(
                new ScheduleDefinition("calendar", 1, JobKey, cadence, "UTC", MissedOccurrencePolicy.Coalesce, null, Binding));
        }

        await Assert.That(Valid("\"\ud83d\ude00\"")).IsTrue();
        await Assert.That(Valid("\"\ud800\"")).IsFalse();
        await Assert.That(Valid("\"\udc00\"")).IsFalse();
        await Assert.That(Valid("null")).IsFalse();
        await Assert.That(Valid("{} {}")).IsFalse();
        var longPrefix = "\"" + new string('é', 512);
        await Assert.That(Valid(longPrefix + "\"")).IsTrue();
        await Assert.That(Valid(longPrefix + "\ud800\"")).IsFalse();
    }

    /// <summary>
    /// Verifies that parsing more than <see cref="ScheduleOccurrenceCalculator.MaxCachedExpressions"/>
    /// distinct cron expressions stays strictly bounded at capacity.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [NotInParallel]
    public async Task ScheduleOccurrenceCalculator_ManyDistinctCronExpressions_BoundsCacheAtMaxCapacity()
    {
        const int minutesPerDay = 24 * 60;
        int expressions = Math.Min(4 * minutesPerDay, ScheduleOccurrenceCalculator.MaxCachedExpressions + 250);
        for (int index = 0; index < expressions; index++)
        {
            int day = 1 + (index / minutesPerDay);
            int hour = (index / 60) % 24;
            int minute = index % 60;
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
