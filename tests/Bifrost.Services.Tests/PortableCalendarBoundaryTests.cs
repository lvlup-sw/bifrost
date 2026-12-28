using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Services.Tests;

public sealed class PortableCalendarBoundaryTests
{
    private static readonly DateTimeOffset Anchor = DateTimeOffset.UnixEpoch;
    private static readonly TimeSpan Floor = TimeSpan.FromSeconds(23);

    [Test]
    public async Task RegistrationAndReplacementHonorTheConfiguredIntervalFloor()
    {
        var journal = new InMemoryWorkflowScheduleJournal(new WorkflowScheduleLimits { MinimumInterval = Floor });
        var calendar = Calendar(Floor);
        var below = Calendar(Floor - TimeSpan.FromMicroseconds(1));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await journal.RegisterAsync(below));
        await Assert.That(await journal.ReadScheduleAsync(calendar.Scope)).IsNull();
        await journal.RegisterAsync(calendar);
        await Assert.That(TestValue.Required(await journal.ReadScheduleAsync(calendar.Scope)).NextAt).IsEqualTo(Anchor + Floor);
        var replacement = below with { Definition = below.Definition with { Generation = 2 } };
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await journal.ReplaceAsync(new(1, 0), replacement));
        await Assert.That(TestValue.Required(await journal.ReadScheduleAsync(calendar.Scope)).Schedule.Definition.Generation).IsEqualTo(1);
    }

    [Test]
    public async Task PortableDefaultsTreatExactlySixtySecondsLateAsMissed()
    {
        var calendar = Calendar(TimeSpan.FromMinutes(5));
        var entry = ScheduleOccurrenceCalculator.Initialize(calendar);
        var due = entry.NextAt ?? throw new InvalidOperationException("Expected non-null value.");
        foreach (var offset in new[] { -1, 0, 1 })
        {
            var plan = ScheduleOccurrenceCalculator.Reconcile(entry, due.AddSeconds(60).AddMicroseconds(offset));
            await Assert.That(plan.NewlyMissed).IsEqualTo(offset < 0 ? 0L : 1L);
            await Assert.That(plan.Occurrences.Length).IsEqualTo(offset < 0 ? 1 : 0);
        }
    }

    private static WorkflowSchedule Calendar(TimeSpan interval) =>
        new(new("service", "tenant", "schedule"),
            new("schedule", 1, new("work", 1), CadenceDefinition.Every(interval), "UTC",
                MissedOccurrencePolicy.Skip, null, new("projection", [], "work.input")), "digest", Anchor);
}
