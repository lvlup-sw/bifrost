using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    public async Task PostgresPreservesTheRegisteredCalendarWhenAnIntervalViolatesTheFloor()
    {
        var floor = TimeSpan.FromSeconds(23);
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source, null, null, null, new WorkflowScheduleLimits { MinimumInterval = floor });
        await journal.InitializeAsync();
        var template = ScheduleAt(DateTimeOffset.UtcNow);
        var accepted = template with { Definition = template.Definition with { Cadence = CadenceDefinition.Every(floor) } };
        var refused = template with { Definition = template.Definition with { Cadence = CadenceDefinition.Every(floor.Add(TimeSpan.FromMicroseconds(-1))) } };
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () => await journal.RegisterAsync(refused));
        await Assert.That(await journal.ReadScheduleAsync(template.Scope)).IsNull();
        await journal.RegisterAsync(accepted);
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(async () =>
            await journal.ReplaceAsync(new(1, 0), refused with { Definition = refused.Definition with { Generation = 2 } }));
        var current = await journal.ReadScheduleAsync(template.Scope);
        await Assert.That((current ?? throw new InvalidOperationException("Expected non-null value.")).Schedule.Definition.Cadence.Interval).IsEqualTo(floor);
        await Assert.That(current.Schedule.Definition.Generation).IsEqualTo(1);
    }
}
