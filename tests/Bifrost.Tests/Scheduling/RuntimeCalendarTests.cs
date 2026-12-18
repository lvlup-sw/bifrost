using Bifrost.Services.Scheduling;

namespace Bifrost.Tests.Scheduling;

public sealed class RuntimeCalendarTests
{
    [Test]
    [Property("Consumer", "51")]
    public async Task WeeklyExceptionsRespectZone()
    {
        var march = new DateTimeOffset(2026, 3, 7, 0, 0, 0, TimeSpan.Zero);
        var schedule = new WorkflowSchedule(new("sales", "red", "reminder"),
            new("reminder", 1, new("email", 1), CadenceDefinition.CronExpression("30 2 * * *"), "America/New_York",
                MissedOccurrencePolicy.Skip, null, new("message", [PlatformSchemas.Occurrence], "text")),
            new string('a', 64), march, TimeSpan.FromDays(10), TimeSpan.FromMinutes(5))
        {
            Runtime = new("template", "\"default\"", [new(DayOfWeek.Saturday, "\"sat\""), new(DayOfWeek.Tuesday, "\"tue\"")],
                ["2026-03-09"], false),
        };
        var spring = ScheduleOccurrenceCalculator.Reconcile(ScheduleOccurrenceCalculator.Initialize(schedule), march.AddDays(4));
        await Assert.That(spring.Occurrences.Length).IsEqualTo(2);
        await Assert.That(spring.Occurrences[0].NominalAt).IsEqualTo(march.AddHours(7.5));
        await Assert.That(spring.Occurrences[0].RuntimeInput).IsEqualTo("\"sat\"");
        await Assert.That(spring.Occurrences[1].NominalAt).IsEqualTo(march.AddDays(3).AddHours(6.5));
        await Assert.That(spring.Occurrences[1].RuntimeInput).IsEqualTo("\"tue\"");

        var october = new DateTimeOffset(2026, 10, 31, 0, 0, 0, TimeSpan.Zero);
        var fall = schedule with
        {
            Anchor = october,
            Definition = schedule.Definition with { Cadence = CadenceDefinition.CronExpression("30 1 * * *") },
        };
        var autumn = ScheduleOccurrenceCalculator.Reconcile(ScheduleOccurrenceCalculator.Initialize(fall), october.AddDays(3));
        await Assert.That(autumn.Occurrences.Length).IsEqualTo(3);
        await Assert.That(autumn.Occurrences[0].NominalAt).IsEqualTo(october.AddHours(5.5));
        await Assert.That(autumn.Occurrences[1].NominalAt).IsEqualTo(october.AddDays(1).AddHours(5.5));
        await Assert.That(autumn.Occurrences[1].RuntimeInput).IsEqualTo("\"default\"");
        await Assert.That(autumn.Occurrences[2].NominalAt).IsEqualTo(october.AddDays(2).AddHours(6.5));
    }
}
