using System.Security.Claims;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Property("Consumer", "44")]
    public async Task ReminderInstancesAreIndependent()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = new DateTimeOffset(DateTime.UtcNow.Date.AddDays(1), TimeSpan.Zero);
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var first = Reminder("alice", now, "UTC");
        var second = Reminder("bob", now, "Asia/Tokyo");
        var actor = Operator(fixture);
        var a = await journal.ApplyCalendarAsync(fixture.Bindings, actor, first, now);
        var b = await journal.ApplyCalendarAsync(fixture.Bindings, actor, second, now);
        await Assert.That(a.NextAt).IsEqualTo(now.AddHours(10));
        await Assert.That(b.NextAt).IsEqualTo(now.AddHours(1));
        await journal.ApplyCalendarAsync(fixture.Bindings, actor,
            first with { RequestId = Guid.NewGuid(), Expected = a.Version, Control = ScheduleControl.Remove }, now);
        var restarted = new PostgresWorkflowScheduleJournal(source);
        var wake = (await restarted.ReadDueAsync(fixture.ServiceKey, now.AddHours(12), 5)).Single();
        await Assert.That(wake.Scope.Key).IsEqualTo("bob");
        await Assert.That(await restarted.ReconcileAsync(wake, wake.DueAt)).IsEqualTo(1);
        var claim = (await restarted.ClaimCompatibleAsync(fixture.ServiceKey, [fixture.Route.GraphDigest], wake.DueAt, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claim.Occurrence.RuntimeInput).IsEqualTo("\"bob\"");
        var result = await fixture.Bindings.DeliverAsync(restarted, claim, wake.DueAt, Lease);
        await Assert.That(result?.Status).IsEqualTo(AdmissionStatus.Accepted);
    }

    [Test]
    [Property("Consumer", "65")]
    public async Task FirstTickRespectsActivation()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = new DateTimeOffset(2026, 12, 15, 9, 55, 0, TimeSpan.Zero);
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var request = Reminder("future", now.AddMinutes(10), "UTC");
        var actor = Operator(fixture);
        var created = await journal.ApplyCalendarAsync(fixture.Bindings, actor, request, now);
        await Assert.That(created.NextAt).IsEqualTo(now.AddDays(1).AddMinutes(5));
        await Assert.That(await journal.ReadDueAsync(fixture.ServiceKey, now.AddHours(1), 1)).IsEmpty();
        var paused = await journal.ApplyCalendarAsync(fixture.Bindings, actor,
            request with { RequestId = Guid.NewGuid(), Expected = created.Version, Control = ScheduleControl.Pause }, now);
        var restarted = new PostgresWorkflowScheduleJournal(source);
        var resumed = await restarted.ApplyCalendarAsync(fixture.Bindings, actor,
            request with { RequestId = Guid.NewGuid(), Expected = paused.Version, Control = ScheduleControl.Resume }, now.AddDays(2).AddHours(1));
        await Assert.That(resumed.NextAt).IsEqualTo(now.AddDays(3).AddMinutes(5));
        await Assert.That(await restarted.ReadDueAsync(fixture.ServiceKey, now.AddDays(3), 1)).IsEmpty();
    }

    [Test]
    [Property("Consumer", "74")]
    public async Task ImmediateStartOccursOnce()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = new DateTimeOffset(2026, 12, 15, 10, 0, 0, TimeSpan.Zero);
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var request = Reminder("initial", now, "UTC") with { RunNow = true };
        var actor = Operator(fixture);
        var created = await journal.ApplyCalendarAsync(fixture.Bindings, actor, request, now);
        await Assert.That(created.NextAt).IsEqualTo(now);
        var wake = (await journal.ReadDueAsync(fixture.ServiceKey, now, 1)).Single();
        await Assert.That(await journal.ReconcileAsync(wake, now)).IsEqualTo(1);
        var restarted = new PostgresWorkflowScheduleJournal(source);
        await Assert.That(await restarted.ApplyCalendarAsync(fixture.Bindings, actor, request, now.AddMinutes(1))).IsEqualTo(created);
        await Assert.That(await restarted.ReconcileAsync(wake, now)).IsEqualTo(0);
        await Assert.That((await restarted.ReadDueAsync(fixture.ServiceKey, now.AddDays(1), 2)).Single().DueAt).IsEqualTo(now.AddDays(1));
        await Assert.That((await restarted.ReadHistoryAsync(wake.Scope)).Occurrences.Count).IsEqualTo(1);
    }

    private static RuntimeCalendarCommand Reminder(string key, DateTimeOffset activation, string zone) =>
        new(Guid.NewGuid(), key, "template", null, CadenceDefinition.CronExpression("0 10 * * *"), zone, activation, $"\"{key}\"");

    private static ClaimsPrincipal Operator(KeyedScheduleFixture fixture) =>
        new(new ClaimsIdentity([new Claim("tenant", fixture.Tenant), new Claim("bifrost.calendar", fixture.ServiceKey + "/template")], "fixture"));
}
