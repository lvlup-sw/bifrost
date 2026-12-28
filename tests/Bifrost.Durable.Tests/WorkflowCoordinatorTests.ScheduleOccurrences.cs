using System.Net;
using System.Text;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Postgres;
using Npgsql;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Bifrost.Conventions.LockWaitTimingControl]
    public async Task ScheduleOperatorPagesOccurrencesNewestFirst(bool durable)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(50)));
        var ct = timeout.Token;
        var scope = new ScheduleScope("occurrences-" + Guid.NewGuid().ToString("N"), "tenant-test", "nightly");
        var now = DateTimeOffset.UtcNow;
        var definition = new WorkflowSchedule(scope,
            new(scope.Key, 1, new("export", 1), CadenceDefinition.Once(now.AddHours(1)), "UTC", MissedOccurrencePolicy.Skip, null,
                new("project", [PlatformSchemas.Occurrence], "job-input")), new string('a', 64), now, TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(5));
        var access = new CalendarOperatorAccess(definition);
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable) ?? throw new InvalidOperationException("Expected non-null value."));
        using var changes = new LocalScheduleEventLog(100);
        IWorkflowScheduleAdministration journal = durable ? new PostgresWorkflowScheduleJournal(db) :
            new InMemoryWorkflowScheduleJournal(new WorkflowScheduleLimits(), null, TimeProvider.System, changes);
        if (journal is PostgresWorkflowScheduleJournal postgres) await postgres.InitializeAsync(ct);

        ScheduleOperatorRequestV1 Command(ScheduleOperatorActionV1 action) => new(1, scope.Service, scope.Tenant, scope.Key, action);
        await using var app = await StartCalendar(journal, access, ct);
        using var http = ConnectCalendar(app, "operator-fixture");
        var client = new BifrostClient(http);
        var occurrences = Command(ScheduleOperatorActionV1.Occurrences);

        var empty = (await client.OperateScheduleAsync(occurrences, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(empty.Outcome).IsEqualTo("Found");
        await Assert.That(empty.Occurrences).IsEmpty();
        await Assert.That(empty.NextCursor).IsNull();

        await Assert.That(((await client.OperateScheduleAsync(Command(ScheduleOperatorActionV1.Register) with { TargetGeneration = 1 }, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome)
            .IsEqualTo("Registered");
        var triggered = new List<string>();
        for (int i = 0; i < 3; i++)
        {
            var state = (await client.OperateScheduleAsync(Command(ScheduleOperatorActionV1.State), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var trigger = Command(ScheduleOperatorActionV1.Trigger) with
            {
                ExpectedGeneration = 1, ExpectedRevision = state.Revision, RequestId = $"manual-{i}",
            };
            var accepted = (await client.OperateScheduleAsync(trigger, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(accepted.Outcome).IsEqualTo("Accepted");
            triggered.Add(accepted.OccurrenceId ?? throw new InvalidOperationException("Expected non-null value."));
            await Task.Delay(5, ct);
        }

        var worker = (IWorkflowScheduleJournal)journal;
        var claim = (await worker.ClaimAsync(scope.Service, DateTimeOffset.UtcNow.AddSeconds(1), TimeSpan.FromMinutes(1), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await worker.SettleAsync(claim, ScheduleSettlement.Delivered, DateTimeOffset.UtcNow.AddSeconds(1), cancellationToken: ct)).IsTrue();

        var first = (await client.OperateScheduleAsync(occurrences with { Limit = 2 }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(first.Outcome).IsEqualTo("Found");
        await Assert.That(TestValue.Required(first.Occurrences).Length).IsEqualTo(2);
        await Assert.That(first.NextCursor).IsNotNull();
        var second = (await client.OperateScheduleAsync(occurrences with { Limit = 2, Cursor = first.NextCursor }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(TestValue.Required(second.Occurrences).Length).IsEqualTo(1);
        await Assert.That(second.NextCursor).IsNull();
        var paged = first.Occurrences.Concat(second.Occurrences).ToArray();
        await Assert.That(paged.Select(o => o.OccurrenceId).SequenceEqual(Enumerable.Reverse(triggered))).IsTrue();
        await Assert.That(Enumerable.Range(0, Math.Max(0, paged.Length - 1)).All(i => paged[i].NominalAt >= paged[i + 1].NominalAt)).IsTrue();
        await Assert.That(paged.Single(o => o.OccurrenceId == claim.Occurrence.Id).Status).IsEqualTo(ScheduleOccurrenceStatusV1.Delivered);
        await Assert.That(paged.Count(o => o.Status == ScheduleOccurrenceStatusV1.Pending)).IsEqualTo(2);

        var delivered = (await client.OperateScheduleAsync(occurrences with { Status = ScheduleOccurrenceStatusV1.Delivered }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(TestValue.Required(delivered.Occurrences).Single().OccurrenceId).IsEqualTo(claim.Occurrence.Id);

        foreach (var cursor in new[] { "not-a-cursor!", Convert.ToBase64String(Encoding.UTF8.GetBytes("1|-|0|x")) })
        {
            using var bad = await http.PostAsync("/bifrost/v1/schedules/operate", JsonBody(occurrences with { Cursor = cursor }), ct);
            await Assert.That(bad.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        }

        using var mismatched = await http.PostAsync("/bifrost/v1/schedules/operate",
            JsonBody(occurrences with { Limit = 2, Cursor = first.NextCursor, Status = ScheduleOccurrenceStatusV1.Delivered }), ct);
        await Assert.That(mismatched.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
        await Assert.That(ScheduleOperatorRules.IsValid(occurrences with { Limit = 101 })).IsFalse();
        await Assert.That(ScheduleOperatorRules.IsValid(Command(ScheduleOperatorActionV1.State) with { Cursor = first.NextCursor })).IsFalse();
    }

    private static ByteArrayContent JsonBody(ScheduleOperatorRequestV1 command)
    {
        var content = new ByteArrayContent(WireJson.Serialize(command));
        content.Headers.ContentType = new("application/json");
        return content;
    }
}
