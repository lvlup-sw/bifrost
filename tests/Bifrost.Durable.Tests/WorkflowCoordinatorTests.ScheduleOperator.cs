using System.Net;
using System.Net.Http.Headers;
using Bifrost.AspNetCore;
using Bifrost.Client;
using Bifrost.Contracts;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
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
    public async Task ScheduleOperatorPreservesCalendarIdentityUnderAuthenticatedRaces(bool durable)
    {
        using var timeout = new CancellationTokenSource(TestTiming.Deadline(TimeSpan.FromSeconds(50)));
        var ct = timeout.Token;
        var scope = new ScheduleScope("calendar-" + Guid.NewGuid().ToString("N"), "tenant-test", "nightly");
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

        ScheduleOperatorRequestV1 Command(ScheduleOperatorActionV1 action, long? target = null, long? gen = null, long? rev = null,
            string? request = null) => new(1, scope.Service, scope.Tenant, scope.Key, action, target, gen, rev, request);
        var register = Command(ScheduleOperatorActionV1.Register, target: 1);
        var read = Command(ScheduleOperatorActionV1.State);
        var history = Command(ScheduleOperatorActionV1.History);
        string original;
        long checkpoint;
        string? historyId;
        await using (var first = await StartCalendar(journal, access, ct))
        {
            using var permitted = ConnectCalendar(first, "operator-fixture");
            using var reader = ConnectCalendar(first, "producer-fixture");
            using var foreign = ConnectCalendar(first, "other-tenant-fixture");
            using var anonymous = new HttpClient { BaseAddress = permitted.BaseAddress };
            var client = new BifrostClient(permitted);
            var readerClient = new BifrostClient(reader);
            using var anonymousResult = await anonymous.PostAsync("/bifrost/v1/schedules/operate", null, ct);
            await Assert.That(anonymousResult.StatusCode).IsEqualTo(HttpStatusCode.Unauthorized);
            await Assert.That(await readerClient.OperateScheduleAsync(register, ct)).IsNull();
            await Assert.That(await client.OperateScheduleAsync(register with { Schedule = "other" }, ct)).IsNull();
            await Assert.That(await client.OperateScheduleAsync(register with { Tenant = "other" }, ct)).IsNull();
            await Assert.That(await new BifrostClient(foreign).OperateScheduleAsync(register, ct)).IsNull();
            await Assert.That(((await client.OperateScheduleAsync(read, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Missing");
            await Assert.That(((await client.OperateScheduleAsync(register, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Registered");
            await Assert.That((await client.OperateScheduleAsync(register, ct))?.Outcome).IsEqualTo("Duplicate");
            await Assert.That(((await client.OperateScheduleAsync(register with { TargetGeneration = 2 }, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Conflict");
            var state = (await readerClient.OperateScheduleAsync(read, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var trigger = Command(ScheduleOperatorActionV1.Trigger, gen: 1, rev: state.Revision, request: "manual-1");
            var requests = await Task.WhenAll(client.OperateScheduleAsync(trigger, ct), client.OperateScheduleAsync(trigger, ct));
            await Assert.That(requests.Select(r => (r ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).Order(StringComparer.Ordinal).SequenceEqual(["Accepted", "Duplicate"])).IsTrue();
            original = requests[0]?.OccurrenceId ?? throw new InvalidOperationException("Expected an occurrence for the trigger.");
            await Assert.That(requests[1]?.OccurrenceId).IsEqualTo(original);
            var worker = (IWorkflowScheduleJournal)journal;
            var claim = (await worker.ClaimAsync(scope.Service, DateTimeOffset.UtcNow.AddSeconds(1), TimeSpan.FromMinutes(1), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(claim.Occurrence.Id).IsEqualTo(original);
            var pause = Command(ScheduleOperatorActionV1.Pause, gen: 1, rev: state.Revision);
            var racing = await Task.WhenAll(client.OperateScheduleAsync(pause, ct), client.OperateScheduleAsync(pause, ct));
            await Assert.That(racing.Count(r => r?.Outcome == "Updated")).IsEqualTo(1);
            await Assert.That(racing.Count(r => r?.Outcome == "Conflict")).IsEqualTo(1);
            var paused = await client.OperateScheduleAsync(read, ct) ?? throw new InvalidOperationException("Expected a paused schedule.");
            var active = (await client.OperateScheduleAsync(Command(ScheduleOperatorActionV1.Resume, gen: 1, rev: paused.Revision), ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var removal = client.OperateScheduleAsync(Command(ScheduleOperatorActionV1.Remove, gen: 1, rev: active.Revision), ct);
            var competingCreate = client.OperateScheduleAsync(register with { TargetGeneration = 2 }, ct);
            await Task.WhenAll(removal, competingCreate);
            await Assert.That(((await removal) ?? throw new InvalidOperationException("Expected non-null value.")).Lifecycle).IsEqualTo("Removed");
            var created = ((await competingCreate) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome;
            await Assert.That(created is "Conflict" or "Registered").IsTrue();
            await Assert.That((await client.OperateScheduleAsync(register, ct))?.Outcome).IsEqualTo("Conflict");
            await Assert.That((await client.OperateScheduleAsync(register with { TargetGeneration = 2 }, ct))?.Outcome)
                .IsEqualTo(created == "Registered" ? "Duplicate" : "Registered");
            var oldWake = new ScheduleWake(scope, 1, active.NextAt ?? throw new InvalidOperationException("Expected non-null value.")) { Revision = active.Revision ?? throw new InvalidOperationException("Expected non-null value.") };
            await Assert.That(await worker.ReconcileAsync(oldWake, now.AddHours(2), ct)).IsEqualTo(0);
            await Assert.That(await worker.SettleAsync(claim, ScheduleSettlement.Delivered, DateTimeOffset.UtcNow.AddSeconds(2), cancellationToken: ct)).IsFalse();
            var replay = (await client.OperateScheduleAsync(trigger, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(replay.Outcome).IsEqualTo("Duplicate");
            await Assert.That(replay.OccurrenceId).IsEqualTo(original);
            await Assert.That(((await client.OperateScheduleAsync(trigger with { ExpectedGeneration = 2 }, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Conflict");
            var old = (await client.OperateScheduleAsync(Command(ScheduleOperatorActionV1.Occurrence) with { OccurrenceId = original }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(old.Disposition).IsEqualTo("Superseded");
            await Assert.That(old.Generation).IsEqualTo(1L);
            state = await client.OperateScheduleAsync(read, ct) ?? throw new InvalidOperationException("Expected the replacement schedule.");
            var replace = Command(ScheduleOperatorActionV1.Replace, target: 3, gen: 2, rev: state.Revision);
            await Assert.That(((await client.OperateScheduleAsync(replace, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Registered");
            await Assert.That(((await client.OperateScheduleAsync(pause, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Outcome).IsEqualTo("Conflict");
            var all = (await readerClient.OperateScheduleAsync(history, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            var events = all.Changes ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(events.Select(e => e.Sequence).SequenceEqual(Enumerable.Range(1, events.Length).Select(i => (long)i))).IsTrue();
            await Assert.That(events.Select(e => e.Kind).Where(k => k is not "Occurrence").SequenceEqual(
                ["Registered", "Triggered", "Paused", "Resumed", "Removed", "Replaced", "Replaced"])).IsTrue();
            await Assert.That(events.Any(e => e.OccurrenceId == original && e.Disposition == "Superseded")).IsTrue();
            await Assert.That((((await readerClient.OperateScheduleAsync(history with { Limit = 1 }, ct)) ?? throw new InvalidOperationException("Expected non-null value.")).Changes ?? throw new InvalidOperationException("Expected non-null value.")).Single().Kind).IsEqualTo("Registered");
            checkpoint = all.Through ?? throw new InvalidOperationException("Expected non-null value.");
            historyId = all.HistoryId;
            access.Revoked = true;
            await Assert.That(await client.OperateScheduleAsync(history, ct)).IsNull();
            await Assert.That(await client.OperateScheduleAsync(register with { TargetGeneration = 4 }, ct)).IsNull();
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(first);
        }

        access.Revoked = false;
        using var empty = new LocalScheduleEventLog(100);
        IWorkflowScheduleAdministration fresh = durable ? new PostgresWorkflowScheduleJournal(db) :
            new InMemoryWorkflowScheduleJournal(new WorkflowScheduleLimits(), null, TimeProvider.System, empty);
        await using var restart = await StartCalendar(fresh, access, ct);
        using var authenticated = ConnectCalendar(restart, "operator-fixture");
        var again = new BifrostClient(authenticated);
        var restored = (await again.OperateScheduleAsync(read, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(restored.Generation).IsEqualTo(durable ? 3L : (long?)null);
        var resumed = (await again.OperateScheduleAsync(history with { After = checkpoint, HistoryId = historyId }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(resumed.PartialHistory).IsEqualTo(!durable);
        await Assert.That(resumed.Changes).IsEmpty();
        if (!durable)
        {
            await again.OperateScheduleAsync(register, ct);
            var oldCursor = (await again.OperateScheduleAsync(history with { After = 1, HistoryId = historyId }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(oldCursor.PartialHistory).IsTrue();
            await Assert.That(oldCursor.HistoryId).IsNotEqualTo(historyId);
            await Assert.That(oldCursor.Changes?.Single().Kind).IsEqualTo("Registered");
        }

        if (!durable)
        {
            return;
        }

        var retained = (await again.OperateScheduleAsync(Command(ScheduleOperatorActionV1.Occurrence) with { OccurrenceId = original }, ct)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(retained.Disposition).IsEqualTo("Superseded");
    }

    private static async Task<WebApplication> StartCalendar(IWorkflowScheduleAdministration store, IScheduleOperatorAccess access, CancellationToken ct)
    {
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(options => options.Listen(IPAddress.Loopback, 0));
        builder.Services.AddAuthentication("fixture").AddScheme<AuthenticationSchemeOptions, ProducerAuthentication>("fixture", _ => { });
        builder.Services.AddSingleton<IScheduleOperatorAccess>(access);
        builder.Services.AddSingleton<IWorkflowScheduleOperations>(store);
        builder.Services.AddBifrostScheduleOperator<CalendarOperatorAccess>();
        var app = builder.Build();
        app.MapBifrostScheduleOperator();
        await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(app, ct);
        return app;
    }

    private static HttpClient ConnectCalendar(WebApplication app, string token)
    {
        var http = new HttpClient { BaseAddress = new Uri(app.Urls.Single()) };
        http.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token);
        return http;
    }

    private sealed class CalendarOperatorAccess(WorkflowSchedule definition) : IScheduleOperatorAccess
    {
        public bool Revoked { get; set; }

        public ValueTask<bool> AllowsAsync(JobHttpPrincipal actor, ScheduleScope scope, ScheduleOperatorRequestV1 command, CancellationToken cancellationToken) =>
            ValueTask.FromResult(!this.Revoked && scope == definition.Scope && actor.TenantId == scope.Tenant &&
                (actor.ActorId == "operator" || (actor.ActorId == "producer" && command.Action is ScheduleOperatorActionV1.State or ScheduleOperatorActionV1.History)));

        public ValueTask<WorkflowSchedule?> FindDefinitionAsync(ScheduleScope scope, long generation, CancellationToken cancellationToken) =>
            ValueTask.FromResult<WorkflowSchedule?>(scope == definition.Scope && generation is >= 1 and <= 3
                ? definition with { Definition = definition.Definition with { Generation = generation } } : null);
    }
}
