using Bifrost.Durable.Allocation;
using Bifrost.Durable.Hosting;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Scheduling;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Property("Consumer", "46")]
    public async Task BusyMinuteIsSkipped() =>
        await CheckPollAsync(ScheduleOverlapPolicy.SkipIfActive, 1, TimeSpan.FromMinutes(1));

    [Test]
    [Property("Consumer", "50")]
    [Arguments(ScheduleOverlapPolicy.SkipIfActive)]
    [Arguments(ScheduleOverlapPolicy.KeepOnePending)]
    public async Task PollDoesNotAccumulate(ScheduleOverlapPolicy policy) =>
        await CheckPollAsync(policy, 20, TimeSpan.FromSeconds(30));

    private static async Task CheckPollAsync(ScheduleOverlapPolicy policy, int ticks, TimeSpan interval)
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "poll");
        var spec = Recurring(fixture, "poll", policy, interval);
        await journal.RegisterAsync(spec);
        var first = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddMinutes(2), 1)).Single();
        now = first.DueAt;
        await journal.ReconcileAsync(first, now);
        var owner = (await journal.ClaimAsync(fixture.ServiceKey, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        var admitted = await fixture.Bindings.DeliverAsync(journal, owner, now, Lease);
        await Assert.That(admitted?.Status).IsEqualTo(AdmissionStatus.Accepted);
        for (var i = 0; i < ticks; i++)
        {
            now += interval;
            if (i == ticks / 2)
            {
                journal = new(source);
            }

            await Assert.That(await journal.ReconcileDueAsync(fixture.ServiceKey, now, 5)).IsEqualTo(1);
            await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
        }

        var history = (await journal.ReadHistoryAsync(spec.Scope)).Occurrences;
        var keep = policy == ScheduleOverlapPolicy.KeepOnePending ? 1 : 0;
        await Assert.That(history.Count).IsEqualTo(ticks + 1);
        await Assert.That(history.Count(x => x.Reason == "OverlapSkipped" && x.Status == WorkflowOccurrenceStatus.Rejected)).IsEqualTo(ticks - keep);
        await Assert.That(history.Count(x => x.Reason == "OverlapPending" && x.Status == WorkflowOccurrenceStatus.Pending)).IsEqualTo(keep);
        await CancelPollAsync(source, fixture, (TestValue.Required(admitted).Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId);
        await journal.ReconcileDueAsync(fixture.ServiceKey, now, 5);
        if (keep == 1)
        {
            var next = TestValue.Required(await journal.ClaimAsync(fixture.ServiceKey, now, Lease));
            await Assert.That(next.Occurrence.Id).IsEqualTo(history[1].Occurrence.Id);
            await Assert.That((await fixture.Bindings.DeliverAsync(journal, next, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Accepted);
        }

        await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
    }

    // No allocator pool or worker in this scope can wake the calendar on its behalf.
    [Test]
    public async Task TerminalOwnerWakesTheHeldSuccessorBeforeTheNextTick()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        await OnDemandHostingTests.MigrateAsync(source);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "poll");
        var spec = Recurring(fixture, "poll", ScheduleOverlapPolicy.KeepOnePending, TimeSpan.FromHours(1));
        await journal.RegisterAsync(spec);
        var first = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddHours(2), 1)).Single();
        await journal.ReconcileAsync(first, first.DueAt);
        var owner = (await journal.ClaimAsync(fixture.ServiceKey, first.DueAt, Lease))!;
        var admitted = await fixture.Bindings.DeliverAsync(journal, owner, first.DueAt, Lease);
        await Assert.That(admitted?.Status).IsEqualTo(AdmissionStatus.Accepted);
        var second = first.DueAt.AddHours(1);
        await journal.ReconcileDueAsync(fixture.ServiceKey, second, 5);
        await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, second, Lease)).IsNull();
        var held = (await journal.ReadHistoryAsync(spec.Scope)).Occurrences.Single(x => x.Reason == "OverlapPending");

        var scope = new WorkflowWakeScope(source, "calendar", () => [new("elsewhere", 1, 1)], [], () => true);
        var plan = await WorkflowWakePlan.ReadAsync(scope, fixture.ServiceKey, default);
        await Assert.That(plan).IsTypeOf<WorkflowWakePlan.Scheduled>();
        var scheduled = (WorkflowWakePlan.Scheduled)plan;
        var next = (await journal.ReadDueAsync(fixture.ServiceKey, second.AddHours(2), 1)).Single();
        await Assert.That(scheduled.ObservedAt + scheduled.Delay).IsEqualTo(next.DueAt.UtcDateTime);
        await CancelPollAsync(source, fixture, admitted!.Value.Receipt!.WorkId);
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, "unrelated", default)).IsTypeOf<WorkflowWakePlan.Idle>();
        await Assert.That(await WorkflowWakePlan.ReadAsync(scope, fixture.ServiceKey, default)).IsTypeOf<WorkflowWakePlan.Ready>();

        var fresh = new PostgresWorkflowScheduleJournal(source);
        await fresh.ReconcileDueAsync(fixture.ServiceKey, second, 5);
        var promoted = await fresh.ClaimAsync(fixture.ServiceKey, second, Lease);
        await Assert.That(promoted!.Occurrence.Id).IsEqualTo(held.Occurrence.Id);
        await Assert.That(await fresh.ClaimAsync(fixture.ServiceKey, second, Lease)).IsNull();
    }

    [Test]
    public async Task UpdatedCalendarWaitsForOriginalExecution()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "poll");
        var spec = Recurring(fixture, "poll", ScheduleOverlapPolicy.SkipIfActive, TimeSpan.FromMinutes(1));
        await journal.RegisterAsync(spec);
        var first = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddMinutes(2), 1)).Single();
        now = first.DueAt;
        await journal.ReconcileAsync(first, now);
        var original = (await journal.ClaimAsync(fixture.ServiceKey, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        var admitted = await fixture.Bindings.DeliverAsync(journal, original, now, Lease);
        var replacement = spec with { Anchor = now, Definition = spec.Definition with { Generation = 2 } };
        await Assert.That(await journal.RegisterAsync(replacement)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        now = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddMinutes(2), 1)).Single().DueAt;
        await journal.ReconcileDueAsync(fixture.ServiceKey, now, 2);
        await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
        await CancelPollAsync(source, fixture, ((admitted ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.")).WorkId);
        now = now.AddMinutes(1);
        await journal.ReconcileDueAsync(fixture.ServiceKey, now, 2);
        var next = TestValue.Required(await journal.ClaimAsync(fixture.ServiceKey, now, Lease));
        await Assert.That(next.Occurrence.Generation).IsEqualTo(2L);
        await Assert.That((await fixture.Bindings.DeliverAsync(journal, next, now, Lease))?.Status).IsEqualTo(AdmissionStatus.Accepted);
    }

    [Test]
    [Property("Consumer", "48")]
    public async Task OverlapHonorsSharedCap()
    {
        await using var source = DataSource();
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "busy", "other");
        var busy = Recurring(fixture, "busy", ScheduleOverlapPolicy.SkipIfActive, TimeSpan.FromMinutes(1));
        await journal.RegisterAsync(busy);
        var wake = (await journal.ReadDueAsync(fixture.ServiceKey, now.AddMinutes(2), 1)).Single();
        now = wake.DueAt;
        await journal.ReconcileAsync(wake, now);
        var first = (await journal.ClaimAsync(fixture.ServiceKey, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        var owner = ((await fixture.Bindings.DeliverAsync(journal, first, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        now = now.AddMinutes(1);
        var other = fixture.Spec("other");
        await journal.RegisterAsync(other with { Definition = other.Definition with { Cadence = CadenceDefinition.Once(now) } });
        var replica = new PostgresWorkflowScheduleJournal(source);
        var counts = await Task.WhenAll(journal.ReconcileDueAsync(fixture.ServiceKey, now, 5).AsTask(),
            replica.ReconcileDueAsync(fixture.ServiceKey, now, 5).AsTask());
        await Assert.That(counts.Sum()).IsEqualTo(2);
        var second = (await replica.ClaimAsync(fixture.ServiceKey, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(second.Occurrence.Scope.Key).IsEqualTo("other");
        var independent = ((await fixture.Bindings.DeliverAsync(replica, second, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(await journal.ClaimAsync(fixture.ServiceKey, now, Lease)).IsNull();
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(source))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync())
        {
            var allocator = new PostgresAllocator();
            await Assert.That(await allocator.ClaimAsync(tx, fixture.Tenant, owner.WorkId, TimeSpan.FromMinutes(2))).IsNotNull();
            await Assert.That(await allocator.ClaimAsync(tx, fixture.Tenant, independent.WorkId, TimeSpan.FromMinutes(2))).IsNotNull();
            await FencedCommit.CommitOnceAsync(tx);
        }

        await Assert.That(await ReadScalarAsync(source,
            "SELECT count(*) FROM bifrost_allocation.intent WHERE pool=$1 AND lease_expires_at > now()", fixture.Route.Pool)).IsEqualTo(2L);
        await CancelPollAsync(source, fixture, owner.WorkId);
        await CancelPollAsync(source, fixture, independent.WorkId);
        await Assert.That(await fixture.PendingAsync(source)).IsEqualTo(0L);
        await Assert.That(await ReadScalarAsync(source,
            "SELECT active_count::bigint FROM bifrost_allocation.pool WHERE pool=$1", fixture.Route.Pool)).IsEqualTo(0L);
    }

    private static WorkflowSchedule Recurring(KeyedScheduleFixture fixture, string key, ScheduleOverlapPolicy policy, TimeSpan interval)
    {
        var original = fixture.Spec(key);
        return original with { Overlap = policy, Anchor = fixture.Now, Definition = original.Definition with { Cadence = CadenceDefinition.Every(interval) } };
    }

    private static async Task CancelPollAsync(NpgsqlDataSource source, KeyedScheduleFixture fixture, Guid work)
    {
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using var tx = await connection.BeginTransactionAsync();
        var settled = await new PostgresAllocator().DecideAsync(tx, fixture.Tenant, work,
            new(Guid.NewGuid(), 0, "operator", "stop poll", new(AllocationOutcomeKind.Cancelled, Reason: "stop poll")));
        await Assert.That(settled.Status).IsEqualTo(OutcomeStatus.Applied);
        await FencedCommit.CommitOnceAsync(tx);
    }
}
