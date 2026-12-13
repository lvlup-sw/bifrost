using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Execution.Scheduling;
using Bifrost.Services;
using Bifrost.Services.Compilation;
using Bifrost.Services.Scheduling;
using Bifrost.Testing;

namespace Bifrost.Durable.Tests;

// A catalog change that only moves the graph digest rebinds the stored schedule in place: the cadence state and its
// undelivered occurrences carry over to the new host, in both journals.
public sealed partial class ScheduleJournalTests
{
    private static readonly string NewDigest = new('b', 64);

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SameGenerationDigestChangeRebindsTheScheduleAndItsPendingOccurrences(bool postgres)
    {
        await using var source = DataSource();
        var journal = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var now = DateTimeOffset.UtcNow;
        var schedule = EveryMinute(now, generation: 3);
        await Assert.That(await journal.RegisterAsync(schedule)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        var before = (await journal.ReadScheduleAsync(schedule.Scope))!;
        await Assert.That(await journal.ReconcileAsync(before.Wake!, now)).IsGreaterThanOrEqualTo(1);
        var reconciled = (await journal.ReadScheduleAsync(schedule.Scope))!;

        var rebound = schedule with { GraphDigest = NewDigest };
        await Assert.That(await journal.RegisterAsync(rebound)).IsEqualTo(ScheduleRegistrationOutcome.Rebound);
        await Assert.That(await journal.RegisterAsync(rebound)).IsEqualTo(ScheduleRegistrationOutcome.Duplicate);
        var after = (await journal.ReadScheduleAsync(schedule.Scope))!;
        await Assert.That(after.Schedule.GraphDigest).IsEqualTo(NewDigest);
        await Assert.That(after.NextAt).IsEqualTo(reconciled.NextAt);
        await Assert.That(after.Revision).IsEqualTo(reconciled.Revision);

        var claim = postgres
            ? await ((PostgresWorkflowScheduleJournal)journal.Raw).ClaimCompatibleAsync(schedule.Scope.Service, [NewDigest], now, Lease)
            : await journal.ClaimAsync(schedule.Scope.Service, now, Lease);
        await Assert.That(claim).IsNotNull();
        await Assert.That(claim!.Occurrence.GraphDigest).IsEqualTo(NewDigest);
        await Assert.That(claim.Occurrence.Generation).IsEqualTo(3L);
    }

    // A rebind changes the pinned occurrence a live claim names, so that claim can never settle; the rebind must release
    // its lease, or the occurrence waits out the lease and can pass its deadline undelivered.
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RebindingReleasesTheStaleClaimSoTheOccurrenceIsClaimableAtOnceUnderTheNewDigest(bool postgres)
    {
        await using var source = DataSource();
        var journal = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var now = DateTimeOffset.UtcNow;
        var lease = TimeSpan.FromSeconds(30);
        var schedule = EveryMinute(now, generation: 2);
        await Assert.That(await journal.RegisterAsync(schedule)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.ReconcileAsync((await journal.ReadScheduleAsync(schedule.Scope))!.Wake!, now)).IsGreaterThanOrEqualTo(1);
        var stale = (await journal.ClaimAsync(schedule.Scope.Service, now, lease))!;
        await Assert.That(stale).IsNotNull();

        await Assert.That(await journal.RegisterAsync(schedule with { GraphDigest = NewDigest })).IsEqualTo(ScheduleRegistrationOutcome.Rebound);
        var later = now.AddSeconds(1);
        var fresh = postgres
            ? await ((PostgresWorkflowScheduleJournal)journal.Raw).ClaimCompatibleAsync(schedule.Scope.Service, [NewDigest], later, lease)
            : await journal.ClaimAsync(schedule.Scope.Service, later, lease);
        await Assert.That(fresh).IsNotNull();
        await Assert.That(fresh!.Occurrence.Id).IsEqualTo(stale.Occurrence.Id);
        await Assert.That(fresh.Occurrence.GraphDigest).IsEqualTo(NewDigest);
        await Assert.That(fresh.Occurrence.Projection).IsEqualTo(stale.Occurrence.Projection);
        await Assert.That(fresh.Occurrence.AdmissionDeadline).IsEqualTo(stale.Occurrence.AdmissionDeadline);
        await Assert.That(await journal.SettleAsync(stale, ScheduleSettlement.Delivered, later)).IsFalse();
        await Assert.That(await journal.SettleAsync(fresh, ScheduleSettlement.Delivered, later)).IsTrue();
        await Assert.That((await journal.ReadOccurrenceAsync(schedule.Scope, fresh.Occurrence.Id))!.Status)
            .IsEqualTo(WorkflowOccurrenceStatus.Delivered);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ADifferentCadenceAtTheSameGenerationStillConflicts(bool postgres)
    {
        await using var source = DataSource();
        var journal = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var schedule = EveryMinute(DateTimeOffset.UtcNow, generation: 1);
        await journal.RegisterAsync(schedule);
        var changed = schedule with
        {
            GraphDigest = NewDigest,
            Definition = schedule.Definition with { Cadence = CadenceDefinition.Every(TimeSpan.FromMinutes(2)) },
        };
        await Assert.That(await journal.RegisterAsync(changed)).IsEqualTo(ScheduleRegistrationOutcome.Conflict);
        await Assert.That((await journal.ReadScheduleAsync(schedule.Scope))!.Schedule.GraphDigest).IsEqualTo(Digest);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task InstallingTheSameCatalogTwiceIsDuplicateAndADigestChangeRebinds(bool postgres)
    {
        await using var source = DataSource();
        var journal = await JournalAsync(source, postgres, new WorkflowScheduleLimits());
        var now = DateTimeOffset.UtcNow;
        var service = $"svc-{Guid.NewGuid():N}";
        var tenant = $"tenant-{Guid.NewGuid():N}";
        var dispatcher = Dispatcher(EveryMinute(now, 1).Definition, EveryMinute(now, 2).Definition with { Key = "second" });

        var first = await InstallAsync(journal, dispatcher, Digest, service, tenant, now.AddMinutes(-3));
        await Assert.That(first.Select(installed => installed.Outcome))
            .IsEquivalentTo([ScheduleRegistrationOutcome.Registered, ScheduleRegistrationOutcome.Registered]);
        var again = await InstallAsync(journal, dispatcher, Digest, service, tenant, now.AddMinutes(5));
        await Assert.That(again.Select(installed => installed.Outcome))
            .IsEquivalentTo([ScheduleRegistrationOutcome.Duplicate, ScheduleRegistrationOutcome.Duplicate]);
        await Assert.That((await journal.ReadScheduleAsync(new(service, tenant, "every")))!.Schedule.Anchor).IsEqualTo(ScheduleOccurrenceCalculator.CanonicalUtc(now.AddMinutes(-3)));

        var moved = await InstallAsync(journal, dispatcher, NewDigest, service, tenant, now);
        await Assert.That(moved.Select(installed => installed.Outcome))
            .IsEquivalentTo([ScheduleRegistrationOutcome.Rebound, ScheduleRegistrationOutcome.Rebound]);
        var lower = Dispatcher(EveryMinute(now, 1).Definition with { Key = "second", Job = new(Job.Name, Job.Version + 1) });
        await Assert.That((await InstallAsync(journal, lower, NewDigest, service, tenant, now)).Single().Outcome)
            .IsEqualTo(ScheduleRegistrationOutcome.Superseded);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ChangedScheduleLimitsLetRegistrationsSucceedAgain(bool postgres)
    {
        await using var source = DataSource();
        var narrow = new WorkflowScheduleLimits { SchedulesPerTenant = 1 };
        var journal = await JournalAsync(source, postgres, narrow);
        var first = EveryMinute(DateTimeOffset.UtcNow, 1);
        var second = first with { Scope = first.Scope with { Key = "second" }, Definition = first.Definition with { Key = "second" } };
        await Assert.That(await journal.RegisterAsync(first)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
        await Assert.That(await journal.RegisterAsync(second)).IsEqualTo(ScheduleRegistrationOutcome.Capacity);

        var wider = new WorkflowScheduleLimits { SchedulesPerTenant = 4 };
        var service = first.Scope.Service;
        if (postgres)
        {
            var stored = (PostgresWorkflowScheduleJournal)journal.Raw;
            await Assert.That((await stored.ReadScheduleLimitsAsync(service))!.SchedulesPerTenant).IsEqualTo(1);
            await Assert.That((await stored.ChangeScheduleLimitsAsync(service, wider))!.SchedulesPerTenant).IsEqualTo(1);
            await Assert.That((await stored.ReadScheduleLimitsAsync(service))!.SchedulesPerTenant).IsEqualTo(4);
            await Assert.That(async () => await journal.RegisterAsync(second)).Throws<InvalidOperationException>();
            journal = await JournalAsync(source, postgres: true, wider);
        }
        else
        {
            var local = (InMemoryWorkflowScheduleJournal)journal.Raw;
            await Assert.That((await local.ChangeScheduleLimitsAsync(service, wider))!.SchedulesPerTenant).IsEqualTo(1);
            await Assert.That((await local.ReadScheduleLimitsAsync(service))!.SchedulesPerTenant).IsEqualTo(4);
        }

        await Assert.That(await journal.RegisterAsync(second)).IsEqualTo(ScheduleRegistrationOutcome.Registered);
    }

    private static async Task<Store> JournalAsync(Npgsql.NpgsqlDataSource source, bool postgres, WorkflowScheduleLimits limits)
    {
        if (!postgres)
        {
            return new Store(new InMemoryWorkflowScheduleJournal(limits));
        }

        var journal = new PostgresWorkflowScheduleJournal(source, null, null, null, limits);
        await journal.InitializeAsync();
        return new Store(journal);
    }

    private static ValueTask<IReadOnlyList<ScheduleInstallation>> InstallAsync(Store store, DispatcherManifest dispatcher,
        string digest, string service, string tenant, DateTimeOffset anchor) => store.Raw switch
        {
            IWorkflowScheduleAdministration administration =>
                administration.InstallCatalogSchedulesAsync(new()
                {
                    Dispatcher = dispatcher, GraphDigest = digest, Service = service, Tenant = tenant, Anchor = anchor,
                }),
            _ => throw new InvalidOperationException("Unknown journal."),
        };

    private static DispatcherManifest Dispatcher(params ScheduleDefinition[] schedules) =>
        new(new RoleManifestHeader(1, 1, ServiceRole.Dispatcher, "svc", Digest, [], []), [], [], [.. schedules], []);

    private static WorkflowSchedule EveryMinute(DateTimeOffset now, long generation) =>
        new(new($"svc-{Guid.NewGuid():N}", $"tenant-{Guid.NewGuid():N}", "every"),
            new("every", generation, Job, CadenceDefinition.Every(TimeSpan.FromMinutes(1)), "UTC", MissedOccurrencePolicy.Skip, null,
                new("project", [PlatformSchemas.Occurrence], "job-input")),
            Digest, now.AddSeconds(-90), TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
}

// Both journals behind the calls these tests make.
internal sealed class Store(object raw)
{
    public object Raw { get; } = raw;

    private IWorkflowScheduleJournal Journal => (IWorkflowScheduleJournal)this.Raw;

    private IWorkflowScheduleOperations Operations => (IWorkflowScheduleOperations)this.Raw;

    public ValueTask<ScheduleRegistrationOutcome> RegisterAsync(WorkflowSchedule schedule) => this.Journal.RegisterAsync(schedule);

    public ValueTask<WorkflowScheduleState?> ReadScheduleAsync(ScheduleScope scope) => this.Operations.ReadScheduleAsync(scope);

    public ValueTask<int> ReconcileAsync(ScheduleWake wake, DateTimeOffset now) => this.Journal.ReconcileAsync(wake, now);

    public ValueTask<ScheduleDeliveryClaim?> ClaimAsync(string service, DateTimeOffset now, TimeSpan lease) =>
        this.Journal.ClaimAsync(service, now, lease);

    public ValueTask<bool> SettleAsync(ScheduleDeliveryClaim claim, ScheduleSettlement settlement, DateTimeOffset now) =>
        this.Journal.SettleAsync(claim, settlement, now);

    public ValueTask<WorkflowOccurrenceReceipt?> ReadOccurrenceAsync(ScheduleScope scope, string occurrenceId) =>
        this.Operations.ReadOccurrenceAsync(scope, occurrenceId);
}
