using Bifrost.AspNetCore;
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
    /// <summary>
    /// An operator with a service-wide listing grant pages the service's calendars in every tenant through the discovery route,
    /// in (tenant, name) order, with each calendar's tenant. Each calendar still needs its state-read grant, and an actor
    /// without the service-wide grant gets nothing.
    /// </summary>
    /// <param name="durable">Whether the route reads the PostgreSQL journal.</param>
    /// <returns>A task that completes after the last page.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ScheduleDiscoveryListsEveryTenantForAServiceWideGrant(bool durable)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        var service = "listing-" + Guid.NewGuid().ToString("N");
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        WorkflowSchedule Calendar(string tenant, string key) => new(new(service, tenant, key),
            new(key, 1, new("export", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1)), "UTC", MissedOccurrencePolicy.Skip, null,
                new("project", [PlatformSchemas.Occurrence], "job-input")), new string('a', 64), now, TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(5));
        await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(ConnectionVariable)!);
        IWorkflowScheduleAdministration store = durable ? new PostgresWorkflowScheduleJournal(db) : new InMemoryWorkflowScheduleJournal();
        if (store is PostgresWorkflowScheduleJournal postgres) await postgres.InitializeAsync(ct);
        foreach (var (tenant, key) in new[] { ("tenant-b", "every"), ("tenant-test", "every"), ("tenant-a", "second"), ("tenant-a", "every"), ("tenant-a", "secret") })
        {
            await store.CreateAsync(Calendar(tenant, key), ct);
        }

        await using var host = await StartCalendar(store, new ServiceListingAccess(service), ct);
        using var http = ConnectCalendar(host, "operator-fixture");
        using var httpReader = ConnectCalendar(host, "producer-fixture");
        var client = new BifrostClient(http);
        var query = new ScheduleDiscoveryQueryV1(1, service, "tenant-test", Limit: 2, AllTenants: true);

        var read = new List<(string? Tenant, string Name)>();
        string? cursor = null;
        do
        {
            var page = (await client.DiscoverSchedulesAsync(query with { Cursor = cursor }, ct))!;
            read.AddRange(page.Items.Select(item => (item.Tenant, item.Name)));
            cursor = page.Cursor;
        }
        while (cursor is not null);

        await Assert.That(read.SequenceEqual([("tenant-a", "every"), ("tenant-a", "second"), ("tenant-b", "every"), ("tenant-test", "every")])).IsTrue();
        await Assert.That((await client.DiscoverSchedulesAsync(query with { AllTenants = null }, ct))!.Items.Single().Tenant).IsNull();
        await Assert.That(await new BifrostClient(httpReader).DiscoverSchedulesAsync(query, ct)).IsNull();
        await Assert.That(async () => await client.DiscoverSchedulesAsync(query with { Name = "every", Limit = null }, ct)).Throws<ArgumentException>();
    }

    /// <summary>
    /// One all-tenants request stops after the scan limit of 1,024 calendars, even when the actor can read none of the calendars it read. The page
    /// is empty and carries a cursor, and the next request continues after the last calendar read.
    /// </summary>
    /// <returns>A task that completes after the second page.</returns>
    [Test]
    public async Task ScheduleDiscoveryOfEveryTenantStopsAtTheScanLimit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var ct = timeout.Token;
        var service = "listing-" + Guid.NewGuid().ToString("N");
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        WorkflowSchedule Calendar(string tenant, string key) => new(new(service, tenant, key),
            new(key, 1, new("export", 1), CadenceDefinition.Every(TimeSpan.FromMinutes(1)), "UTC", MissedOccurrencePolicy.Skip, null,
                new("project", [PlatformSchemas.Occurrence], "job-input")), new string('a', 64), now, TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(5));
        var store = new InMemoryWorkflowScheduleJournal(new WorkflowScheduleLimits { SchedulesPerService = 4096 });
        for (int index = 0; index < 1034; index++)
        {
            await store.CreateAsync(Calendar($"tenant-{index:D5}", "secret"), ct);
        }

        await store.CreateAsync(Calendar("tenant-z", "every"), ct);
        await using var host = await StartCalendar(store, new ServiceListingAccess(service), ct);
        using var http = ConnectCalendar(host, "operator-fixture");
        var client = new BifrostClient(http);
        var query = new ScheduleDiscoveryQueryV1(1, service, "tenant-test", Limit: 5, AllTenants: true);

        var first = (await client.DiscoverSchedulesAsync(query, ct))!;
        await Assert.That(first.Items.Length).IsEqualTo(0);
        await Assert.That(first.Cursor).IsNotNull();
        var second = (await client.DiscoverSchedulesAsync(query with { Cursor = first.Cursor }, ct))!;
        await Assert.That(second.Items.Select(item => (item.Tenant, item.Name)).SequenceEqual([("tenant-z", "every")])).IsTrue();
        await Assert.That(second.Cursor).IsNull();
    }

    private sealed class ServiceListingAccess(string service) : IScheduleOperatorAccess
    {
        public ValueTask<bool> AllowsListingAsync(JobHttpPrincipal actor, string selected, string tenant, CancellationToken cancellationToken) =>
            ValueTask.FromResult(selected == service && actor.TenantId == tenant);

        public ValueTask<bool> AllowsServiceListingAsync(JobHttpPrincipal actor, string selected, CancellationToken cancellationToken) =>
            ValueTask.FromResult(selected == service && actor.ActorId == "operator");

        public ValueTask<bool> AllowsAsync(JobHttpPrincipal actor, ScheduleScope scope, ScheduleOperatorRequestV1 command, CancellationToken cancellationToken) =>
            ValueTask.FromResult(scope.Service == service && scope.Key != "secret" && command.Action == ScheduleOperatorActionV1.State);

        public ValueTask<WorkflowSchedule?> FindDefinitionAsync(ScheduleScope scope, long generation, CancellationToken cancellationToken) =>
            ValueTask.FromResult<WorkflowSchedule?>(null);
    }
}
