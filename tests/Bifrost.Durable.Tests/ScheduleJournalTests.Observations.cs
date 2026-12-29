using System.Globalization;
using System.Security.Cryptography;
using Bifrost.Client;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Server;
using Bifrost.Services.Scheduling;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [Property("Consumer", "56")]
    public async Task PodTimingIsTraceable()
    {
        static NpgsqlDataSource Pod(string pod) =>
            BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(AllocationConnectionString) { ApplicationName = pod }.ConnectionString);
        await using var a = Pod("pod-a");
        await using var b = Pod("pod-b");
        var scheduler = new PostgresWorkflowScheduleJournal(a);
        var publisher = new PostgresWorkflowScheduleJournal(b);
        await scheduler.InitializeAsync();
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "once", "other");
        var store = new OperationsStore(a, "unused", RandomNumberGenerator.GetBytes(32));
        await using var api = await WorkflowCoordinatorTests.OperationsHostAsync(store, fixture.Tenant);
        using var http = new HttpClient { BaseAddress = new Uri(api.Urls.Single()) };
        var client = new BifrostClient(http);
        foreach (var name in new[] { "once", "other" })
        {
            var lease = await fixture.StartAsync(scheduler, name);
            var receipt = ((await fixture.Bindings.DeliverAsync(publisher, lease, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(a);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync();
            await Assert.That(await new PostgresAllocator().ClaimAsync(tx, fixture.Tenant, receipt.WorkId, Lease)).IsNotNull();
            await FencedCommit.CommitOnceAsync(tx);
            var record = await client.ObserveAsync(new() { View = "Occurrence", Id = lease.Occurrence.Id, Service = fixture.ServiceKey });
            await Assert.That(record.WorkId).IsEqualTo(receipt.WorkId.ToString("D"));
            await Assert.That(record.OccurrenceId).IsEqualTo(lease.Occurrence.Id);
            await Assert.That(record.Scheduler).IsEqualTo(name == "once" ? "pod-a" : "pod-b");
            await Assert.That(record.Publisher).IsEqualTo(name == "once" ? "pod-b" : "pod-a");
            await Assert.That(record.Worker).IsEqualTo("pod-a");
            var times = new[] { record.NominalAt, record.RecordedAt, record.AdmittedAt, record.ClaimedAt, record.ObservedAt }
                .Select(value => DateTimeOffset.Parse(value ?? throw new InvalidOperationException("Expected non-null value."), CultureInfo.InvariantCulture)).ToArray();
            await Assert.That(times[0]).IsEqualTo(now);
            await Assert.That(times.SequenceEqual(times.Order())).IsTrue();
            (scheduler, publisher) = (publisher, scheduler);
        }
    }
}
