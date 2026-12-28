using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

using Bifrost.Durable.Allocation;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Postgres;
using Bifrost.Services;
using Bifrost.Services.Scheduling;

using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ScheduleJournalTests
{
    private const string ScheduleChild = "BIFROST_RUNTIME_INSERT_CHILD";

    [Test]
    [Property("Consumer", "440")]
    public async Task ScheduledInsertFollowsCommit()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(1));
        var token = timeout.Token;
        if (Environment.GetEnvironmentVariable(ScheduleChild) is { } child)
        {
            var args = JsonSerializer.Deserialize<InsertSettings>(child) ?? throw new InvalidOperationException("Expected non-null value.");
            await using var workerSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(args.Connection);
            await ScheduleOrderAsync(workerSource, args, false, token);
            await Bifrost.Tests.Shared.DeterministicLatch.WaitUntilCanceledAsync(token);
            return;
        }

        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var settings = new InsertSettings(db.ConnectionString, $"service-{Guid.NewGuid():N}", "red", now);
        var fixture = KeyedScheduleFixture.CreateNamed(settings.Service, now, "template") with { Tenant = settings.Tenant };
        var scope = new ScheduleScope(settings.Service, settings.Tenant, "paid");
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(token);
        var store = new ProducerStore(settings.Tenant, source, typeof(ScheduledOrders));
        await store.InstallAsync(token);
        await using var create = source.CreateCommand("CREATE TABLE purchases(id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY)");
        await create.ExecuteNonQueryAsync(token);
        await Assert.ThrowsAsync<InsertFailure>(() => ScheduleOrderAsync(source, settings, true, token));
        await Assert.That(await journal.ReadScheduleAsync(scope, token)).IsNull();
        await using var read = source.CreateCommand("SELECT id FROM purchases");
        await Assert.That(await read.ExecuteScalarAsync(token)).IsNull();

        var start = new ProcessStartInfo("dotnet") { UseShellExecute = false };
        start.ArgumentList.Add(typeof(ScheduleJournalTests).Assembly.Location);
        start.ArgumentList.Add("--treenode-filter");
        start.ArgumentList.Add("/*/*/ScheduleJournalTests/" + nameof(ScheduledInsertFollowsCommit));
        start.Environment[ScheduleChild] = JsonSerializer.Serialize(settings);
        using var writer = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
        try
        {
            while (await journal.ReadScheduleAsync(scope, token) is null)
            {
                if (writer.HasExited)
                {
                    throw new InvalidOperationException($"Schedule writer exited ({writer.ExitCode}).");
                }

                await Task.Delay(30, token);
            }
        }
        finally
        {
            if (!writer.HasExited)
            {
                writer.Kill(entireProcessTree: true);
            }

            await writer.WaitForExitAsync();
        }

        var orderId = (int)TestValue.Required(await read.ExecuteScalarAsync(token));
        var restarted = new PostgresWorkflowScheduleJournal(source);
        var due = now.AddMinutes(1);
        await Assert.That(await restarted.ReadDueAsync(settings.Service, due.AddSeconds(-1), 1, token)).IsEmpty();
        var wake = (await restarted.ReadDueAsync(settings.Service, due, 1, token)).Single();
        await Assert.That(await restarted.ReconcileAsync(wake, due, token)).IsEqualTo(1);
        var claim = (await restarted.ClaimCompatibleAsync(settings.Service, [fixture.Route.GraphDigest], due, Lease, token)) ?? throw new InvalidOperationException("Expected non-null value.");
        await Assert.That(claim.Occurrence.RuntimeInput).IsEqualTo(JsonSerializer.Serialize(orderId.ToString(CultureInfo.InvariantCulture)));
        var result = await fixture.Bindings.DeliverAsync(restarted, claim, due, Lease, token);
        await Assert.That(result?.Status).IsEqualTo(AdmissionStatus.Accepted);
        await Assert.That(await restarted.ReconcileAsync(wake, due, token)).IsEqualTo(0);
        await Assert.That((await restarted.ReadHistoryAsync(scope)).Occurrences.Count).IsEqualTo(1);
    }

    private static async Task ScheduleOrderAsync(NpgsqlDataSource source, InsertSettings args, bool fail, CancellationToken token)
    {
        var journal = new PostgresWorkflowScheduleJournal(source);
        var fixture = KeyedScheduleFixture.CreateNamed(args.Service, args.Now, "template") with { Tenant = args.Tenant };
        var store = new ProducerStore(args.Tenant, source, typeof(ScheduledOrders));
        await store.ExecuteAsync(args.Tenant, Guid.NewGuid(), async session =>
        {
            await using var orders = new ScheduledOrders(session.Connection);
            await session.EnlistAsync(orders, token);
            var purchase = new Purchase();
            orders.Add(purchase);
            await orders.SaveChangesAsync(token);
            var request = Reminder("paid", args.Now, "UTC") with
            {
                Cadence = CadenceDefinition.Once(args.Now.AddMinutes(1)),
                Input = JsonSerializer.Serialize(purchase.Id.ToString(CultureInfo.InvariantCulture)),
            };
            await session.ScheduleAsync(journal, fixture.Bindings, Operator(fixture), request, args.Now, token);
            if (fail)
            {
                throw new InsertFailure();
            }
        }, token);
    }

    private sealed record InsertSettings(string Connection, string Service, string Tenant, DateTimeOffset Now);

    private sealed class InsertFailure : Exception;

    private sealed class Purchase
    {
        public int Id { get; set; }
    }

    private sealed class ScheduledOrders(NpgsqlConnection connection) : DbContext(new DbContextOptionsBuilder().UseNpgsql(connection).Options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<Purchase>().ToTable("purchases").Property(row => row.Id).HasColumnName("id").ValueGeneratedOnAdd();
        }
    }
}
