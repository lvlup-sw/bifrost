using System.Globalization;
using System.Security.Cryptography;
using System.Text.Json;
using Bifrost.Client;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.Workflow.Scheduling;
using Bifrost.Durable.Workflow.Supervisor;
using Bifrost.Postgres;
using Bifrost.Server;
using Bifrost.Services;
using Bifrost.Services.Scheduling;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ScheduleJournalTests
{
    [Test]
    [ProducerTests.RequiresBroker]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RecurringImportSurvivesLostConfirmation(bool optimized)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var journal = new PostgresWorkflowScheduleJournal(source);
        await journal.InitializeAsync(token);
        await using var setup = source.CreateCommand("""
            CREATE TABLE purchases(id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY);
            CREATE TABLE imports(id integer PRIMARY KEY REFERENCES purchases)
            """);
        await setup.ExecuteNonQueryAsync(token);
        var now = ScheduleOccurrenceCalculator.CanonicalUtc(DateTimeOffset.UtcNow);
        var fixture = KeyedScheduleFixture.Create(now, "template");
        var service = fixture.ServiceKey;
        var orders = new Dictionary<string, int>();
        var jobs = new Dictionary<string, (string Occurrence, Guid Work, Guid Lease)>();
        await ProducerTests.RecoverDeliveryAsync(db.ConnectionString, source, StageAsync, RestartAsync, async (transaction, delivery) =>
        {
            await using var insert = new NpgsqlCommand("INSERT INTO imports VALUES ($1)", transaction.Connection, transaction);
            PgParamBuilder.For(insert.Parameters).Int(int.Parse(delivery.Payload, CultureInfo.InvariantCulture));
            await insert.ExecuteNonQueryAsync(token);
        }, token);
        await using var imported = source.CreateCommand("SELECT array_agg(id) FROM imports");
        await Assert.That((int[])((await imported.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEquivalentTo(new[] { orders["red"] });
        await WorkflowCoordinatorTests.ImportSupplierAsync(orders, optimized, token);
        foreach (var (tenant, job) in jobs)
        {
            var store = new OperationsStore(source, "unused", RandomNumberGenerator.GetBytes(32));
            await using var first = await WorkflowCoordinatorTests.OperationsHostAsync(store, tenant);
            await using var second = await WorkflowCoordinatorTests.OperationsHostAsync(store, tenant);
            using var http = new HttpClient(new WorkflowCoordinatorTests.ReplicaBalancer(new(first.Urls.Single()), new(second.Urls.Single())))
            {
                BaseAddress = new Uri(first.Urls.Single()),
            };
            var client = new BifrostClient(http);
            var observation = await client.ObserveAsync(new() { View = "Occurrence", Service = service, Id = job.Occurrence }, token);
            await Assert.That(observation.WorkId).IsEqualTo(job.Work.ToString("D"));
            await Assert.That((await client.ObserveAsync(new() { View = "Capacity", Pool = fixture.Route.Pool }, token)).Active).IsEqualTo(1);
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, token);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync(token);
            var outcome = await new PostgresAllocator().CompleteAsync(tx, tenant, job.Work, job.Lease, new(AllocationOutcomeKind.Succeeded, "{}"));
            await Assert.That(outcome.Status).IsEqualTo(OutcomeStatus.Applied);
            await FencedCommit.CommitOnceAsync(tx, token);
            await Assert.That((await client.ObserveAsync(new() { View = "Capacity", Pool = fixture.Route.Pool }, token)).Active).IsEqualTo(0);
        }

        async Task StageAsync(string queue)
        {
            foreach (var tenant in new[] { "red", "blue" })
            {
                var producer = new ProducerStore(tenant, source, typeof(ScheduledOrders));
                await producer.InstallAsync(token);
                await producer.ExecuteAsync(tenant, Guid.NewGuid(), async session =>
                {
                    await using var context = new ScheduledOrders(session.Connection);
                    await session.EnlistAsync(context, token);
                    var purchase = new Purchase();
                    context.Add(purchase);
                    await context.SaveChangesAsync(token);
                    orders.Add(tenant, purchase.Id);
                    var payload = purchase.Id.ToString(CultureInfo.InvariantCulture);
                    var request = Reminder("import", now, "UTC") with
                    {
                        Cadence = CadenceDefinition.CronExpression("* * * * *"),
                        Overlap = ScheduleOverlapPolicy.SkipIfActive,
                        Input = JsonSerializer.Serialize(payload),
                    };
                    await session.ScheduleAsync(journal, fixture.Bindings, Operator(fixture with { Tenant = tenant }), request, now, token);
                    if (tenant != "red")
                    {
                        return;
                    }

                    await session.PublishAsync(context, new ProducerEvent(queue, "import", "created", payload), token);
                }, token);
            }

            now = (await journal.ReadDueAsync(service, now.AddMinutes(1), 2, token)).First().DueAt;
            await Assert.That(await journal.ReconcileDueAsync(service, now, 4)).IsEqualTo(2);
            for (int i = 0; i < 2; ++i)
            {
                var claim = (await journal.ClaimAsync(service, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.");
                var tenant = claim.Occurrence.Scope.Tenant;
                await Assert.That(claim.Occurrence.RuntimeInput).IsEqualTo(JsonSerializer.Serialize(orders[tenant].ToString(CultureInfo.InvariantCulture)));
                var receipt = ((await fixture.Bindings.DeliverAsync(journal, claim, now, Lease)) ?? throw new InvalidOperationException("Expected non-null value.")).Receipt ?? throw new InvalidOperationException("Expected non-null value.");
                await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, token);
                var connection = connectionScope.Connection;
                await using var tx = await connection.BeginTransactionAsync(token);
                var lease = await new PostgresAllocator().ClaimAsync(tx, tenant, receipt.WorkId, TimeSpan.FromMinutes(3));
                jobs.Add(tenant, (claim.Occurrence.Id, receipt.WorkId, (lease ?? throw new InvalidOperationException("Expected non-null value.")).LeaseId));
                await FencedCommit.CommitOnceAsync(tx, token);
            }
        }

        async Task RestartAsync()
        {
            journal = new(source);
            now = now.AddMinutes(1);
            await Assert.That(await journal.ReconcileDueAsync(service, now, 4)).IsEqualTo(2);
            await Assert.That(await journal.ClaimAsync(service, now, Lease)).IsNull();
            foreach (var tenant in jobs.Keys)
            {
                var history = await journal.ReadHistoryAsync(new(service, tenant, "import"));
                await Assert.That(history.Occurrences.Count).IsEqualTo(2);
                await Assert.That(history.Occurrences.Last().Reason).IsEqualTo("OverlapSkipped");
            }
        }
    }
}

public sealed partial class WorkflowCoordinatorTests
{
    [Bifrost.Conventions.LockWaitTimingControl]
    internal static async Task ImportSupplierAsync(Dictionary<string, int> orders, bool optimized, CancellationToken token)
    {
        await using var fixture = await StartMeteredAsync(new() { MaximumConcurrent = 1, Burst = 3, StartsPerSecond = 1 }, "imports", optimized);
        var operations = fixture.Supervisor.Operations;
        async Task<OperationCall> WorkerAsync(string tenant)
        {
            var claim = await StartSupervisedAsync(fixture, tenant, token);
            var request = ((await operations.BeginAsync(claim, token)).Launch ?? throw new InvalidOperationException("Expected non-null value.")).Request;
            return new(claim, request, "supplier", $"import-{orders[tenant]}", Schema);
        }

        var first = await WorkerAsync("red");
        var second = await WorkerAsync("blue");
        var owner = await operations.AcquireAsync(first, token);
        await Assert.That(owner.Grant).IsNotEqualTo(Guid.Empty);
        var wait = (await operations.AcquireAsync(second, token)).Wait;
        await Assert.That(wait?.Reason).IsEqualTo("operation-capacity");
        await operations.DispatchAsync(first, owner.Grant, token);
        await operations.CompleteAsync(first, owner.Grant, Json(orders["red"]), token);
        var remaining = TestValue.Required(wait).At - DateTimeOffset.UtcNow;
        if (remaining > TimeSpan.Zero) await Task.Delay(remaining + TimeSpan.FromMilliseconds(5), token);
        var next = await operations.AcquireAsync(second, token);
        await Assert.That(next.Grant).IsNotEqualTo(Guid.Empty);
        await operations.DispatchAsync(second, next.Grant, token);
        await operations.CompleteAsync(second, next.Grant, Json(orders["blue"]), token);
    }
}
