using System.Transactions;
using System.Text.Json;

using Bifrost.Contracts;
using Bifrost.Durable.Allocation;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.Workflow;
using Bifrost.Execution;
using Bifrost.Postgres;
using Bifrost.Services;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class WorkflowCoordinatorTests
{
    [Test]
    [Property("Consumer", "436")]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ModuleWritesAreAtomic(bool ambient)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(default);
        var compiled = Compile();
        var declared = compiled.Coordinator.Workflows.First();
        var handle = new WorkflowHandle<int>(compiled.Coordinator.Header.ServiceKey, declared.Key.Name, declared.Key.Version, declared.StateSchema);
        const string tenant = "producer-modules";
        await using var fixture = await Fixture.StartAsync(connectionString: database.ConnectionString, service: compiled, configureProducer: services =>
        {
            services.AddSingleton<IDurableWorkflowStartPolicy>(new ProducerPolicy());
            services.AddScoped(_ => new RemoteJobPrincipal { TenantId = tenant, ActorId = "author" });
            services.AddDurableWorkflowStarts(JsonSerializerOptions.Web);
        });
        await using var scope = fixture.OpenEffectScope();
        var client = scope.ServiceProvider.GetRequiredService<DurableWorkflowClient>();
        var store = await ModuleStoreAsync(fixture.Database, tenant);
        var id = Guid.NewGuid();
        async Task WriteAsync(ProducerSession session)
        {
            await using var orders = new Sales(session.Connection);
            await using var invoices = new Billing(session.Connection);
            await session.EnlistAsync(orders);
            await session.EnlistAsync(invoices);
            await orders.CreateAsync(id);
            await invoices.CreateAsync(id);
            await session.StageWorkflowAsync(async transaction =>
            {
                var start = await client.StartWorkflowAsync(handle, 41, "module-start", transaction);
                await Assert.That(((WorkflowStartResult.Accepted)start.Result).Replayed).IsFalse();
                return start.Commit;
            });
        }

        await Assert.ThrowsAsync<FixtureFault>(() => store.ExecuteAsync(tenant, id, async session =>
        {
            await WriteAsync(session);
            throw new FixtureFault();
        }));
        await Assert.That(await ModuleCountAsync(fixture.Database)).IsEqualTo(0L);
        if (ambient)
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => store.ExecuteInScopeAsync(tenant, id, WriteAsync));
            CallerTransactionCommit rolledBack;
            using (var rollback = ProducerScope())
            {
                (_, rolledBack) = await store.ExecuteInScopeAsync(tenant, id, WriteAsync);
            }

            await rolledBack.AfterCommitAsync();
            await Assert.That(await ModuleCountAsync(fixture.Database)).IsEqualTo(0L);
            CallerTransactionCommit committed;
            using (var commit = ProducerScope())
            {
                (_, committed) = await store.ExecuteInScopeAsync(tenant, id, WriteAsync);
                commit.Complete();
            }

            await committed.AfterCommitAsync();
        }
        else
        {
            await store.ExecuteAsync(tenant, id, WriteAsync);
        }

        await Assert.That(await ModuleCountAsync(fixture.Database)).IsEqualTo(2L);
        var replay = (WorkflowStartResult.Accepted)await client.StartWorkflowAsync(handle, 41, "module-start");
        await Assert.That(replay.Replayed).IsTrue();
    }

    private static TransactionScope ProducerScope() => new(TransactionScopeOption.Required,
        new TransactionOptions { IsolationLevel = IsolationLevel.ReadCommitted }, TransactionScopeAsyncFlowOption.Enabled);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Property("Consumer", "444")]
    public async Task CompletionUsesIssuingStore(bool ambient)
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateMigratedAsync(default);
        await using var fixture = await Fixture.StartAsync(connectionString: database.ConnectionString);
        var lease = await LeaseNewVisitAsync(fixture, 51);
        var tenant = lease.Address.Tenant;
        await using var otherScope = fixture.OpenEffectScope();
        var writer = otherScope.ServiceProvider.GetRequiredService<DurableOutcomeWriter>();
        await Assert.That(ReferenceEquals(writer, fixture.Writer)).IsFalse();
        var store = await ModuleStoreAsync(fixture.Database, tenant);
        await using var foreign = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(foreign.ConnectionString);
        var wrong = await ModuleStoreAsync(source, tenant);
        Task<bool> FinishAsync(ProducerStore selected, Guid leaseId) => selected.ExecuteAsync(tenant, lease.WorkId, session => WriteAsync(session, leaseId));
        async Task WriteAsync(ProducerSession session, Guid leaseId)
        {
            await using var orders = new Sales(session.Connection);
            await session.EnlistAsync(orders);
            await orders.CreateAsync(lease.WorkId);
            await session.CompleteAsync(writer, lease.Address, lease.WorkId, leaseId,
                new AllocationOutcome(AllocationOutcomeKind.Succeeded), new DurableTypedResult(Schema, Json(52)));
        }

        await Assert.ThrowsAsync<InvalidOperationException>(() => FinishAsync(wrong, lease.LeaseId));
        await Assert.That(await ModuleCountAsync(source)).IsEqualTo(0L);
        await Assert.ThrowsAsync<InvalidOperationException>(() => FinishAsync(store, Guid.NewGuid()));
        await Assert.That(await ModuleCountAsync(fixture.Database)).IsEqualTo(0L);
        await Assert.That(await fixture.FindOutcomeAsync(tenant, lease.WorkId, 1)).IsNull();
        if (ambient)
        {
            await VerifyScopedDeliveryAsync(fixture, lease, tenant, writer, store);
        }
        else
        {
            await FinishAsync(store, lease.LeaseId);
        }

        await Assert.That(await ModuleCountAsync(fixture.Database)).IsEqualTo(1L);
        await Assert.That(await fixture.FindOutcomeAsync(tenant, lease.WorkId, 1)).IsNotNull();

        async ValueTask VerifyScopedDeliveryAsync(
            Fixture fixture,
            LeasedVisit lease,
            string tenant,
            DurableOutcomeWriter writer,
            ProducerStore store)
        {
            CallerTransactionCommit rolledBack;
            using (var rollback = ProducerScope())
            {
                (_, rolledBack) = await store.ExecuteInScopeAsync(tenant, lease.WorkId, session => WriteAsync(session, lease.LeaseId));
            }

            await rolledBack.AfterCommitAsync();
            await Assert.That(await fixture.FindOutcomeAsync(tenant, lease.WorkId, 1)).IsNull();
            CallerTransactionCommit committed;
            using (var commit = ProducerScope())
            {
                (_, committed) = await store.ExecuteInScopeAsync(tenant, lease.WorkId, session => WriteAsync(session, lease.LeaseId));
                commit.Complete();
            }

            await committed.AfterCommitAsync();
        }
    }

    private static async Task<ProducerStore> ModuleStoreAsync(NpgsqlDataSource source, string tenant)
    {
        var store = new ProducerStore(tenant, source, typeof(Sales));
        await store.InstallAsync();
        await using var create = source.CreateCommand("CREATE TABLE sales(id uuid PRIMARY KEY); CREATE TABLE invoices(id uuid PRIMARY KEY)");
        await create.ExecuteNonQueryAsync();
        return store;
    }

    private static async Task<long> ModuleCountAsync(NpgsqlDataSource source)
    {
        await using var read = source.CreateCommand("SELECT (SELECT count(*) FROM sales) + (SELECT count(*) FROM invoices)");
        return (long)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private sealed class Sales(NpgsqlConnection connection) : DbContext(new DbContextOptionsBuilder().UseNpgsql(connection).Options)
    {
        public Task CreateAsync(Guid id) => this.Database.ExecuteSqlAsync($"INSERT INTO sales(id) VALUES ({id})");
    }

    private sealed class Billing(NpgsqlConnection connection) : DbContext(new DbContextOptionsBuilder().UseNpgsql(connection).Options)
    {
        public Task CreateAsync(Guid id) => this.Database.ExecuteSqlAsync($"INSERT INTO invoices(id) VALUES ({id})");
    }
}
