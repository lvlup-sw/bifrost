using System.Transactions;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

[PostgresAllocatorTests.SkipIfNoAllocationDatabase]
public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "443")]
    public async Task AmbientScopeEnlists()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        var id = Guid.NewGuid();
        foreach (var commit in new[] { false, true })
        {
            await ProcessCommitAsync(source, store, id, commit);
        }

        await using var second = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var other = Store(second);
        using (var scope = Scope())
        {
            await store.ExecuteAsync("red", Guid.NewGuid(), AddRecordAsync);
            await Assert.ThrowsAsync<InvalidOperationException>(() => other.ExecuteAsync("red", Guid.NewGuid(), AddRecordAsync));
        }

        await Assert.That(await CountsAsync(source)).IsEqualTo("1/1/1");

        static async ValueTask ProcessCommitAsync(NpgsqlDataSource source, ProducerStore store, Guid id, bool commit)
        {
            using (var scope = Scope())
            {
                await store.ExecuteAsync("red", id, async session =>
                {
                    await Task.Yield();
                    await AddRecordAsync(session);
                });
                using (var suppressed = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled))
                {
                    await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");
                }

                if (commit)
                {
                    scope.Complete();
                }
            }

            await Assert.That(await CountsAsync(source)).IsEqualTo(commit ? "1/1/1" : "0/0/0");
        }
    }

    [Test]
    [Property("Consumer", "443")]
    public async Task ScopedProducerRejectsIndependentWrites()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        using (var scope = Scope())
        {
            await store.ExecuteInScopeAsync("red", Guid.NewGuid(), async session =>
            {
                await HandleAddRecordAsync(store, session);
            });
            await Assert.ThrowsAsync<InvalidOperationException>(() => store.ExecuteInScopeAsync("red", Guid.NewGuid(), AddRecordAsync));
        }

        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");

        static async ValueTask HandleAddRecordAsync(ProducerStore? store, ProducerSession session)
        {
            await AddRecordAsync(session);
            await Assert.ThrowsAsync<InvalidOperationException>(() => store.ExecuteAsync("red", Guid.NewGuid(), AddRecordAsync));
        }
    }

    [Test]
    [Property("Consumer", "429")]
    public async Task DomainEventsFollowSave()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        var id = Guid.NewGuid();
        var pending = true;
        async Task PublishAsync(ProducerSession session)
        {
            await AddRecordAsync(session);
            session.OnCommitted(() => pending = false);
        }

        await Assert.ThrowsAsync<FixtureFailure>(() => store.ExecuteAsync("red", id, async session =>
        {
            await PublishAsync(session);
            throw new FixtureFailure();
        }));
        await Assert.That(pending).IsTrue();
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");
        await store.ExecuteAsync("red", id, PublishAsync);
        await Assert.That(pending).IsFalse();
        var original = await DeliveryIdAsync(source);
        await store.ExecuteAsync("red", id, _ => throw new FixtureFailure());
        await Assert.That(await DeliveryIdAsync(source)).IsEqualTo(original);
        await Assert.That(await CountsAsync(source)).IsEqualTo("1/1/1");
    }

    [Test]
    [Property("Consumer", "431")]
    public async Task SharedConnectionIsRequired()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            await using var foreignScope = await WorkflowConnectionScope.OpenAsync(source);
            var foreign = foreignScope.Connection;
            await using var module = new Module(foreign);
            await session.EnlistAsync(module);
        }));
        await Assert.ThrowsAsync<DbUpdateException>(() => store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            await AddRecordAsync(session);
            await using var module = new Module(session.Connection);
            await session.EnlistAsync(module);
            module.Add(new Entry { Value = -1 });
            await module.SaveChangesAsync();
        }));
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");
    }

    private static TransactionScope Scope() => new(TransactionScopeOption.Required,
        new TransactionOptions { IsolationLevel = IsolationLevel.ReadCommitted }, TransactionScopeAsyncFlowOption.Enabled);

    private static ProducerStore Store(NpgsqlDataSource source) => new("red", source, typeof(Orders));

    private static async Task<ProducerStore> CreateStoreAsync(NpgsqlDataSource source)
    {
        var store = Store(source);
        await store.InstallAsync();
        await using var command = source.CreateCommand("CREATE TABLE entries (id integer GENERATED ALWAYS AS IDENTITY PRIMARY KEY, value integer NOT NULL CHECK(value > 0))");
        await command.ExecuteNonQueryAsync();
        return store;
    }

    private static async Task AddRecordAsync(ProducerSession session)
    {
        await using var orders = new Orders(session.Connection);
        await session.EnlistAsync(orders);
        var entry = new Entry { Value = 1 };
        orders.Add(entry);
        await orders.SaveChangesAsync();
        await session.PublishAsync(orders, new ProducerEvent("order-created", "orders", "order", entry.Id.ToString(System.Globalization.CultureInfo.InvariantCulture)));
    }

    private static async Task<string> CountsAsync(NpgsqlDataSource source)
    {
        await using var command = source.CreateCommand("""
            SELECT concat((SELECT count(*) FROM entries), '/', (SELECT count(*) FROM bifrost_producer.command),
                '/', (SELECT count(*) FROM bifrost_producer.delivery))
            """);
        return (string)((await command.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<Guid> DeliveryIdAsync(NpgsqlDataSource source)
    {
        await using var command = source.CreateCommand("SELECT delivery_id FROM bifrost_producer.delivery");
        return (Guid)((await command.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private sealed class FixtureFailure : Exception;

    private sealed class Entry
    {
        public int Id { get; set; }

        public int Value { get; set; }

        public uint Version { get; set; }
    }

    private sealed class Orders(NpgsqlConnection connection) : Records(connection);

    private sealed class Module(NpgsqlConnection connection) : Records(connection);

    private abstract class Records(NpgsqlConnection connection) : DbContext(new DbContextOptionsBuilder().UseNpgsql(connection).Options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            var entity = modelBuilder.Entity<Entry>();
            entity.ToTable("entries");
            entity.Property(row => row.Id).HasColumnName("id").ValueGeneratedOnAdd();
            entity.Property(row => row.Value).HasColumnName("value");
            SagaMapping.UseSagaVersion(entity.Property(row => row.Version));
        }
    }
}
