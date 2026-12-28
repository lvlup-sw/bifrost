using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "363")]
    public async Task StaleVersionRollsBack()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        await using var seed = source.CreateCommand("INSERT INTO entries(value) VALUES (1)");
        await seed.ExecuteNonQueryAsync();
        await Assert.ThrowsAsync<DbUpdateConcurrencyException>(() => store.ExecuteAsync("red", Guid.NewGuid(), async losing =>
        {
            await using var stale = new Orders(losing.Connection);
            await losing.EnlistAsync(stale);
            var old = await stale.Set<Entry>().SingleAsync();
            await Assert.That(old.Version).IsGreaterThan(0u);
            await store.ExecuteAsync("red", Guid.NewGuid(), async winning =>
            {
                await using var current = new Orders(winning.Connection);
                await winning.EnlistAsync(current);
                var entry = await current.Set<Entry>().SingleAsync();
                await Assert.That(entry.Version).IsEqualTo(old.Version);
                entry.Value = 2;
                await current.SaveChangesAsync();
                await winning.PublishAsync(current, new ProducerEvent("updated", "orders", "test", "winner"));
            });
            old.Value = 3;
            await losing.PublishAsync(stale, new ProducerEvent("updated", "orders", "test", "loser"));
            await stale.SaveChangesAsync();
        }));
        await Assert.That(await CountsAsync(source)).IsEqualTo("1/1/1");
        await using var verify = source.CreateCommand("SELECT concat(value, '/', payload) FROM entries CROSS JOIN bifrost_producer.delivery");
        await Assert.That((string)((await verify.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo("2/winner");
    }

    [Test]
    [Property("Consumer", "430")]
    public async Task GeneratedKeyReachesHandler()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        await Assert.ThrowsAsync<DbUpdateException>(() => store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            await using var orders = new Orders(session.Connection);
            await session.EnlistAsync(orders);
            orders.Add(new Entry { Value = -1 });
            await orders.SaveChangesAsync();
            await session.PublishAsync(orders, new ProducerEvent("order-created", "orders", "order", "invalid"));
        }));
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");
        await store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            await AddRecordAsync(session);
            await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");
        });
        await using var read = source.CreateCommand("SELECT payload FROM bifrost_producer.delivery");
        var key = int.Parse((string)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")), System.Globalization.CultureInfo.InvariantCulture);
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source);
        var connection = connectionScope.Connection;
        await using var handler = new Orders(connection);
        var entry = await handler.Set<Entry>().SingleAsync(item => item.Id == key);
        await Assert.That(entry.Id).IsGreaterThan(0);
        await Assert.That(entry.Value).IsEqualTo(1);
    }

    [Test]
    [Property("Consumer", "439")]
    public async Task OutboxOwnerIsExplicit()
    {
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(database.ConnectionString);
        var store = await CreateStoreAsync(source);
        await ValidateOwnersAsync(source);
        await Assert.ThrowsAsync<InvalidOperationException>(() => store.ExecuteAsync("red", Guid.NewGuid(), async session =>
        {
            await using var wrong = new Module(session.Connection);
            await session.EnlistAsync(wrong);
            await wrong.SaveChangesAsync();
            await session.PublishAsync(wrong, new ProducerEvent("updated", "orders", "test", "wrong"));
        }));
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");
        await store.ExecuteAsync("red", Guid.NewGuid(), AddRecordAsync);
        await Assert.That(await CountsAsync(source)).IsEqualTo("1/1/1");
    }
}
