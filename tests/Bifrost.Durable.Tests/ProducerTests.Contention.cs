using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "433")]
    public async Task OrderedTransfersAvoidDeadlock()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        await using var seed = source.CreateCommand("INSERT INTO entries(value) VALUES (100), (100)");
        await seed.ExecuteNonQueryAsync();
        var calls = 0;
        Task<bool> TransferAsync(Guid id, int from, int to) =>
            store.ExecuteOrderedAsync("red", id, [$"account-{from}", $"account-{to}"], 1, async session =>
            {
                Interlocked.Increment(ref calls);
                await using var orders = new Orders(session.Connection);
                await session.EnlistAsync(orders);
                await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value=value-1 WHERE id={from}");
                await session.PublishAsync(orders, new("transfers", $"account-{from}", "transfer", "{}"));
                await Task.Delay(10);
                await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value=value+1 WHERE id={to}");
                await session.PublishAsync(orders, new("transfers", $"account-{to}", "transfer", "{}"));
            });
        var ids = Enumerable.Range(0, 12).Select(_ => Guid.NewGuid()).ToArray();
        await Task.WhenAll(ids.Select((id, i) => TransferAsync(id, 1 + (i % 2), 2 - (i % 2))));
        await Assert.That(await TransferAsync(ids[0], 1, 2)).IsFalse();
        await Assert.That(calls).IsEqualTo(12);
        await Assert.That(await CountsAsync(source)).IsEqualTo("2/12/24");
        await using var read = source.CreateCommand("SELECT bool_and(value = 100) FROM entries");
        await Assert.That((bool)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
    }

    [Test]
    [Property("Consumer", "433")]
    public async Task ContendedWritesReconcile()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        await using var seed = source.CreateCommand("INSERT INTO entries(value) VALUES (100), (100)");
        await seed.ExecuteNonQueryAsync();
        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var first = Guid.NewGuid();
        var second = Guid.NewGuid();
        Task<bool> TransferAsync(Guid id, int from, int to, int amount) =>
            store.ExecuteWithRetryAsync("red", id, 3, async session =>
            {
                await using var orders = new Orders(session.Connection);
                await session.EnlistAsync(orders);
                await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value = value - {amount} WHERE id = {from}");
                await session.PublishAsync(orders, new ProducerEvent("transfers", id.ToString("N"), "transfer", "{}"));
                if (Interlocked.Increment(ref calls) == 2)
                {
                    barrier.SetResult();
                }

                await barrier.Task.WaitAsync(TimeSpan.FromSeconds(15));
                await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value = value + {amount} WHERE id = {to}");
            });

        await Task.WhenAll(TransferAsync(first, 1, 2, 10), TransferAsync(second, 2, 1, 15));
        await Assert.That(calls).IsEqualTo(3);
        await Assert.That(await TransferAsync(first, 1, 2, 10)).IsFalse();
        await Assert.That(calls).IsEqualTo(3);
        await Assert.That(await CountsAsync(source)).IsEqualTo("2/2/2");
        await using var read = source.CreateCommand("SELECT string_agg(value::text, ',' ORDER BY id) FROM entries");
        await Assert.That((string)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo("105,95");

        var ambiguous = Guid.NewGuid();
        await Assert.ThrowsAsync<IOException>(() => store.ExecuteWithRetryAsync("red", ambiguous, 3, async session =>
        {
            await AddRecordAsync(session);
            session.OnCommitted(() => throw new IOException("Simulated lost acknowledgment"));
        }));
        await Assert.That(await store.ExecuteWithRetryAsync("red", ambiguous, 3, _ => throw new FixtureFailure())).IsFalse();
        await Assert.That(await CountsAsync(source)).IsEqualTo("3/3/3");
    }
}
