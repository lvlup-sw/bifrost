using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "98")]
    public async Task CheckpointReconnects()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            Pooling = true, MaxPoolSize = 2,
        }.ConnectionString);
        var receiver = new DeliveryReceiver(source, "red", true);
        await receiver.InstallAsync(token);
        await using var create = source.CreateCommand("CREATE TABLE applied(step bigint PRIMARY KEY)");
        await create.ExecuteNonQueryAsync(token);
        var deliveries = Enumerable.Range(1, 3).Select(step => new ProducerDelivery(
            Guid.NewGuid(), Guid.NewGuid(), "red", "order", "queue", "api", "data", null, null)
            { PartitionSequence = step }).ToArray();
        await Assert.That(await SaveAsync(deliveries[0])).IsTrue();
        await Assert.ThrowsAsync<NpgsqlException>(() => SaveAsync(deliveries[1], interrupt: true));
        await using var read = source.CreateCommand("SELECT position FROM bifrost_producer.receiver_checkpoint WHERE tenant='red' AND ordering_key='order'");
        await Assert.That(await read.ExecuteScalarAsync(token)).IsEqualTo(1L);
        await Assert.ThrowsAsync<DeliveryGapException>(() => SaveAsync(deliveries[2]));
        var attempts = await Task.WhenAll(SaveAsync(deliveries[1]), SaveAsync(deliveries[1]));
        await Assert.That(attempts.Count(x => x)).IsEqualTo(1);
        await Assert.That(await SaveAsync(deliveries[2])).IsTrue();
        await Assert.That(await read.ExecuteScalarAsync(token)).IsEqualTo(3L);
        await using var check = source.CreateCommand("SELECT array_agg(step ORDER BY step) FROM applied");
        await Assert.That((long[])((await check.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEquivalentTo([1L, 2L, 3L]);

        Task<bool> SaveAsync(ProducerDelivery delivery, bool interrupt = false) =>
            receiver.ApplyAsync(delivery, async tx =>
            {
                await using var insert = new NpgsqlCommand("INSERT INTO applied VALUES ($1)", tx.Connection, tx);
                PgParamBuilder.For(insert.Parameters).BigInt(TestValue.Required(delivery.PartitionSequence));
                await insert.ExecuteNonQueryAsync(token);
                if (!interrupt) return;
                await using var kill = source.CreateCommand("SELECT pg_terminate_backend($1, 5000)");
                PgParamBuilder.For(kill.Parameters).Int(tx.Connection!.ProcessID);
                await Assert.That(await kill.ExecuteScalarAsync(token) is true).IsTrue();
            }, token);
    }
}
