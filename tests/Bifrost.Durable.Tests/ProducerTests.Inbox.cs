using System.Text.Json;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using RabbitMQ.Client;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "437")]
    [RequiresBroker]
    public async Task OutboxWorksWithoutInbox()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        var queue = "inbox-" + Guid.NewGuid().ToString("N");
        await using var connection = await BrokerAsync();
        await using var receiver = await connection.CreateChannelAsync();
        await receiver.QueueDeclareAsync(queue, true, false, false);
        using var host = await StartSenderAsync(queue);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue]);
        var worker = new DeliveryWorker(source, "red", sender, 3, TimeSpan.Zero, TimeSpan.FromSeconds(30));
        await worker.InstallAsync();
        foreach (var deduplicate in new[] { false, true })
        {
            await Assert.ThrowsAsync<FixtureFailure>(() => store.ExecuteAsync("red", Guid.NewGuid(), PublishAndFailAsync));
            await Assert.That(await worker.DispatchOneAsync()).IsFalse();
            var id = await EnqueueAsync(store, "red", queue, "order", "committed");
            await Assert.That(await worker.DispatchOneAsync()).IsTrue();
            var received = await receiver.BasicGetAsync(queue, false);
            var delivery = JsonSerializer.Deserialize<ProducerDelivery>((received ?? throw new InvalidOperationException("Expected non-null value.")).Body.Span) ?? throw new InvalidOperationException("Expected non-null value.");
            await Assert.That(delivery.DeliveryId).IsEqualTo(id);
            await Assert.That(delivery.Payload).IsEqualTo("committed");
            var inbox = new DeliveryReceiver(source, "red", deduplicate);
            await Assert.That(await inbox.ApplyAsync(delivery, ApplyEffectAsync)).IsTrue();
            await Assert.That(await inbox.ApplyAsync(delivery, ApplyEffectAsync)).IsEqualTo(!deduplicate);
            await receiver.BasicAckAsync(received.DeliveryTag, false);
            await using var count = source.CreateCommand("SELECT count(*) FROM bifrost_producer.inbox");
            await Assert.That((long)((await count.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(deduplicate ? 1L : 0L);
        }

        await Assert.That(await CountsAsync(source)).IsEqualTo("3/2/2");
        await receiver.QueueDeleteAsync(queue);

        async Task PublishAndFailAsync(ProducerSession session)
        {
            await using var orders = new Orders(session.Connection);
            await session.EnlistAsync(orders);
            await session.PublishAsync(orders, new(queue, "order", "test", "rolled back"));
            throw new FixtureFailure();
        }

        await host.StopAsync();
    }

    private static async Task ApplyEffectAsync(NpgsqlTransaction transaction)
    {
        await using var command = new NpgsqlCommand("INSERT INTO entries(value) VALUES(1)", transaction.Connection, transaction);
        await command.ExecuteNonQueryAsync();
    }
}
