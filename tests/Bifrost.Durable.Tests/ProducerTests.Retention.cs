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
    // Interrupt a publisher at the broker ACK. While its connection is down,
    // run independent writers and competing scans over the same outbox.
    [Test]
    [Property("Consumer", "441")]
    [RequiresBroker]
    public async Task ConcurrentScansPreserveOutboxWrites()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        var queue = "scans-" + Guid.NewGuid().ToString("N");
        await using var connection = await BrokerAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        using var host = await StartSenderAsync(queue);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue]);
        var worker = new DeliveryWorker(source, "blue", sender, 5, TimeSpan.Zero, TimeSpan.FromSeconds(30));
        var other = new ProducerStore("blue", source, typeof(Orders));
        await worker.InstallAsync(token);
        try
        {
            await RecoverDeliveryAsync(db.ConnectionString, source,
                route => EnqueueAsync(store, "red", route, "held", "first"), RaceAsync,
                (_, _) => Task.CompletedTask, token);
            await Assert.That(await CountsAsync(source)).IsEqualTo("0/49/1");
        }
        finally
        {
            await channel.QueueDeleteAsync(queue);
            await host.StopAsync(token);
        }

        async Task RaceAsync()
        {
            var writers = Task.WhenAll(Enumerable.Range(0, 64).Select(WriteAsync));
            var scans = Task.WhenAll(Enumerable.Range(0, 4).Select(_ => ScanAsync()));
            await Task.WhenAll(writers, scans);
            var expected = (await writers).OfType<Guid>().ToHashSet();
            await Assert.That(expected.Count).IsEqualTo(48);
            await Assert.That(await channel.MessageCountAsync(queue, token)).IsEqualTo(48u);
            while (await channel.BasicGetAsync(queue, false, token) is { } message)
            {
                var delivery = JsonSerializer.Deserialize<ProducerDelivery>(message.Body.Span)!;
                await Assert.That(expected.Remove(delivery.DeliveryId)).IsTrue();
                await channel.BasicAckAsync(message.DeliveryTag, false, token);
            }

            await Assert.That(expected.Count).IsEqualTo(0);
            await Assert.That(await worker.PruneDeliveredAsync(TimeSpan.Zero, 48, token)).IsEqualTo(48);
            await Assert.That(await StatesAsync(source)).IsEqualTo("inflight");

            async Task ScanAsync()
            {
                while (!writers.IsCompleted || await worker.DispatchOneAsync(token))
                {
                    await worker.DispatchOneAsync(token);
                }
            }
        }

        async Task<Guid?> WriteAsync(int index)
        {
            Guid id = default;
            try
            {
                await other.ExecuteAsync("blue", Guid.NewGuid(), async session =>
                {
                    await using var orders = new Orders(session.Connection);
                    await session.EnlistAsync(orders, token);
                    id = await session.PublishAsync(orders, new ProducerEvent(queue, $"key-{index % 7}", "test", $"event-{index}"), token);
                    if (index % 4 == 0) throw new FixtureFailure();
                }, token);
                return id;
            }
            catch (FixtureFailure)
            {
                return null;
            }
        }
    }

    [Test]
    [Property("Consumer", "442")]
    [RequiresBroker]
    public async Task MaintenancePreservesPublishedMessages()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(90));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        var queue = "maintenance-" + Guid.NewGuid().ToString("N");
        using var host = await StartSenderAsync(queue);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue]);
        var worker = new DeliveryWorker(source, "red", sender, 3, TimeSpan.Zero, TimeSpan.FromSeconds(30));
        await worker.InstallAsync(token);
        var effects = 0;
        await RecoverDeliveryAsync(db.ConnectionString, source,
            route => EnqueueAsync(store, "red", route, "held", "first"), MaintainAsync,
            (_, _) =>
            {
                effects++;
                return Task.CompletedTask;
            }, token, MaintainAsync);
        await Assert.That(effects).IsEqualTo(1);
        await Assert.That(await worker.PruneDeliveredAsync(TimeSpan.FromDays(1), 1, token)).IsEqualTo(0);
        await Assert.That(await worker.PruneDeliveredAsync(TimeSpan.Zero, 1, token)).IsEqualTo(1);
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/1/0");
        await using var receipts = source.CreateCommand("SELECT count(*) FROM bifrost_producer.inbox WHERE tenant = 'red'");
        await Assert.That((long)((await receipts.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(1L);
        await host.StopAsync(token);

        async Task MaintainAsync()
        {
            await using var vacuum = source.CreateCommand("VACUUM (ANALYZE) bifrost_producer.delivery");
            await Task.WhenAll(vacuum.ExecuteNonQueryAsync(token), worker.PruneDeliveredAsync(TimeSpan.Zero, 100, token));
            await Assert.That(await StatesAsync(source)).IsEqualTo("inflight");
        }
    }
}
