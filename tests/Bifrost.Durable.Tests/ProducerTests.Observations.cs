using System.Net;
using System.Security.Cryptography;
using Bifrost.Client;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Bifrost.Server;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using RabbitMQ.Client;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "309")]
    [RequiresBroker]
    public async Task DrainIsObservable()
    {
        await using var first = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var second = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var red = BifrostNpgsqlDataSourceDefaults.CreatePooled(first.ConnectionString);
        await using var blue = BifrostNpgsqlDataSourceDefaults.CreatePooled(second.ConnectionString);
        var writer = await CreateStoreAsync(red);
        await CreateStoreAsync(blue);
        var queue = "drain-" + Guid.NewGuid().ToString("N");
        var missing = queue + "-missing";
        await EnqueueAsync(writer, "red", queue, "one", "data");
        await EnqueueAsync(writer, "red", missing, "two", "poison");
        await EnqueueAsync(new ProducerStore("blue", blue, typeof(Orders)), "blue", queue, "other", "data");
        var store = new OperationsStore(red, "unused", RandomNumberGenerator.GetBytes(32),
            new Dictionary<string, NpgsqlDataSource> { ["red"] = red, ["blue"] = blue });
        await using var tenant = await WorkflowCoordinatorTests.OperationsHostAsync(store, "red");
        await using var fleet = await WorkflowCoordinatorTests.OperationsHostAsync(store, "red", fleet: true);
        using var local = new HttpClient { BaseAddress = new Uri(tenant.Urls.Single()) };
        using var global = new HttpClient { BaseAddress = new Uri(fleet.Urls.Single()) };
        var reader = new BifrostClient(local);
        var admin = new BifrostClient(global);
        var denied = await Assert.ThrowsAsync<HttpRequestException>(() => reader.ObserveAsync(new() { View = "Fleet" }));
        await Assert.That(denied!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        var peer = new OperationsStore(blue, "unused", RandomNumberGenerator.GetBytes(32),
            new Dictionary<string, NpgsqlDataSource> { ["red"] = red, ["blue"] = blue });
        await using var detail = await WorkflowCoordinatorTests.OperationsHostAsync(peer, "red", drillDown: true);
        using var replica = new HttpClient { BaseAddress = new Uri(detail.Urls.Single()) };
        var inspector = new BifrostClient(replica);
        var query = new Bifrost.Contracts.Generated.OperationsQueryV1 { View = "FleetTenant", Key = "blue" };
        var restricted = await Assert.ThrowsAsync<HttpRequestException>(() => admin.ObserveAsync(query));
        await Assert.That(restricted!.StatusCode).IsEqualTo(HttpStatusCode.Forbidden);
        await Assert.That((await inspector.ObserveAsync(query)).Pending).IsEqualTo(1);
        await Assert.That((await inspector.ObserveAsync(query with { Key = "missing" })).Status).IsEqualTo("Unknown");
        var backlog = await reader.ObserveAsync(new() { View = "Outbox" });
        await Assert.That(backlog.Pending).IsEqualTo(2);
        await using var oldest = red.CreateCommand("SELECT min(created_at) FROM bifrost_producer.delivery");
        await Assert.That(DateTimeOffset.Parse(backlog.OldestPendingAt ?? throw new InvalidOperationException("Expected non-null value."), System.Globalization.CultureInfo.InvariantCulture).UtcDateTime)
            .IsEqualTo((DateTime)((await oldest.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value.")));
        await Assert.That((await admin.ObserveAsync(new() { View = "Fleet" })).Pending).IsEqualTo(3);
        await using var connection = await BrokerAsync();
        await using var receiver = await connection.CreateChannelAsync();
        await receiver.QueueDeclareAsync(queue, true, false, false);
        using var host = await StartSenderAsync(queue, missing);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue, missing]);
        var a = new DeliveryWorker(red, "red", sender, 1, TimeSpan.Zero, TimeSpan.FromMinutes(1));
        var b = new DeliveryWorker(blue, "blue", sender, 1, TimeSpan.Zero, TimeSpan.FromMinutes(1));
        await using var barrierScope = await WorkflowConnectionScope.OpenAsync(red);
        var barrier = barrierScope.Connection;
        await using var gate = await barrier.BeginTransactionAsync();
        await using var install = red.CreateCommand("""
            CREATE FUNCTION wait_for_reader() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(581309); RETURN NEW; END $$;
            CREATE TRIGGER hold_settlement BEFORE UPDATE ON bifrost_producer.delivery FOR EACH ROW
                WHEN (NEW.state='delivered') EXECUTE FUNCTION wait_for_reader();
            """);
        await install.ExecuteNonQueryAsync();
        await using var hold = new NpgsqlCommand("SELECT pg_advisory_xact_lock(581309)", barrier, gate);
        await hold.ExecuteNonQueryAsync();
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var sending = a.DispatchOneAsync(timeout.Token);
        try
        {
            while (await receiver.MessageCountAsync(queue, timeout.Token) == 0) await Task.Delay(10, timeout.Token);
            var sendingNow = await reader.ObserveAsync(new() { View = "Outbox" });
            await Assert.That(sendingNow.Active).IsEqualTo(1);
            await Assert.That(sendingNow.Pending).IsEqualTo(1);
        }
        finally
        {
            await FencedCommit.CommitOnceAsync(gate);
            await sending;
        }

        await a.DispatchOneAsync();
        await b.DispatchOneAsync();
        await Assert.That((await inspector.ObserveAsync(query)).Drained).IsEqualTo(1);
        await Assert.That((await inspector.ObserveAsync(query with { Key = "red" })).Quarantined).IsEqualTo(1);
        var drained = await admin.ObserveAsync(new() { View = "Fleet" });
        await Assert.That(drained.Pending).IsEqualTo(0);
        await Assert.That(drained.Active).IsEqualTo(0);
        await Assert.That(drained.Quarantined).IsEqualTo(1);
        await Assert.That(drained.Drained).IsEqualTo(2);
        await Assert.That(drained.OldestPendingAt).IsNull();
        await Assert.That(await StatesAsync(red)).IsEqualTo("delivered,quarantined");
        await Assert.That(await StatesAsync(blue)).IsEqualTo("delivered");
        await receiver.QueueDeleteAsync(queue);
        await host.StopAsync();
    }
}
