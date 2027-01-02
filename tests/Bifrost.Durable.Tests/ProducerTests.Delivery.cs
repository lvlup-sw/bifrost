using System.Security.Claims;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Durable.RabbitMQ;
using Bifrost.Postgres;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Npgsql;
using RabbitMQ.Client;
using Wolverine;
using Wolverine.Runtime;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "182")]
    [RequiresBroker]
    public async Task PoisonDeliveryIsIsolated()
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        var queue = "orders-" + Guid.NewGuid().ToString("N");
        var missing = queue + "-absent";
        await using var connection = await BrokerAsync();
        await using var receiver = await connection.CreateChannelAsync();
        await receiver.QueueDeclareAsync(queue, true, false, false);
        using var host = await StartSenderAsync(queue, missing);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue, missing]);
        var worker = new DeliveryWorker(source, "red", sender, 2, TimeSpan.Zero, TimeSpan.FromSeconds(30));
        await worker.InstallAsync();
        var poison = await EnqueueAsync(store, "red", missing, "same", "first");
        await EnqueueAsync(store, "red", queue, "same", "later");
        await EnqueueAsync(store, "red", queue, "other", "other");
        for (int step = 0; step < 4; step++)
        {
            await worker.DispatchOneAsync();
        }

        await Assert.That(await StatesAsync(source)).IsEqualTo("quarantined,pending,delivered");
        await Assert.That(await receiver.MessageCountAsync(queue)).IsEqualTo(1u);
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => worker.ReleaseAsync(new ClaimsPrincipal(), poison, "queue restored"));
        await receiver.QueueDeclareAsync(missing, true, false, false);
        var principal = new ClaimsPrincipal(new ClaimsIdentity([
            new Claim(ClaimTypes.NameIdentifier, "operator"), new Claim("tenant", "red"), new Claim("bifrost", "delivery.release")], "fixture"));
        await worker.ReleaseAsync(principal, poison, "queue restored");
        await worker.DispatchOneAsync();
        await worker.DispatchOneAsync();
        await Assert.That(await StatesAsync(source)).IsEqualTo("delivered,delivered,delivered");
        await Assert.That(await receiver.MessageCountAsync(queue)).IsEqualTo(2u);
        await Assert.That(await receiver.MessageCountAsync(missing)).IsEqualTo(1u);
        await using var audit = source.CreateCommand("SELECT actor || '/' || reason FROM bifrost_producer.release WHERE delivery_id = $1");
        PgParamBuilder.For(audit.Parameters).Uuid(poison);
        await Assert.That((string)((await audit.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo("operator/queue restored");
        await receiver.QueueDeleteAsync(queue);
        await receiver.QueueDeleteAsync(missing);
        await host.StopAsync();
    }

    [Test]
    [Property("Consumer", "438")]
    [RequiresBroker]
    public async Task WriterDoesNotDrain()
    {
        await using var first = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var second = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(default);
        await using var red = BifrostNpgsqlDataSourceDefaults.CreatePooled(first.ConnectionString);
        await using var blue = BifrostNpgsqlDataSourceDefaults.CreatePooled(second.ConnectionString);
        await CreateStoreAsync(red);
        await CreateStoreAsync(blue);
        var queue = "replicas-" + Guid.NewGuid().ToString("N");
        await using var connection = await BrokerAsync();
        await using var receiver = await connection.CreateChannelAsync();
        await receiver.QueueDeclareAsync(queue, true, false, false);
        await Task.WhenAll(new[] { "one", "two" }.Select(async replica =>
        {
            var builder = WebApplication.CreateBuilder();
            builder.WebHost.UseUrls("http://127.0.0.1:0");
            await using var api = builder.Build();
            api.MapPost("/orders", async () =>
            {
                await EnqueueAsync(Store(red), "red", queue, replica, "red");
                await EnqueueAsync(new ProducerStore("blue", blue, typeof(Orders)), "blue", queue, replica, "blue");
            });
            await Bifrost.Tests.Shared.AsyncResourceStack.StartWebApplicationAsync(api);
            using var client = new HttpClient { BaseAddress = new Uri(api.Urls.Single()) };
            using var response = await client.PostAsync(new Uri("/orders", UriKind.Relative), null);
            response.EnsureSuccessStatusCode();
            await Bifrost.Tests.Shared.AsyncResourceStack.StopWebApplicationAsync(api);
        }));
        await Assert.That(await AttemptsAsync(red)).IsEqualTo(0L);
        await Assert.That(await AttemptsAsync(blue)).IsEqualTo(0L);
        await Assert.That(await receiver.MessageCountAsync(queue)).IsEqualTo(0u);
        using var host = await StartSenderAsync(queue);
        await using var sender = new ConfirmedPublisher(host.Services.GetRequiredService<IWolverineRuntime>(), [queue]);
        var worker = new DeliveryWorker(red, "red", sender, 3, TimeSpan.Zero, TimeSpan.FromSeconds(30));
        await worker.InstallAsync();
        await Task.WhenAll(worker.DispatchOneAsync(), worker.DispatchOneAsync());
        await Assert.That(await StatesAsync(red)).IsEqualTo("delivered,delivered");
        await Assert.That(await StatesAsync(blue)).IsEqualTo("pending,pending");
        await Assert.That(await AttemptsAsync(blue)).IsEqualTo(0L);
        await Assert.That(await receiver.MessageCountAsync(queue)).IsEqualTo(2u);
        await receiver.QueueDeleteAsync(queue);
        await host.StopAsync();
    }

    private static async Task<Guid> EnqueueAsync(ProducerStore store, string tenant, string queue, string key, string payload)
    {
        Guid delivery = default;
        await store.ExecuteAsync(tenant, Guid.NewGuid(), async session =>
        {
            await using var orders = new Orders(session.Connection);
            await session.EnlistAsync(orders);
            delivery = await session.PublishAsync(orders, new ProducerEvent(queue, key, "test", payload));
        });
        return delivery;
    }

    private static async Task<string> StatesAsync(NpgsqlDataSource source)
    {
        await using var read = source.CreateCommand("SELECT string_agg(state, ',' ORDER BY sequence) FROM bifrost_producer.delivery");
        return (string)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static async Task<long> AttemptsAsync(NpgsqlDataSource source)
    {
        await using var read = source.CreateCommand("SELECT sum(attempts) FROM bifrost_producer.delivery");
        return (long)((await read.ExecuteScalarAsync()) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    private static Uri BrokerAddress => new(Environment.GetEnvironmentVariable("BIFROST_RABBITMQ_TEST_URI") ?? throw new InvalidOperationException("Expected non-null value."));

    private static Task<IConnection> BrokerAsync() => new ConnectionFactory { Uri = BrokerAddress }.CreateConnectionAsync();

    private static async Task<IHost> StartSenderAsync(params string[] queues)
    {
        var host = Host.CreateDefaultBuilder().UseWolverine(options =>
        {
            options.Discovery.DisableConventionalDiscovery();
            options.UseProducerRabbitMq(BrokerAddress, queues);
        }).Build();
        await host.StartAsync();
        return host;
    }

    internal sealed class RequiresBrokerAttribute() : SkipAttribute("Set BIFROST_RABBITMQ_TEST_URI to a disposable RabbitMQ broker")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_RABBITMQ_TEST_URI")));
    }
}
