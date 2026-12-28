using System.Diagnostics;
using System.Text.Json;
using System.Threading.Channels;

using Bifrost.Durable.RabbitMQ;

using Bifrost.Postgres;
using Npgsql;
using RabbitMQ.Client;

namespace Bifrost.Durable.Tests;

[Bifrost.Conventions.LockWaitTimingControl]
public sealed partial class ProducerTests
{
    private static readonly TimeSpan StallWindow = TimeSpan.FromMilliseconds(400);

    [Test]
    [RequiresBroker]
    [Property("Consumer", "101")]
    public async Task SilentConsumerRaisesAlarm()
    {
        await WithQueueAsync(async (broker, source, queue, token) =>
        {
            int sessions = 0;
            int accepting = 1;
            var route = new DeliverySubscription(BrokerAddress, queue, new(source, "red", true), StallWindow)
            {
                OnSubscribed = async (channel, tag) =>
                {
                    if (Interlocked.Increment(ref sessions) > 2)
                    {
                        return;
                    }

                    await channel.BasicCancelAsync(tag, cancellationToken: token);
                    await Assert.That(channel.IsOpen).IsTrue();
                },
            };
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var run = route.RunAsync(WriteEffectAsync, () => Volatile.Read(ref accepting) == 1, stop.Token);
            var watch = new SubscriptionWatch(run, token);
            try
            {
                await watch.UntilAsync(() => route.Health.Ready);
                await Task.Delay(StallWindow * 2, token);
                await Assert.That(route.Health.Stalls).IsZero();
                Volatile.Write(ref accepting, 0);
                await watch.UntilAsync(() => route.Health.Paused);
                await SendAsync(broker, queue, token);
                await Task.Delay(StallWindow * 2, token);
                await Assert.That(route.Health.Stalls).IsZero();
                await Assert.That(await broker.MessageCountAsync(queue, token)).IsEqualTo(1u);
                await Assert.That(await broker.QueuePurgeAsync(queue, token)).IsEqualTo(1u);
                Volatile.Write(ref accepting, 1);
                await watch.UntilAsync(() => route.Health.Ready && route.Health.Generation == 2);
                await SendAsync(broker, queue, token);
                await watch.UntilAsync(() => route.Health.Ready && route.Health.Pending == 1);
                var started = Stopwatch.GetTimestamp();
                await watch.UntilAsync(() => route.Health.Stalls == 1);
                await Assert.That(Stopwatch.GetElapsedTime(started)).IsLessThan(StallWindow * 2);
                await watch.UntilAsync(() => route.Health.LastDelivery.HasValue);
                await Assert.That(route.Health.Generation).IsEqualTo(3L);
                await Assert.That(await EffectCountAsync(source, token)).IsEqualTo(1);
            }
            finally
            {
                await stop.CancelAsync();
                await run;
            }
        });
    }

    [Test]
    [RequiresBroker]
    [Property("Consumer", "121")]
    public async Task ReconnectRestoresSubscriptions()
    {
        await WithQueueAsync(async (broker, source, queue, token) =>
        {
            var connections = Channel.CreateUnbounded<IConnection>();
            var route = new DeliverySubscription(BrokerAddress, queue, new(source, "red", true), StallWindow)
            {
                OnConnected = connection => connections.Writer.TryWrite(connection),
            };
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var run = route.RunAsync(WriteEffectAsync, () => true, stop.Token);
            try
            {
                var watch = new SubscriptionWatch(run, token);
                await CheckReconnectsAsync(broker, source, queue, token, connections.Reader, route, watch);
            }
            finally
            {
                await stop.CancelAsync();
                await run;
            }
        });

        static async Task CheckReconnectsAsync(
            IChannel broker,
            NpgsqlDataSource source,
            string queue,
            CancellationToken token,
            ChannelReader<IConnection> connections,
            DeliverySubscription route,
            SubscriptionWatch watch)
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => route.RunAsync(WriteEffectAsync, () => true, token));
            for (int i = 1; i <= 3; i++)
            {
                var current = await connections.ReadAsync(token);
                await watch.UntilAsync(() => route.Health.Ready && route.Health.Generation == i);
                await current.AbortAsync();
                await SendAsync(broker, queue, token);
                await watch.UntilAsync(() => route.Health.Generation > i && route.Health.Ready);
                while (await EffectCountAsync(source, token) < i)
                {
                    await Task.Delay(20, token);
                }

                await Assert.That(await broker.ConsumerCountAsync(queue, token)).IsEqualTo(1u);
                await Assert.That(current.IsOpen).IsFalse();
            }

            await Assert.That(route.Health.Generation).IsEqualTo(4L);
            await Assert.That(await EffectCountAsync(source, token)).IsEqualTo(3);
        }
    }

    [Test]
    [RequiresBroker]
    [Property("Consumer", "108")]
    public async Task TransportHealthRecovers()
    {
        await WithQueueAsync(async (broker, source, queue, token) =>
        {
            var other = queue + "-maintenance";
            var a = new DeliverySubscription(BrokerAddress, queue, new(source, "red", true), StallWindow);
            var b = new DeliverySubscription(BrokerAddress, other, new(source, "red", true), StallWindow);
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            await broker.QueueDeclareAsync(other, true, false, false, cancellationToken: token);
            var left = a.RunAsync(WriteEffectAsync, () => true, stop.Token);
            var right = b.RunAsync(WriteEffectAsync, () => true, stop.Token);
            var first = new SubscriptionWatch(left, token);
            var second = new SubscriptionWatch(right, token);
            try
            {
                await second.UntilAsync(() => a.Health.Ready && b.Health.Ready);
                await broker.QueueDeleteAsync(other, cancellationToken: token);
                await second.UntilAsync(() => !b.Health.Ready && b.Health.Reconnects > 0);
                await SendAsync(broker, queue, token);
                await first.UntilAsync(() => a.Health.LastDelivery.HasValue);
                await broker.QueueDeclareAsync(other, true, false, false, cancellationToken: token);
                await SendAsync(broker, other, token);
                await second.UntilAsync(() => b.Health.LastDelivery.HasValue && b.Health.Ready);
                await Assert.That(a.Health.Generation).IsEqualTo(1L);
                await Assert.That(await EffectCountAsync(source, token)).IsEqualTo(2);
            }
            finally
            {
                await stop.CancelAsync();
                await Task.WhenAll(left, right);
                await broker.QueueDeleteAsync(other);
            }
        });
    }

    [Test]
    [RequiresBroker]
    [Property("Consumer", "106")]
    public async Task RabbitWorkerResumesDelivery()
    {
        const string variable = "BIFROST_RECEIVER_QUEUE";
        const string database = "BIFROST_RECEIVER_DB";
        if (Environment.GetEnvironmentVariable(variable) is { } childQueue)
        {
            await using var db = BifrostNpgsqlDataSourceDefaults.CreatePooled(Environment.GetEnvironmentVariable(database) ?? throw new InvalidOperationException("Expected non-null value."));
            var child = new DeliverySubscription(BrokerAddress, childQueue, new(db, "red", true), StallWindow)
            {
                BeforeAck = _ => Task.Delay(TimeSpan.FromMinutes(1)),
            };
            using var lifetime = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            await child.RunAsync(WriteEffectAsync, () => true, lifetime.Token);
            return;
        }

        await WithQueueAsync(async (broker, source, queue, token) =>
        {
            var start = new ProcessStartInfo("dotnet")
            {
                UseShellExecute = false,
                ArgumentList =
                {
                    typeof(ProducerTests).Assembly.Location, "--treenode-filter",
                    "/*/*/ProducerTests/" + nameof(RabbitWorkerResumesDelivery),
                },
                Environment = { [variable] = queue, [database] = source.ConnectionString },
            };
            using var process = Bifrost.Tests.Shared.AsyncResourceStack.StartTrackedProcess(start) ?? throw new InvalidOperationException("Expected non-null value.");
            try
            {
                var first = await SendAsync(broker, queue, token);
                await WaitForAsync(process, async () => await EffectCountAsync(source, token) == 1, token);
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(token);
                while (await broker.MessageCountAsync(queue, token) != 1) await Task.Delay(20, token);
                var second = await SendAsync(broker, queue, token);
                await VerifyRedeliveryAsync(source, queue, token, first, second);
                await Assert.That(await broker.MessageCountAsync(queue, token)).IsZero();
            }
            finally
            {
                if (!process.HasExited) process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync();
            }
        });

        static async Task VerifyRedeliveryAsync(NpgsqlDataSource source, string queue, CancellationToken token, Guid first, Guid second)
        {
            var observed = Channel.CreateUnbounded<Guid>();
            var peer = new DeliverySubscription(BrokerAddress, queue, new(source, "red", true), StallWindow)
            {
                BeforeAck = item => observed.Writer.WriteAsync(item.DeliveryId, token).AsTask(),
            };
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var run = peer.RunAsync(WriteEffectAsync, () => true, stop.Token);
            try
            {
                var keys = new[] { await observed.Reader.ReadAsync(token), await observed.Reader.ReadAsync(token) };
                await Assert.That(keys).IsEquivalentTo([first, second]);
                var watch = new SubscriptionWatch(run, token);
                await watch.UntilAsync(() => !peer.Health.Processing);
                await Assert.That(await EffectCountAsync(source, token)).IsEqualTo(2);
            }
            finally
            {
                await stop.CancelAsync();
                await run;
            }
        }
    }

    private static async Task WithQueueAsync(Func<IChannel, NpgsqlDataSource, string, CancellationToken, Task> test)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = timeout.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            PersistSecurityInfo = true,
            Pooling = true,
        }.ConnectionString);
        await new DeliveryReceiver(source, "red", true).InstallAsync(token);
        await using var create = source.CreateCommand("CREATE TABLE effects(id uuid PRIMARY KEY)");
        await create.ExecuteNonQueryAsync(token);
        var queue = "subscription-" + Guid.NewGuid().ToString("N");
        await using var connection = await BrokerAsync();
        await using var channel = await connection.CreateChannelAsync(cancellationToken: token);
        await channel.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        try
        {
            await test(channel, source, queue, token);
        }
        finally
        {
            await channel.QueueDeleteAsync(queue);
        }
    }

    private static async Task<Guid> SendAsync(IChannel broker, string queue, CancellationToken token)
    {
        var delivery = new ProducerDelivery(Guid.NewGuid(), Guid.NewGuid(), "red", "key", queue, "api", "value", null, null);
        await broker.BasicPublishAsync(string.Empty, queue, JsonSerializer.SerializeToUtf8Bytes(delivery), token);
        return delivery.DeliveryId;
    }

    private static async Task WriteEffectAsync(ProducerDelivery item, NpgsqlTransaction tx, CancellationToken token)
    {
        await using var write = new NpgsqlCommand("INSERT INTO effects VALUES ($1)", tx.Connection, tx);
        PgParamBuilder.For(write.Parameters).Uuid(item.DeliveryId);
        await write.ExecuteNonQueryAsync(token);
    }

    private static async Task<int> EffectCountAsync(NpgsqlDataSource source, CancellationToken token)
    {
        await using var count = source.CreateCommand("SELECT count(*)::int FROM effects");
        return (int)((await count.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."));
    }

    /// <summary>Observe a running subscription while waiting for its health to change. The test joins it at shutdown.</summary>
    private readonly struct SubscriptionWatch(Task run, CancellationToken token)
    {
        public async Task UntilAsync(Func<bool> complete)
        {
            while (!complete())
            {
                if (run.IsCompleted)
                {
                    throw new InvalidOperationException("Subscription stopped early.", run.Exception);
                }

                await Task.Delay(10, token);
            }
        }
    }
}
