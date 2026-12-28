using System.Diagnostics;
using System.Text.Json;

using Bifrost.Durable.RabbitMQ;
using RabbitMQ.Client;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    // Keep publication separate from management queries on the AMQP channel.
    [Test]
    [RequiresBroker]
    [Property("Consumer", "115")]
    public async Task BacklogRecoversWithinBudget()
    {
        await WithQueueAsync(async (broker, source, queue, token) =>
        {
            var route = new DeliverySubscription(BrokerAddress, queue, new(source, "red", true), StallWindow);
            using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
            int accepting = 1;
            var clock = Stopwatch.StartNew();
            var received = new System.Collections.Concurrent.ConcurrentDictionary<Guid, TimeSpan>();
            var produced = new List<Guid>();
            var run = route.RunAsync(async (delivery, tx, ct) =>
            {
                await Task.Delay(TimeSpan.FromMilliseconds(17), ct);
                await WriteEffectAsync(delivery, tx, ct);
            }, () => Volatile.Read(ref accepting) == 1, stop.Token);
            var watch = new SubscriptionWatch(run, token);
            try
            {
                await watch.UntilAsync(() => route.Health.Ready);
                await SendAsync(broker, queue, token);
                await watch.UntilAsync(() => route.Health.LastDelivery.HasValue);
                Volatile.Write(ref accepting, 0);
                await watch.UntilAsync(() => route.Health.Paused);
                await using var publisher = await BrokerAsync();
                await using var publishing = await publisher.CreateChannelAsync(cancellationToken: token);
                var paused = clock.Elapsed;
                var feed = ProduceAsync(publishing, paused);
                await Task.Delay(TimeSpan.FromSeconds(5), token);
                var backlog = await broker.MessageCountAsync(queue, token);
                await Assert.That(backlog).IsGreaterThanOrEqualTo(95u);
                var restored = clock.Elapsed;
                Volatile.Write(ref accepting, 1);
                var first = TimeSpan.Zero;
                while (true)
                {
                    await using var read = source.CreateCommand("SELECT id FROM effects");
                    await using var rows = await read.ExecuteReaderAsync(token);
                    await CollectEffectsAsync(token, clock, received, rows);
                    UpdateFirst(clock, received, restored, ref first);
                    if (feed.IsCompleted && received.Count == 201) break;
                    if (clock.Elapsed - restored > TimeSpan.FromSeconds(15)) throw new TimeoutException("Backlog remained after 15 seconds.");
                    await Task.Delay(40, token);
                }

                await feed;
                var elapsed = clock.Elapsed - restored;
                await Assert.That(first).IsLessThanOrEqualTo(TimeSpan.FromSeconds(5));
                await Assert.That(elapsed).IsLessThanOrEqualTo(TimeSpan.FromSeconds(15));
                await Assert.That(produced.Distinct().Count()).IsEqualTo(200);
                await Assert.That(produced.All(received.ContainsKey)).IsTrue();
                await Assert.That(await broker.MessageCountAsync(queue, token)).IsZero();
                if (Environment.GetEnvironmentVariable("BIFROST_EVIDENCE") is { } output)
                {
                    var record = new
                    {
                        id = "115", revision = Environment.GetEnvironmentVariable("BIFROST_REVISION"),
                        pausedMs = (restored - paused).TotalMilliseconds, backlog, resumeMs = first.TotalMilliseconds,
                        clearMs = elapsed.TotalMilliseconds, produced, received,
                    };
                    await File.WriteAllTextAsync(Path.Combine(output, "115.json"), JsonSerializer.Serialize(record), token);
                }
            }
            finally
            {
                await stop.CancelAsync();
                await run;
            }

            async Task ProduceAsync(IChannel publishing, TimeSpan paused)
            {
                for (int i = 0; i < 200; i++)
                {
                    var remaining = paused + TimeSpan.FromMilliseconds(50 * i) - clock.Elapsed;
                    if (remaining > TimeSpan.Zero) await Task.Delay(remaining, token);
                    produced.Add(await SendAsync(publishing, queue, token));
                }
            }
        });

        static void UpdateFirst(
            Stopwatch clock,
            System.Collections.Concurrent.ConcurrentDictionary<Guid, TimeSpan> received,
            TimeSpan restored,
            ref TimeSpan first)
        {
            if (first == TimeSpan.Zero && received.Count > 1) first = clock.Elapsed - restored;
        }

        static async ValueTask CollectEffectsAsync(
            CancellationToken token,
            Stopwatch clock,
            System.Collections.Concurrent.ConcurrentDictionary<Guid, TimeSpan> received,
            Npgsql.NpgsqlDataReader rows)
        {
            while (await rows.ReadAsync(token)) received.TryAdd(rows.GetGuid(0), clock.Elapsed);
        }
    }
}
