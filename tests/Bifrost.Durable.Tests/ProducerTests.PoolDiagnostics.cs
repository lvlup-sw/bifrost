using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Bifrost.Durable.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "124")]
    public async Task PoolTimeoutHasAttribution()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = deadline.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var settings = new NpgsqlConnectionStringBuilder(database.ConnectionString) { MaxPoolSize = 2, Pooling = true };
        await using var setup = NpgsqlDataSource.Create(settings.ConnectionString);
        await CreateStoreAsync(setup);
        var events = new ConcurrentQueue<Activity>();
        using var parent = new Activity("admission-test").Start();
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == "Bifrost.Durable.Producer",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = activity =>
            {
                if (activity.TraceId == parent.TraceId) events.Enqueue(activity);
            },
        };
        ActivitySource.AddActivityListener(listener);
        using var proxy = new TcpListener(IPAddress.Loopback, 0);
        proxy.Start();
        var upstream = settings.Port;
        var host = settings.Host!;
        settings.Host = "127.0.0.1";
        settings.Port = ((IPEndPoint)proxy.LocalEndpoint).Port;
        settings.Timeout = 1;
        await using (var delayed = NpgsqlDataSource.Create(settings.ConnectionString))
        using (var gate = new ProducerAdmission(delayed, 1, 1))
        {
            var connection = Store(delayed).ExecuteBoundedAsync(gate, "red", Guid.NewGuid(), _ => Task.CompletedTask, token);
            using var blocked = await proxy.AcceptTcpClientAsync(token);
            await Assert.ThrowsAsync<NpgsqlException>(async () => await connection.WaitAsync(token));
        }

        await Assert.That(events.Single(e => e.Status == ActivityStatusCode.Error).OperationName).IsEqualTo("producer.connect");
        events.Clear();
        foreach (var direct in new[] { true, false })
        {
            using var relayStop = CancellationTokenSource.CreateLinkedTokenSource(token);
            var relay = direct ? Task.CompletedTask : RelayAsync(relayStop.Token);
            var options = new NpgsqlConnectionStringBuilder(settings.ConnectionString)
            {
                Host = direct ? host : settings.Host,
                Port = direct ? upstream : settings.Port,
                Timeout = 5,
            };
            await using var source = NpgsqlDataSource.Create(options.ConnectionString);
            var store = Store(source);
            using var admission = new ProducerAdmission(source, 1, 1);
            var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var running = store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), async _ =>
            {
                ready.SetResult();
                await release.Task.WaitAsync(token);
            }, token);
            await ready.Task.WaitAsync(token);
            using var expired = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), _ => Task.CompletedTask, expired.Token));
            release.SetResult();
            await running;
            await Assert.That(events.Single(e => e.Status == ActivityStatusCode.Error).OperationName).IsEqualTo("producer.acquire");
            await Assert.That(events.Single(e => e.OperationName == "producer.commit").Duration).IsGreaterThan(TimeSpan.Zero);
            events.Clear();
            await Assert.ThrowsAsync<PostgresException>(() =>
                store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), async session =>
                {
                    await using var slow = session.Connection.CreateCommand();
                    slow.CommandText = "SET LOCAL statement_timeout=100; SELECT pg_sleep(3), 'private-payload'";
                    await slow.ExecuteNonQueryAsync(token);
                }, token));
            var failure = events.Single(e => e.Status == ActivityStatusCode.Error);
            await Assert.That(failure.OperationName).IsEqualTo("producer.execute");
            await Assert.That(failure.GetTagItem("db.response.status_code")).IsEqualTo("57014");
            await Assert.That(events.SelectMany(e => e.TagObjects).All(pair =>
                pair.Key is "db.response.status_code" or "db.postgresql.backend_pid")).IsTrue();
            events.Clear();
            await relayStop.CancelAsync();
            await relay;
        }

        async Task RelayAsync(CancellationToken stop)
        {
            using var downstream = await proxy.AcceptTcpClientAsync(stop);
            using var server = new TcpClient();
            await server.ConnectAsync(host, upstream, stop);
            try
            {
                await Task.WhenAll(PumpAsync(server.GetStream(), downstream.GetStream()), PumpAsync(downstream.GetStream(), server.GetStream()));
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
            }

            async Task PumpAsync(NetworkStream input, NetworkStream output)
            {
                var buffer = new byte[8192];
                while (await input.ReadAsync(buffer, stop) is var n && n > 0)
                {
                    await Task.Delay(5, stop);
                    await output.WriteAsync(buffer.AsMemory(0, n), stop);
                }
            }
        }
    }
}
