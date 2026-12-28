using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    /// <remarks>
    /// The stalled handshake has its own listener. The latency relay must accept each physical connection
    /// the driver opens and must never pick up a pending connection from the timeout probe.
    /// </remarks>
    [Test]
    [Property("Consumer", "124")]
    public async Task PoolTimeoutHasAttribution()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(45));
        var token = deadline.Token;
        await using var database = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var settings = new NpgsqlConnectionStringBuilder(database.ConnectionString) { MaxPoolSize = 2, Pooling = true };
        await using var setup = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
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
        using (var stalled = new TcpListener(IPAddress.Loopback, 0))
        {
            stalled.Start();
            var blockedSettings = new NpgsqlConnectionStringBuilder(settings.ConnectionString)
            {
                Host = IPAddress.Loopback.ToString(),
                Port = ((IPEndPoint)stalled.LocalEndpoint).Port,
                Timeout = 1,
            };
            await using var delayed = BifrostNpgsqlDataSourceDefaults.CreatePooled(blockedSettings.ConnectionString);
            using var gate = new ProducerAdmission(delayed, 1, 1);
            var connection = Store(delayed).ExecuteBoundedAsync(gate, "red", Guid.NewGuid(), _ => Task.CompletedTask, token);
            using var blocked = await stalled.AcceptTcpClientAsync(token);
            await Assert.ThrowsAsync<NpgsqlException>(async () => await connection.WaitAsync(token));
        }

        await Assert.That(events.Single(e => e.Status == ActivityStatusCode.Error).OperationName).IsEqualTo("producer.connect");
        events.Clear();
        foreach (var direct in new[] { true, false })
        {
            var options = new NpgsqlConnectionStringBuilder(settings.ConnectionString);
            await using var relay = direct ? null : new DatabaseRoundTrips(options, TimeSpan.FromMilliseconds(5));
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(options.ConnectionString);
            var store = Store(source);
            using var admission = new ProducerAdmission(source, 1, 1);
            var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var running = store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), async _ =>
            {
                ready.SetResult();
                await release.Task.WaitAsync(token);
            }, token);
            var started = await Task.WhenAny(ready.Task, running).WaitAsync(token);
            await started;
            await Assert.That(ready.Task.IsCompletedSuccessfully).IsTrue();
            try
            {
                await VerifyAcquisitionCancellationAsync(store, admission);
            }
            finally
            {
                release.SetResult();
                await running;
            }

            await Assert.That(events.Single(e => e.Status == ActivityStatusCode.Error).OperationName).IsEqualTo("producer.acquire");
            await Assert.That(events.Single(e => e.OperationName == "producer.commit").Duration).IsGreaterThan(TimeSpan.Zero);
            events.Clear();
            await Assert.ThrowsAsync<PostgresException>(() =>
                store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), TriggerStatementTimeoutAsync, token));
            var failure = events.Single(e => e.Status == ActivityStatusCode.Error);
            await Assert.That(failure.OperationName).IsEqualTo("producer.execute");
            await Assert.That(failure.GetTagItem("db.response.status_code")).IsEqualTo("57014");
            await Assert.That(events.SelectMany(e => e.TagObjects).All(pair =>
                pair.Key is "db.response.status_code" or "db.postgresql.backend_pid")).IsTrue();
            events.Clear();
            if (relay is not null)
            {
                await Assert.That(relay.Count).IsGreaterThan(0);
            }
        }

        async Task TriggerStatementTimeoutAsync(ProducerSession session)
        {
            await using var slow = session.Connection.CreateCommand();
            slow.CommandText = "SET LOCAL statement_timeout=100; SELECT pg_sleep(3), 'private-payload'";
            await slow.ExecuteNonQueryAsync(token);
        }

        static async ValueTask VerifyAcquisitionCancellationAsync(ProducerStore store, ProducerAdmission admission)
        {
            using var expired = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                store.ExecuteBoundedAsync(admission, "red", Guid.NewGuid(), _ => Task.CompletedTask, expired.Token));
        }
    }
}
