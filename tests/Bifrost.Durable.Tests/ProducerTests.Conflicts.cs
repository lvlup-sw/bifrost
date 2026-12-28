using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "134")]
    public async Task DeadlockReportIdentifiesParticipants()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        await using var observer = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        await using var seed = source.CreateCommand("INSERT INTO entries(value) VALUES(100),(100)");
        await seed.ExecuteNonQueryAsync(ct);
        using var parent = new Activity("detect-deadlock").Start();
        var attempts = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = src => src.Name == "Bifrost.Durable.Producer",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllData,
            ActivityStopped = span =>
            {
                if (span.TraceId == parent.TraceId && span.OperationName == "producer.attempt") attempts.Enqueue(span);
            },
        };
        ActivitySource.AddActivityListener(listener);
        var pids = new ConcurrentBag<int>();
        var barrier = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<bool> TransferAsync(int from, int to) => store.ExecuteWithRetryAsync("red", Guid.NewGuid(), 2, async session =>
        {
            await using var orders = new Orders(session.Connection);
            await session.EnlistAsync(orders, ct);
            await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value=value-1 WHERE id={from}", ct);
            await session.PublishAsync(orders, new("accounts", from.ToString(), "transfer", "private-payload"), ct);
            pids.Add(session.Connection.ProcessID);
            if (pids.Count >= 2) barrier.TrySetResult();
            await barrier.Task.WaitAsync(ct);
            await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value=value+1 WHERE id={to}", ct);
        }, ct);
        var writers = Task.WhenAll(TransferAsync(1, 2), TransferAsync(2, 1));
        await barrier.Task.WaitAsync(ct);
        IReadOnlyList<ProducerBlocker> graph = [];
        while (!writers.IsCompleted && graph.Count < 2)
        {
            graph = await ProducerStore.ObserveBlockersAsync(observer, pids.ToArray(), ct);
            if (graph.Count < 2) await Task.Delay(10, ct);
        }

        await writers;
        await Assert.That(graph.Count).IsEqualTo(2);
        await Assert.That(graph.All(e => e.ResourceClass == "transactionid" && e.WaitingPid != e.BlockingPid &&
            e.WaitingTransaction is not null && e.BlockingTransaction is not null &&
            graph.Any(r => r.WaitingTransaction == e.BlockingTransaction && r.BlockingTransaction == e.WaitingTransaction))).IsTrue();
        var retry = attempts.Single(a => a.GetTagItem("db.response.status_code") as string == "40P01");
        await Assert.That(retry.GetTagItem("db.outcome") as string).IsEqualTo("retry");
        await Assert.That(graph.Any(g => g.WaitingTransaction == (string?)retry.GetTagItem("db.postgresql.transaction"))).IsTrue();
        await Assert.That(attempts.Count(a => a.GetTagItem("db.outcome") as string == "committed")).IsEqualTo(2);
        await Assert.That(attempts.SelectMany(a => a.TagObjects).Any(t =>
            t.Value?.ToString() is string text && (text.Contains("UPDATE", StringComparison.Ordinal) ||
            text.Contains("private-payload", StringComparison.Ordinal)))).IsFalse();
        await Assert.That(await CountsAsync(source)).IsEqualTo("2/2/2");
    }

    [Test]
    [Property("Consumer", "136")]
    public async Task OnlySerializableProducerCommandsRetrySerializationFailures(CancellationToken ct)
    {
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        var commandId = Guid.NewGuid();
        int calls = 0;

        var failure = await Assert.ThrowsAsync<PostgresException>(() =>
            store.ExecuteWithRetryAsync("red", commandId, 2, WriteAsync, ct));
        await Assert.That(failure!.SqlState).IsEqualTo(PostgresErrorCodes.SerializationFailure);
        await Assert.That(calls).IsEqualTo(1);
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");

        calls = 0;
        var orderedFailure = await Assert.ThrowsAsync<PostgresException>(() =>
            store.ExecuteOrderedAsync("red", commandId, ["account"], 2, WriteAsync, ct));
        await Assert.That(orderedFailure!.SqlState).IsEqualTo(PostgresErrorCodes.SerializationFailure);
        await Assert.That(calls).IsEqualTo(1);
        await Assert.That(await CountsAsync(source)).IsEqualTo("0/0/0");

        calls = 0;
        await Assert.That(await store.ExecuteSerializableAsync("red", commandId, 2, WriteAsync, ct)).IsTrue();
        await Assert.That(calls).IsEqualTo(2);
        await Assert.That(await CountsAsync(source)).IsEqualTo("1/1/1");

        async Task WriteAsync(ProducerSession session)
        {
            await AddRecordAsync(session);
            if (++calls != 1) return;

            await using var conflict = new NpgsqlCommand(
                "DO $$ BEGIN RAISE EXCEPTION 'serialization conflict' USING ERRCODE = '40001'; END $$;",
                session.Connection);
            await conflict.ExecuteNonQueryAsync(ct);
        }
    }

    [Test]
    [Property("Consumer", "136")]
    public async Task OverdueScanRetriesSerialization()
    {
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var ct = deadline.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(db.ConnectionString);
        var store = await CreateStoreAsync(source);
        await using var seed = source.CreateCommand("""
            CREATE TABLE due(id int PRIMARY KEY, at timestamptz NOT NULL, started boolean NOT NULL DEFAULT false);
            INSERT INTO due(id,at) VALUES (1,now()-interval '1 day'),(2,now()-interval '1 day');
            INSERT INTO entries(value) VALUES (100);
            """);
        await seed.ExecuteNonQueryAsync(ct);
        foreach (int limit in new[] { 1, 2 })
        {
            await ProcessLimitAsync(ct, source, store, limit);
        }

        await Assert.That(await CountsAsync(source)).IsEqualTo("1/3/2");

        static async ValueTask ProcessLimitAsync(CancellationToken ct, NpgsqlDataSource source, ProducerStore store, int limit)
        {
            var scanId = Guid.NewGuid();
            int scans = 0;
            var read = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var race = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var scan = store.ExecuteSerializableAsync("red", scanId, limit, async s =>
            {
                ++scans;
                await using var orders = new Orders(s.Connection);
                await s.EnlistAsync(orders, ct);
                await using var due = new NpgsqlCommand("SELECT id FROM due WHERE id=$1 AND at<now() AND NOT started", s.Connection);
                PgParamBuilder.For(due.Parameters).Int(limit);
                if (await due.ExecuteScalarAsync(ct) is null) return;
                await orders.Database.ExecuteSqlAsync($"UPDATE entries SET value=value-1", ct);
                await s.PublishAsync(orders, new("jobs", "scan", "charge", "{}"), ct);
                read.SetResult();
                await race.Task.WaitAsync(ct);
                await orders.Database.ExecuteSqlAsync($"UPDATE due SET started=true WHERE id={limit}", ct);
            }, ct);
            await read.Task.WaitAsync(ct);
            await store.ExecuteAsync("red", Guid.NewGuid(), async s =>
            {
                await using var orders = new Orders(s.Connection);
                await s.EnlistAsync(orders, ct);
                await orders.Database.ExecuteSqlAsync($"UPDATE due SET started=true WHERE id={limit}", ct);
                await s.PublishAsync(orders, new("jobs", "start", "charge", "{}"), ct);
            }, ct);
            race.SetResult();
            if (limit == 1)
            {
                var failure = await Assert.ThrowsAsync<PostgresException>(() => scan.WaitAsync(ct));
                await Assert.That(failure!.SqlState).IsEqualTo("40001");
            }
            else
            {
                await Assert.That(await scan).IsTrue();
                await Assert.That(await store.ExecuteSerializableAsync("red", scanId, limit, _ => throw new FixtureFailure(), ct)).IsFalse();
            }

            await Assert.That(scans).IsEqualTo(limit);
            await using var check = source.CreateCommand("""
                SELECT (SELECT count(*) FROM due WHERE started)=$1 AND (SELECT value FROM entries)=100 AND
                    (SELECT count(*) FROM bifrost_producer.delivery WHERE origin='charge')=$1
                """);
            PgParamBuilder.For(check.Parameters).BigInt((long)limit);
            await Assert.That((bool)((await check.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."))).IsTrue();
        }
    }
}
