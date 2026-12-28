using System.Collections.Concurrent;
using System.Globalization;
using Bifrost.Durable.EntityFrameworkCore;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class ProducerTests
{
    [Test]
    [Property("Consumer", "125")]
    public async Task ConcurrentCreationRespectsPool() => await ExercisePoolAsync([400], 16);

    [Test]
    [Property("Consumer", "126")]
    public async Task EnqueuesNeverShareBusyConnection() => await ExercisePoolAsync([10000], 10000);

    [Test]
    [Property("Consumer", "131")]
    public async Task PoolScalesPastHundredTasks() => await ExercisePoolAsync([100, 1000, 10000], 96);

    private static async Task ExercisePoolAsync(int[] levels, int queueLimit)
    {
        using var budget = new CancellationTokenSource(TimeSpan.FromMinutes(4));
        var token = budget.Token;
        await using var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(token);
        var settings = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            ApplicationName = "admission-probe",
            Pooling = true,
            MaxPoolSize = 6,
            ConnectionIdleLifetime = 1,
            ConnectionPruningInterval = 1,
        };
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        var store = await CreateStoreAsync(source);
        using var admission = new ProducerAdmission(source, reservedConnections: 2, queueLimit);
        admission.ValidateDeployment(3, 2, 20);
        await Assert.ThrowsAsync<InvalidOperationException>(() => Task.Run(() => admission.ValidateDeployment(4, 2, 20), token));
        await using var observerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, token);
        var observer = observerScope.Connection;
        await using var count = new NpgsqlCommand("""
            SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='admission-probe'
            """, observer);
        var baseline = (long)((await count.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."));
        var accepted = new HashSet<Guid>();
        foreach (var size in levels)
        {
            await ExerciseLoadAsync(size);
        }

        async Task ExerciseLoadAsync(int size)
        {
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var full = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var active = new ConcurrentDictionary<int, Guid>();
            var submissions = Enumerable.Range(0, size).Select(_ => SubmitAsync(Guid.NewGuid())).ToArray();
            await full.Task.WaitAsync(token);
            await using (var renewalScope = await WorkflowConnectionScope.OpenAsync(source, token))
            await using (var recoveryScope = await WorkflowConnectionScope.OpenAsync(source, token))
            {
                await Assert.That((long)((await count.ExecuteScalarAsync(token)) ?? throw new InvalidOperationException("Expected non-null value."))).IsEqualTo(6L);
                await Assert.That(active.Count).IsEqualTo(4);
            }

            release.SetResult();
            var results = await Task.WhenAll(submissions);
            var expected = Math.Min(size, 4 + queueLimit);
            await Assert.That(results.Count(r => r.Result == ProducerAdmissionResult.Committed)).IsEqualTo(expected);
            await Assert.That(results.Count(r => r.Result == ProducerAdmissionResult.Overloaded)).IsEqualTo(size - expected);
            accepted.UnionWith(results.Where(r => r.Result == ProducerAdmissionResult.Committed).Select(r => r.Id));
            await Assert.That(active.IsEmpty).IsTrue();
            await using var census = new NpgsqlCommand("""
                SELECT command_id FROM bifrost_producer.delivery JOIN bifrost_producer.command USING(tenant,command_id)
                """, observer);
            await using (var reader = await census.ExecuteReaderAsync(token))
            {
                await VerifyReceiptsAsync(token, accepted, reader);
            }

            await Assert.That(await store.ExecuteBoundedAsync(admission, "red", accepted.First(),
                _ => throw new InvalidOperationException("Replayed a committed command."), token)).IsEqualTo(ProducerAdmissionResult.Duplicate);
            while ((long)TestValue.Required(await count.ExecuteScalarAsync(token)) > baseline) await Task.Delay(100, token);

            async Task<(Guid Id, ProducerAdmissionResult Result)> SubmitAsync(Guid id)
            {
                var result = await store.ExecuteBoundedAsync(admission, "red", id, async session =>
                {
                    var pid = session.Connection.ProcessID;
                    if (!active.TryAdd(pid, id)) throw new InvalidOperationException("Shared an active PostgreSQL connection.");
                    try
                    {
                        if (active.Count == 4) full.TrySetResult();
                        await release.Task.WaitAsync(token);
                        await using var orders = new Orders(session.Connection);
                        await session.EnlistAsync(orders, token);
                        await session.PublishAsync(orders, new ProducerEvent("jobs", id.ToString("D", CultureInfo.InvariantCulture), "probe", "{}"), token);
                    }
                    finally
                    {
                        active.TryRemove(pid, out _);
                    }
                }, token);
                return (id, result);
            }
        }

        static async ValueTask VerifyReceiptsAsync(CancellationToken token, HashSet<Guid> accepted, NpgsqlDataReader reader)
        {
            var seen = new HashSet<Guid>();
            while (await reader.ReadAsync(token))
            {
                if (!seen.Add(reader.GetGuid(0))) throw new InvalidOperationException("Duplicate durable receipt.");
            }

            await Assert.That(seen.SetEquals(accepted)).IsTrue();
        }
    }
}
