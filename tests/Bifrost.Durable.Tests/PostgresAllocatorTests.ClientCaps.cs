using System.Collections.Concurrent;
using System.Diagnostics;

using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class PostgresAllocatorTests
{
    // Independent pools give each client an uncoordinated lane in the control.
    // Yield every eighth turn so a binding pool can rotate among waiting clients.
    [Test]
    [Category("Stress")]
    [RequiresP1Probe]
    [NotInParallel]
    [Property("Consumer", "417")]
    public async Task FourClientsMeasureCapCost()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        var ct = timeout.Token;
        await using var template = await StudyDatabaseAsync(ct);
        const int jobs = 720;
        var loose = await PairedStudy.RunAsync("four clients, cap 8", cap => MeasureAsync(cap ? 8 : null));
        var tight = await PairedStudy.RunAsync("four clients, cap 2", cap => MeasureAsync(cap ? 2 : null));
        await PairedStudy.SaveAsync("417", loose, tight);
        await PairedStudy.BoundAsync(loose, t => t.Seconds, 1 / .95);
        await PairedStudy.BoundAsync(loose, t => t.P95, 1.1);

        async Task<CapTrial> MeasureAsync(int? cap)
        {
            await using var db = await template.CloneAsync();
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(new NpgsqlConnectionStringBuilder(db.ConnectionString)
            {
                Pooling = true, MaxPoolSize = 8,
            }.ConnectionString);
            var limits = new AllocationLimits { FirstInFirstOut = true, Pool = cap ?? 1, PerTenant = cap ?? 1 };
            await using var setupScope = await WorkflowConnectionScope.OpenAsync(source, ct);
            var setup = setupScope.Connection;
            var clients = new List<NpgsqlConnection>();
            try
            {
                for (int i = 0; i < 4; i++) clients.Add(await source.OpenConnectionAsync(ct));
                await RunAsync("warm", 96);
                return await RunAsync("measured", jobs);
            }
            finally
            {
                foreach (var connection in clients) await connection.DisposeAsync();
            }

            async Task<CapTrial> RunAsync(string name, int count)
            {
                var work = new HashSet<Guid>();
                int lanes = cap.HasValue ? 1 : 4;
                for (int i = 0; i < lanes; ++i)
                    work.UnionWith(await this.SeedFifoRowsAsync(setup, name + i, count / lanes, _ => false, limits));
                var cost = await PairedStudy.SnapshotAsync(source, ct);
                var samples = new ConcurrentDictionary<Guid, double>();
                int active = 0, maximum = 0, completed = 0;
                var progress = new int[4];
                var sync = new object();
                var saturated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var start = Stopwatch.GetTimestamp();
                await Task.WhenAll(Enumerable.Range(0, 4).Select(async i =>
                {
                    var pool = name + (cap.HasValue ? 0 : i);
                    var connection = clients[i];
                    AllocatedWorkGrant? successor = null;
                    while (Volatile.Read(ref completed) < count && (cap.HasValue || progress[i] < count / 4))
                    {
                        var grant = successor;
                        successor = null;
                        if (grant is null)
                        {
                            var grants = await this.allocator.GrantBatchAsync(connection, pool, 1, limits, TimeSpan.FromMinutes(1), ct);
                            if (grants.Count == 0)
                            {
                                await Task.Delay(2, ct);
                                continue;
                            }

                            grant = grants.Single();
                        }

                        if (!samples.TryAdd(grant.InvocationId, Stopwatch.GetElapsedTime(start).TotalMilliseconds))
                            throw new InvalidOperationException("Duplicate grant.");
                        lock (sync)
                        {
                            maximum = Math.Max(maximum, ++active);
                            if (active == Math.Min(cap ?? 4, 4)) saturated.TrySetResult();
                        }

                        await saturated.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
                        await Task.Delay(25, ct);
                        lock (sync) --active;
                        var done = new AllocationCompletionItem(grant.Tenant, grant.WorkId, grant.Lease!.LeaseId, Success);
                        if ((progress[i] + 1) % 8 != 0)
                        {
                            var handoff = await this.allocator.HandoffBatchAsync(connection, [done], pool, 1, limits,
                                TimeSpan.FromMinutes(1), cancellationToken: ct);
                            if (handoff.Completed.Count != 1) throw new InvalidOperationException("Unsettled handoff.");
                            successor = handoff.Granted.SingleOrDefault();
                        }
                        else
                        {
                            var applied = await this.allocator.CompleteBatchAsync(connection, [done], ct);
                            if (applied.Count != 1) throw new InvalidOperationException("Unsettled work.");
                        }

                        ++progress[i];
                        Interlocked.Increment(ref completed);
                    }
                }));
                var seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
                var delta = (await PairedStudy.SnapshotAsync(source, ct)).Since(cost);
                await Assert.That(work.SetEquals(samples.Keys)).IsTrue();
                await Assert.That(maximum).IsEqualTo(Math.Min(cap ?? 4, 4));
                if (count == jobs) await Assert.That(progress.All(n => n > 0)).IsTrue();
                return new(cap, progress, maximum, seconds, count / seconds, samples.Values.Order().ToArray(), delta);
            }
        }
    }

    private static async Task<WorkflowTransactionTests.OwnedDatabase> StudyDatabaseAsync(CancellationToken ct)
    {
        var db = await WorkflowTransactionTests.OwnedDatabase.CreateAsync(ct);
        try
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(db.ConnectionString, ct);
            var connection = connectionScope.Connection;
            await using var tx = await connection.BeginTransactionAsync(ct);
            await new PostgresAllocator().InitializeAsync(tx, ct);
            await ExecuteAsync(connection, tx, "CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
            await FencedCommit.CommitOnceAsync(tx, ct);
            return db;
        }
        catch
        {
            await db.DisposeAsync();
            throw;
        }
    }

    private sealed record CapTrial(int? Cap, int[] Progress, int Maximum, double Seconds, double Throughput,
        double[] Latencies, PairedStudy.Counters Cost)
    {
        public double P50 => PairedStudy.Percentile(this.Latencies, .5);

        public double P95 => PairedStudy.Percentile(this.Latencies, .95);

        public double P99 => PairedStudy.Percentile(this.Latencies, .99);
    }
}
