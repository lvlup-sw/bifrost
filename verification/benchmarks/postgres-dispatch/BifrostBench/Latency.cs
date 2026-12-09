using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;

using PostgresDispatchBench;

namespace BifrostBench;

internal static partial class Program
{
    /// <summary>
    /// One paced-latency cell: the continuous <c>RunUntilCompletedAsync</c> loop a service runs, with jobs arriving at a
    /// fixed rate. Each arrival batch commits with a <c>pg_notify</c> wake in the same transaction, as admission does, so
    /// the dispatcher hears of new work the way it does in production.
    /// </summary>
    private static async Task RunLatencyCellAsync(string host, string monitorConn, string policy, int rate)
    {
        var plan = BenchLatency.Plan(rate);
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"swb_latency_{policy}_{rate}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            string benchConn = $"{host};Database={dbName};Application Name=bifrost-worker;Max Auto Prepare=64;Auto Prepare Min Usages=2";
            string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag}";
            await using var warmDataSource = NpgsqlDataSource.Create(benchConn);
            await using var producerSource = NpgsqlDataSource.Create(harnessConn);
            await SeedAndWarmAsync(warmDataSource, harnessConn, "hosted", policy, plan.TotalJobs, seedBench: false);
            await PrewarmConnectionsAsync(warmDataSource, connections: 3);

            var limits = BuildLimits("hosted", policy, plan.TotalJobs);
            var ids = new Guid[plan.TotalJobs];
            var index = new Dictionary<Guid, int>(plan.TotalJobs);
            for (int i = 0; i < ids.Length; i++)
            {
                ids[i] = Guid.NewGuid();
                index[ids[i]] = i;
            }

            long[] handlerNs = new long[plan.TotalJobs];
            var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
            await using var dispatcher = new PostgresWorkDispatcher(
                warmDataSource,
                "bench-pool",
                limits,
                (grant, _) =>
                {
                    if (index.TryGetValue(grant.InvocationId, out int i))
                    {
                        handlerNs[i] = BenchLatency.NowUnixNs();
                    }

                    return ValueTask.FromResult(success);
                },
                BuildOptions("hosted"));
            await dispatcher.WarmAsync();

            using var runCts = new CancellationTokenSource(TimeSpan.FromMinutes(10));
            Task<long> runTask = dispatcher.RunUntilCompletedAsync(HostedWarmupJobs + plan.TotalJobs, runCts.Token);
            int capacity = HostedWarmupJobs + plan.TotalJobs + 16;
            await SeedPoolAsync(harnessConn, new PostgresAllocator(), "bench-pool", limits, policy, HostedWarmupJobs, opPrefix: "warm-", pendingCapacity: capacity);
            while (dispatcher.CompletedCount < HostedWarmupJobs)
            {
                if (runTask.IsCompleted)
                {
                    await runTask;
                }

                await Task.Delay(5);
            }

            await Task.Delay(TimeSpan.FromMilliseconds(1200));
            await CheckpointAndResetCountersAsync(monitorConn);

            long startNs = await BenchLatency.RunProducerAsync(
                plan,
                (first, count) => EnqueueLatencyBatchAsync(producerSource, ids, first, count, policy, limits),
                runCts.Token);
            await runTask;

            long[] completeNs = await ReadCompletionTimesAsync(harnessConn, index, plan.TotalJobs);
            await BenchLatency.WriteAsync(BenchLatency.PathFor("Bifrost", $"Bifrost {policy}", rate), plan, startNs, handlerNs, completeNs);
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task EnqueueLatencyBatchAsync(
        NpgsqlDataSource source, Guid[] ids, int first, int count, string policy, AllocationLimits limits)
    {
        bool keyed = policy.StartsWith("Keyed", StringComparison.Ordinal);
        bool virtualRank = limits.VirtualPriority is not null;
        bool usePriority = !limits.FirstInFirstOut && !virtualRank;
        await using var conn = await source.OpenConnectionAsync();
        await using var tx = await conn.BeginTransactionAsync();
        string sql = CommentPrefix + """
            WITH gen AS MATERIALIZED (
                SELECT u.vid, u.idx FROM unnest($1::uuid[], $2::int[]) AS u(vid, idx)
            ), ins_intent AS (
                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
                SELECT 'tenant', g.vid, 'scope-bench-pool', 1, 'bench-pool', 'lat-' || g.idx::text, $3, '{}', $4,
                       CASE WHEN $5 THEN 'k' || (g.idx % 8)::text END
                FROM gen AS g
                RETURNING invocation_id
            )
            INSERT INTO bifrost_allocation.workflow_pending (tenant, invocation_id, pool, priority, virtual_time)
            SELECT 'tenant', g.vid, 'bench-pool',
                   CASE WHEN $6 THEN (g.idx % 5)::integer ELSE 0 END,
                   CASE WHEN $7 THEN (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint END
            FROM gen AS g JOIN ins_intent AS ii ON ii.invocation_id = g.vid
            ORDER BY g.idx
            """;
        await using (var cmd = new NpgsqlCommand(sql, conn, tx))
        {
            cmd.Parameters.AddWithValue(ids.AsSpan(first, count).ToArray());
            cmd.Parameters.AddWithValue(Enumerable.Range(first, count).ToArray());
            cmd.Parameters.AddWithValue(SHA256.HashData(Encoding.UTF8.GetBytes("{}")));
            cmd.Parameters.AddWithValue(DateTimeOffset.UtcNow.AddHours(2).ToUniversalTime());
            cmd.Parameters.AddWithValue(keyed);
            cmd.Parameters.AddWithValue(usePriority);
            cmd.Parameters.AddWithValue(virtualRank);
            await cmd.ExecuteNonQueryAsync();
        }

        await PostgresWakeNotifier.NotifyInTransactionAsync(tx, "bench-pool");
        await tx.CommitAsync();
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<long[]> ReadCompletionTimesAsync(string harnessConn, Dictionary<Guid, int> index, int total)
    {
        long[] completeNs = new long[total];
        await using var conn = new NpgsqlConnection(harnessConn);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(CommentPrefix + """
            SELECT i.invocation_id, (extract(epoch FROM o.recorded_at) * 1000000)::bigint
            FROM bifrost_allocation.outcome AS o
            JOIN bifrost_allocation.intent AS i USING (tenant, work_id)
            WHERE i.pool = 'bench-pool' AND i.operation_key LIKE 'lat-%'
            """, conn);
        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            if (index.TryGetValue(r.GetGuid(0), out int i))
            {
                completeNs[i] = r.GetInt64(1) * 1000;
            }
        }

        return completeNs;
    }
}
