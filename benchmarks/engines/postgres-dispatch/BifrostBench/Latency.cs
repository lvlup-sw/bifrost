using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Security.Cryptography;
using System.Text;

using Bifrost.Postgres;
using Microsoft.Extensions.DependencyInjection;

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
    private static async Task RunLatencyCellAsync(string host, string monitorConn, string policy, int rate, string mode)
    {
        var plan = BenchLatency.Plan(rate);
        bool sustained = Environment.GetEnvironmentVariable("BIFROST_BENCH_SUSTAIN") == "1";
        var burst = new LatencyPlan(rate * 2, 0, sustained ? rate * 6 : 0);
        int total = checked(plan.TotalJobs + burst.TotalJobs);
        int seq = Interlocked.Increment(ref databaseSequence);
        string dbName = string.Create(CultureInfo.InvariantCulture, $"swb_latency_{policy}_{rate}_{seq}").ToLowerInvariant();
        await RecreateDatabaseAsync(monitorConn, dbName);
        try
        {
            await ExecuteLatencyCellCoreAsync(host, monitorConn, dbName, policy, rate, mode, plan, burst, sustained, total);
        }
        finally
        {
            await DropDatabaseAsync(monitorConn, dbName);
        }
    }

    private static async Task ExecuteLatencyCellCoreAsync(
        string host,
        string monitorConn,
        string dbName,
        string policy,
        int rate,
        string mode,
        LatencyPlan plan,
        LatencyPlan burst,
        bool sustained,
        int total)
    {
        string benchConn = $"{host};Database={dbName};Application Name=bifrost-worker;No Reset On Close=true;Max Auto Prepare=64;Auto Prepare Min Usages=2";
        string harnessConn = $"{host};Database={dbName};Application Name={HarnessTag};Options=-c pg_stat_statements.track=none;No Reset On Close=true;Max Auto Prepare=64;Auto Prepare Min Usages=2";
        await using var warmDataSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(benchConn);
        await using var producerSource = BifrostNpgsqlDataSourceDefaults.CreatePooled(harnessConn);
        await SeedAndWarmAsync(warmDataSource, harnessConn, mode, policy, total, seedBench: false);
        await PrewarmConnectionsAsync(warmDataSource, connections: 3);
        var limits = BuildLimits(mode, policy, total);
        await using var producerConnScope = await WorkflowConnectionScope.OpenAsync(producerSource);
        var producerConn = producerConnScope.Connection;
        await using var producerCmd = await CreatePreparedProducerCommandAsync(producerConn, policy, limits);

        var ids = new Guid[total];
        var indices = new int[total];
        var index = new Dictionary<Guid, int>(total);
        for (int i = 0; i < ids.Length; i++)
        {
            ids[i] = Guid.CreateVersion7();
            indices[i] = i;
            index[ids[i]] = i;
        }

        long[] handlerNs = new long[total];
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
        ValueTask<AllocationOutcome> Handle(AllocatedWorkGrant grant, CancellationToken cancellationToken)
        {
            if (index.TryGetValue(grant.InvocationId, out int i))
            {
                handlerNs[i] = BenchLatency.NowUnixNs();
            }

            return ValueTask.FromResult(success);
        }

        await using var provider = CreateProvider(mode, warmDataSource, limits, Handle);
        await using var direct = provider is null ? new PostgresWorkDispatcher(warmDataSource, "bench-pool", limits, Handle, BuildOptions(mode)) : null;
        var dispatcher = direct ?? provider!.GetRequiredKeyedService<PostgresWorkDispatcher>("bench-pool");
        await dispatcher.WarmAsync();

        using var runCts = new CancellationTokenSource(TimeSpan.FromSeconds(600 + total / rate));
        Task<long> runTask = dispatcher.RunUntilCompletedAsync(HostedWarmupJobs + total, runCts.Token);
        int capacity = HostedWarmupJobs + total + 16;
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

        string arm = mode == "hosted" ? $"Bifrost {policy}" : $"Bifrost {policy} {mode}";
        string path = BenchLatency.PathFor("Bifrost", arm, rate);
        long nextSample = 0;
        async Task EnqueueAndSampleAsync(int first, int count)
        {
            await ExecutePreparedLatencyBatchAsync(producerCmd, ids, indices, first, count);
            if (first < nextSample)
            {
                return;
            }

            nextSample += rate * 10L;
            await Console.Error.WriteLineAsync($"progress,{BenchLatency.NowUnixNs()},{first + count},{dispatcher.CompletedCount - HostedWarmupJobs}");
        }

        long startNs = await BenchLatency.RunProducerAsync(
            plan,
            sustained ? EnqueueAndSampleAsync : (first, count) => ExecutePreparedLatencyBatchAsync(producerCmd, ids, indices, first, count),
            runCts.Token);
        long burstNs = 0;
        if (sustained)
        {
            burstNs = await BenchLatency.RunProducerAsync(
                burst,
                (first, count) => EnqueueAndSampleAsync(plan.TotalJobs + first, count),
                runCts.Token);
            await Console.Error.WriteLineAsync($"idle,{BenchLatency.NowUnixNs()},{total},{dispatcher.CompletedCount - HostedWarmupJobs}");
        }

        await runTask;
        await Console.Error.WriteLineAsync($"drained,{BenchLatency.NowUnixNs()},{total},{dispatcher.CompletedCount - HostedWarmupJobs}");
        await VerifyDispatchAsync(harnessConn, total + HostedWarmupJobs);
        long[] completeNs = await ReadCompletionTimesAsync(harnessConn, index, total);
        if (Array.IndexOf(completeNs, 0L) >= 0 || Array.IndexOf(handlerNs, 0L) >= 0)
        {
            throw new InvalidOperationException("Paced workload has missing handler or completion timestamps.");
        }

        await BenchLatency.WriteAsync(path, plan, startNs, handlerNs, completeNs);
        if (!sustained)
        {
            return;
        }

        await BenchLatency.WriteAsync(path + ".burst", burst, burstNs, handlerNs[plan.TotalJobs..], completeNs[plan.TotalJobs..]);
        await Console.Error.WriteLineAsync($"burst,{burstNs},{burst.Rate},{burst.TotalJobs}");
    }

    private static int ResolveInitialStripe(AllocationLimits limits, int stripeCount)
    {
        if (limits.FirstInFirstOut)
        {
            return -10002;
        }

        if (limits.VirtualPriority?.PoolWide == true)
        {
            return -10001;
        }

        return stripeCount > 1 ? -stripeCount : 0;
    }

    private static string ResolveRankExpression(bool virtualRank, bool usePriority)
    {
        if (virtualRank)
        {
            return "g.vt";
        }

        return usePriority ? "(-g.prio::bigint)" : "0::bigint";
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "Policy expressions and CommentPrefix are compile-time constants.")]
    private static async Task<NpgsqlCommand> CreatePreparedProducerCommandAsync(
        NpgsqlConnection conn, string policy, AllocationLimits limits, bool notify = true)
    {
        bool keyed = policy.StartsWith("Keyed", StringComparison.Ordinal);
        bool virtualRank = limits.VirtualPriority is not null;
        bool usePriority = !limits.FirstInFirstOut && !virtualRank;
        int stripeCount = limits.RelaxedPriority is { } rp ? (rp.StripeCount ?? Math.Max(4, rp.SelectorCount * 4)) : 0;
        int initialStripe = ResolveInitialStripe(limits, stripeCount);
        string laneKeyExpr = keyed ? "'k' || (u.idx % 8)::text" : "''";
        string fairnessExpr = keyed ? "g.lane_key" : "NULL";
        string prioExpr = usePriority ? "(u.idx % 5)::integer" : "0";
        string vtExpr = virtualRank ? "(EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint" : "NULL::bigint";
        string rankExpr = ResolveRankExpression(virtualRank, usePriority);
        string emptyJson = "'{}'";
        string sql = CommentPrefix + $"""
            WITH gen AS MATERIALIZED (
                SELECT u.vid, u.idx,
                       {laneKeyExpr} AS lane_key,
                       {prioExpr} AS prio,
                       {vtExpr} AS vt
                FROM unnest($1::uuid[], $2::int[]) AS u(vid, idx)
            ), ins_intent AS (
                INSERT INTO bifrost_allocation.intent
                    (tenant, invocation_id, scope, generation, pool, operation_key, request_fingerprint, payload, deadline, fairness_key)
                SELECT 'tenant', g.vid, 'scope-bench-pool', 1, 'bench-pool', 'lat-' || g.idx::text, $3, {emptyJson}, $4,
                       {fairnessExpr}
                FROM gen AS g
                RETURNING invocation_id
            ), ins_pending AS (
                INSERT INTO bifrost_allocation.workflow_pending
                    (tenant, invocation_id, pool, priority, virtual_time, dispatch_key, dispatch_stripe, dispatch_rank, dispatch_scope, dispatch_generation, dispatch_deadline)
                SELECT 'tenant', g.vid, 'bench-pool', g.prio, g.vt, g.lane_key, {initialStripe.ToString(CultureInfo.InvariantCulture)}, {rankExpr}, 'scope-bench-pool', 1, $4
                FROM gen AS g JOIN ins_intent AS ii ON ii.invocation_id = g.vid
                ORDER BY g.idx
                RETURNING 1
            )
            SELECT {(notify ? "pg_notify('bifrost_pool_wake', 'bench-pool')" : "1")}
            WHERE EXISTS (SELECT 1 FROM ins_pending)
            """;
        var cmd = new NpgsqlCommand(sql, conn);
        PgParamBuilder.For(cmd.Parameters).AddReusableColumn<Guid>(NpgsqlTypes.NpgsqlDbType.Uuid);
        PgParamBuilder.For(cmd.Parameters).AddReusableColumn<int>(NpgsqlTypes.NpgsqlDbType.Integer);
        cmd.Parameters.Add(new NpgsqlParameter<byte[]> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Bytea, TypedValue = SHA256.HashData(Encoding.UTF8.GetBytes("{}")) });
        cmd.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz, TypedValue = DateTimeOffset.UtcNow.AddHours(3).ToUniversalTime() });
        await cmd.PrepareAsync();
        return cmd;
    }

    private static Task ExecutePreparedLatencyBatchAsync(
        NpgsqlCommand cmd, Guid[] ids, int[] indices, int first, int count)
    {
        ((NpgsqlParameter<ArraySegment<Guid>>)cmd.Parameters[0]).TypedValue = new ArraySegment<Guid>(ids, first, count);
        ((NpgsqlParameter<ArraySegment<int>>)cmd.Parameters[1]).TypedValue = new ArraySegment<int>(indices, first, count);
        return cmd.ExecuteNonQueryAsync();
    }

    [SuppressMessage("Security", "CA2100:Review SQL queries for security vulnerabilities", Justification = "CommentPrefix is a compile-time constant.")]
    private static async Task<long[]> ReadCompletionTimesAsync(string harnessConn, Dictionary<Guid, int> index, int total)
    {
        long[] completeNs = new long[total];
        await using var connScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harnessConn);
        var conn = connScope.Connection;
        await using var cmd = new NpgsqlCommand(CommentPrefix + """
            SELECT i.invocation_id, (extract(epoch FROM o.recorded_at) * 1000000)::bigint, o.outcome_kind
            FROM bifrost_allocation.intent AS i
            CROSS JOIN LATERAL bifrost_allocation.read_work_outcomes(i.tenant, i.work_id) AS o
            WHERE i.pool = 'bench-pool' AND i.operation_key LIKE 'lat-%' AND i.work_id IS NOT NULL
            """, conn);
        if (Environment.GetEnvironmentVariable("BIFROST_BENCH_SUSTAIN") == "1")
        {
            cmd.CommandTimeout = 600;
        }

        await using var r = await cmd.ExecuteReaderAsync();
        while (await r.ReadAsync())
        {
            if (!index.TryGetValue(r.GetGuid(0), out int i))
            {
                continue;
            }

            if (completeNs[i] != 0 || r.GetInt16(2) != (short)AllocationOutcomeKind.Succeeded)
            {
                throw new InvalidOperationException($"Duplicate or unsuccessful outcome at job {i}.");
            }

            completeNs[i] = r.GetInt64(1) * 1000;
        }

        return completeNs;
    }
}
