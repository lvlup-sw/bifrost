using System.Diagnostics;
using System.IO.Compression;
using System.Text.Json;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;
using PostgresDispatchBench;

namespace BifrostBench;

internal static partial class Program
{
    private static async Task ShortJobsAsync(int jobs, int delay, string output)
    {
        if (jobs is not (10000 or 50000) || delay is not (5 or 20 or 50)) throw new ArgumentException("Unknown short-job cell.");
        var monitor = Environment.GetEnvironmentVariable("BIFROST_SHORT_JOB_CONN")
            ?? throw new InvalidOperationException("Use the disposable short_jobs.py cluster.");
        var name = "short_" + Guid.NewGuid().ToString("N");
        var settings = new NpgsqlConnectionStringBuilder(monitor) { Database = name, ApplicationName = HarnessTag, Pooling = false };
        var harness = settings.ConnectionString;
        settings.ApplicationName = "short-worker";
        settings.Pooling = true;
        settings.MaxPoolSize = 16;
        settings.MaxAutoPrepare = 64;
        settings.AutoPrepareMinUsages = 2;
        await RecreateDatabaseAsync(monitor, name);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(5));
            var token = timeout.Token;
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedAndWarmAsync(source, harness, "default", "Fifo", jobs, seedBench: true);
            var options = new PostgresWorkDispatcherOptions { WorkerCount = 128, PrefetchPerWorker = 0, RequireCommittedLease = true };
            var starts = new long[jobs];
            var ids = new Guid[jobs];
            var counter = -1;
            var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
            await using var dispatcher = new PostgresWorkDispatcher(source, "bench-pool", BuildLimits("default", "Fifo", jobs),
                async (grant, ct) =>
                {
                    var index = Interlocked.Increment(ref counter);
                    starts[index] = Stopwatch.GetTimestamp();
                    ids[index] = grant.InvocationId;
                    await Task.Delay(delay, ct);
                    return success;
                }, options);
            await dispatcher.WarmAsync(token);
            await using var inspectorScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness, token);
            var inspector = inspectorScope.Connection;
            await using var explain = new NpgsqlCommand("""
                EXPLAIN (FORMAT JSON) SELECT invocation_id FROM bifrost_allocation.workflow_pending
                WHERE pool='bench-pool' ORDER BY position LIMIT 128
                """, inspector);
            var plan = (string)(await explain.ExecuteScalarAsync(token))!;
            await CheckpointAndResetCountersAsync(monitor);
            var before = await ReadCountersAsync(monitor, name);
            var cpu = await BenchCpu.SnapshotAsync(monitor);
            var start = Stopwatch.GetTimestamp();
            var draining = dispatcher.DrainAsync(token);
            var lockSamples = new List<long>();
            await using var locks = new NpgsqlCommand("""
                /* comparison-harness */ SELECT count(*) FROM pg_stat_activity
                WHERE datname=current_database() AND wait_event_type='Lock'
                """, inspector);
            while (!draining.IsCompleted)
            {
                lockSamples.Add((long)(await locks.ExecuteScalarAsync(token))!);
                await Task.WhenAny(draining, Task.Delay(100, token));
            }

            var settled = await draining;
            var seconds = Stopwatch.GetElapsedTime(start).TotalSeconds;
            var endCpu = await BenchCpu.SnapshotAsync(monitor);
            var after = await ReadCountersAsync(monitor, name);
            await VerifyDispatchAsync(harness, jobs);
            if (settled != jobs || counter != jobs - 1 || ids.Distinct().Count() != jobs)
                throw new InvalidOperationException("Missing or duplicate handler executions.");
            var lag = starts.Select(t => Stopwatch.GetElapsedTime(start, t).TotalMilliseconds).ToArray();
            await WriteCompressedSamplesAsync(output + ".gz", new { ids, lag }, token);

            Array.Sort(lag);
            await using var stream = File.Create(output);
            await JsonSerializer.SerializeAsync(stream, new
            {
                jobs, delay, settled, seconds, rate = jobs / seconds, workers = 128, pool = 16,
                p50 = lag[(jobs / 2) - 1], p95 = lag[(jobs * 95 / 100) - 1], p99 = lag[(jobs * 99 / 100) - 1],
                sql = after.Statements - before.Statements, wal = after.WalBytes - before.WalBytes,
                storeCpuNs = endCpu.StoreNs - cpu.StoreNs, workerCpuNs = endCpu.WorkerNs - cpu.WorkerNs,
                lockSamples, plan, samples = Path.GetFileName(output) + ".gz",
            }, cancellationToken: token);
        }
        finally
        {
            await DropDatabaseAsync(monitor, name);
        }
    }

    private static async Task WriteCompressedSamplesAsync<T>(string gzPath, T payload, CancellationToken token)
    {
        await using var raw = File.Create(gzPath);
        await using var gzip = new GZipStream(raw, CompressionLevel.Fastest);
        await JsonSerializer.SerializeAsync(gzip, payload, cancellationToken: token);
    }
}
