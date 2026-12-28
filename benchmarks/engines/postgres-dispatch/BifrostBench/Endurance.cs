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
    // The sparse arm spends ten minutes idle before ten one-minute intervals. The sustained arm
    // delivers ten jobs every 100 ms. Both use the same SQL producer, clock and dispatcher.
    private static int ResolveEnduranceMinutes(bool screen, bool sparse)
    {
        if (screen)
        {
            return 2;
        }

        return sparse ? 10 : 30;
    }

    private static async Task EnduranceAsync(string id, bool screen, string path)
    {
        bool sparse = id == "127";
        if (!sparse && id != "140") throw new ArgumentException("Unknown workload.");
        int minutes = ResolveEnduranceMinutes(screen, sparse);
        int minuteMs = screen ? 2000 : 60000;
        int batch = sparse ? 1 : 10;
        int interval = sparse ? minuteMs : 100;
        int jobs = minutes * minuteMs / interval * batch;
        string monitor = Environment.GetEnvironmentVariable("BIFROST_ENDURANCE_CONN") ?? throw new InvalidOperationException();
        string db = "cost_" + Guid.NewGuid().ToString("N");
        string empty = db + "_empty";
        await RecreateDatabaseAsync(monitor, db);
        await RecreateDatabaseAsync(monitor, empty);
        try
        {
            await ExecuteEnduranceCoreAsync(id, screen, path, sparse, minutes, minuteMs, batch, interval, jobs, monitor, db, empty);
        }
        finally
        {
            await DropDatabaseAsync(monitor, db);
            await DropDatabaseAsync(monitor, empty);
        }
    }

    private static async Task ExecuteEnduranceCoreAsync(
        string id,
        bool screen,
        string path,
        bool sparse,
        int minutes,
        int minuteMs,
        int batch,
        int interval,
        int jobs,
        string monitor,
        string db,
        string empty)
    {
        var settings = new NpgsqlConnectionStringBuilder(monitor) { Database = db, ApplicationName = HarnessTag, Pooling = false };
        string harness = settings.ConnectionString;
        settings.ApplicationName = "cost-worker";
        settings.Pooling = true;
        settings.MaxPoolSize = 16;
        settings.MaxAutoPrepare = 64;
        settings.AutoPrepareMinUsages = 2;
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await SeedAndWarmAsync(source, harness, "default", "Fifo", jobs, seedBench: false);
        await PrewarmConnectionsAsync(source, 4);
        await using var producerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness);
        var producer = producerScope.Connection;
        var limits = BuildLimits("default", "Fifo", jobs + HostedWarmupJobs);
        await using var submit = await CreatePreparedProducerCommandAsync(producer, "Fifo", limits);
        var rng = new Random(140127);
        var ids = new Guid[jobs];
        var indices = Enumerable.Range(0, jobs).ToArray();
        var index = new Dictionary<Guid, int>();
        var identity = new byte[16];
        for (int i = 0; i < jobs; i++)
        {
            rng.NextBytes(identity);
            ids[i] = new Guid(identity);
            index.Add(ids[i], i);
        }

        var due = new long[jobs];
        var started = new long[jobs];
        var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
        await using var dispatcher = new PostgresWorkDispatcher(source, "bench-pool", limits, (grant, _) =>
        {
            if (index.TryGetValue(grant.InvocationId, out int i) &&
                Interlocked.CompareExchange(ref started[i], Stopwatch.GetTimestamp(), 0) != 0)
                throw new InvalidOperationException("Duplicate dispatch.");
            return ValueTask.FromResult(success);
        }, new PostgresWorkDispatcherOptions { WorkerCount = 8, PrefetchPerWorker = 0, RequireCommittedLease = true });
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(35));
        var token = timeout.Token;
        await dispatcher.WarmAsync(token);
        var run = dispatcher.RunUntilCompletedAsync(HostedWarmupJobs + jobs, token);
        await SeedPoolAsync(harness, new PostgresAllocator(), "bench-pool", limits, "Fifo", HostedWarmupJobs,
            opPrefix: "warm-", pendingCapacity: HostedWarmupJobs + jobs + 16);
        while (dispatcher.CompletedCount < HostedWarmupJobs)
        {
            if (run.IsCompleted) await run;
            await Task.Delay(10, token);
        }

        await Task.Delay(1100, token);
        await using var explain = new NpgsqlCommand(CommentPrefix + """
            EXPLAIN (FORMAT JSON) SELECT invocation_id FROM bifrost_allocation.workflow_pending
            WHERE pool='bench-pool' ORDER BY position LIMIT 8
            """, producer);
        var plan = (string)(await explain.ExecuteScalarAsync(token))!;
        await CheckpointAndResetCountersAsync(monitor);
        var phases = new List<object>();
        foreach (var idle in sparse ? new[] { true, false } : new[] { false })
        {
            phases.Add(await MeasureEndurancePhaseAsync(
                id, idle, minutes, minuteMs, batch, interval, jobs, monitor, db, empty, source, dispatcher, submit, ids, indices, due, run, token));
        }

        await VerifyDispatchAsync(harness, HostedWarmupJobs + jobs);
        if (started.Any(t => t == 0)) throw new InvalidOperationException("Missing handler invocation.");
        var lag = indices.Select(i => Stopwatch.GetElapsedTime(due[i], started[i]).TotalMilliseconds).ToArray();
        await WriteCompressedSamplesAsync(path + ".gz", new { ids, lag }, token);

        Array.Sort(lag);
        await using var output = File.Create(path);
        await JsonSerializer.SerializeAsync(output, new
        {
            id, screen, jobs, batch, interval, minutes, phases, plan, pool = 16, workers = 8, seed = 140127,
            samples = Path.GetFileName(path) + ".gz", settled = dispatcher.CompletedCount - HostedWarmupJobs,
            p50 = lag[(jobs - 1) / 2], p95 = lag[(int)Math.Ceiling(jobs * 0.95) - 1], p99 = lag[(int)Math.Ceiling(jobs * 0.99) - 1],
        }, cancellationToken: token);
    }

    private static async Task<object> MeasureEndurancePhaseAsync(
        string id,
        bool idle,
        int minutes,
        int minuteMs,
        int batch,
        int interval,
        int jobs,
        string monitor,
        string db,
        string empty,
        NpgsqlDataSource source,
        PostgresWorkDispatcher dispatcher,
        NpgsqlCommand submit,
        Guid[] ids,
        int[] indices,
        long[] due,
        Task<long> run,
        CancellationToken token)
    {
        var before = await ReadCountersAsync(monitor, db);
        var control = await ReadCountersAsync(monitor, empty);
        var cpu = await BenchCpu.SnapshotAsync(monitor);
        var samples = new List<object>();
        var epoch = Stopwatch.GetTimestamp();
        for (int minute = 0; minute < minutes; minute++)
        {
            if (!idle)
            {
                await SubmitEnduranceMinuteAsync(epoch, minute, minuteMs, interval, batch, submit, ids, indices, due, token);
            }

            await PaceAsync(epoch, (minute + 1) * minuteMs, token);
            long backlog = (idle ? 0 : (minute + 1) * minuteMs / interval * batch) - (dispatcher.CompletedCount - HostedWarmupJobs);
            long acquired = Stopwatch.GetTimestamp();
            await using var probeScope = await WorkflowConnectionScope.OpenAsync(source, token);
            var probe = probeScope.Connection;
            double poolMs = Stopwatch.GetElapsedTime(acquired).TotalMilliseconds;
            await using var locks = new NpgsqlCommand(CommentPrefix + """
                SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND wait_event_type='Lock'
                """, probe);
            long waiting = (long)(await locks.ExecuteScalarAsync(token))!;
            var observed = await ReadCountersAsync(monitor, db);
            samples.Add(new { minute, backlog, poolMs, waiting, sql = observed.Statements - before.Statements, wal = observed.WalBytes - before.WalBytes });
            Console.WriteLine($"{id} idle={idle} interval={minute + 1} backlog={backlog}");
        }

        if (!idle)
        {
            Task[] runTasks = [run];
            await Task.WhenAll(runTasks);
        }

        var seconds = Stopwatch.GetElapsedTime(epoch).TotalSeconds;
        var end = await BenchCpu.SnapshotAsync(monitor);
        var after = await ReadCountersAsync(monitor, db);
        var reference = await ReadCountersAsync(monitor, empty);
        long emptySql = reference.Statements - control.Statements;
        long emptyWal = reference.WalBytes - control.WalBytes;
        long sql = after.Statements - before.Statements - emptySql;
        long wal = after.WalBytes - before.WalBytes - emptyWal;
        return new
        {
            idle, seconds, sql, wal, emptySql, emptyWal, samples,
            sqlPerMinute = sql * 60d / seconds, walPerMinute = wal * 60d / seconds,
            sqlPerJob = idle ? (double?)null : (double)sql / jobs, walPerJob = idle ? (double?)null : (double)wal / jobs,
            storeCpuNs = end.StoreNs - cpu.StoreNs, workerCpuNs = end.WorkerNs - cpu.WorkerNs,
        };
    }

    private static async Task SubmitEnduranceMinuteAsync(
        long epoch,
        int minute,
        int minuteMs,
        int interval,
        int batch,
        NpgsqlCommand submit,
        Guid[] ids,
        int[] indices,
        long[] due,
        CancellationToken token)
    {
        for (int ms = minute * minuteMs; ms < (minute + 1) * minuteMs; ms += interval)
        {
            await PaceAsync(epoch, ms, token);
            var first = ms / interval * batch;
            Array.Fill(due, epoch + (ms * Stopwatch.Frequency / 1000), first, batch);
            await ExecutePreparedLatencyBatchAsync(submit, ids, indices, first, batch);
        }
    }

    private static async Task PaceAsync(long epoch, int ms, CancellationToken token)
    {
        while (ms - Stopwatch.GetElapsedTime(epoch).TotalMilliseconds is > 0 and var remaining)
            await Task.Delay(TimeSpan.FromMilliseconds(Math.Ceiling(remaining)), token);
    }
}
