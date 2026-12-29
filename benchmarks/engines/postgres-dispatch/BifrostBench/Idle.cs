using System.Diagnostics;
using System.Text.Json;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using PostgresDispatchBench;

namespace BifrostBench;

internal static partial class Program
{
    private static async Task IdleAsync(int count, bool listen, bool screen, string path)
    {
        string monitor = Environment.GetEnvironmentVariable("BIFROST_IDLE_CONN") ?? throw new InvalidOperationException();
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(15));
        var token = timeout.Token;
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var begin = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pending = count;
        var databases = Enumerable.Range(0, count).Select(_ => "idle_" + Guid.NewGuid().ToString("N")).ToArray();
        try
        {
            var tasks = databases.Select(ProbeAsync).ToArray();
            await Task.WhenAny(ready.Task, Task.WhenAny(tasks)).WaitAsync(token);
            if (!ready.Task.IsCompleted) await await Task.WhenAny(tasks);
            await CheckpointAndResetCountersAsync(monitor);
            var cpu = await BenchCpu.SnapshotAsync(monitor);
            begin.SetResult();
            var samples = await Task.WhenAll(tasks);
            var end = await BenchCpu.SnapshotAsync(monitor);
            await File.WriteAllTextAsync(path, JsonSerializer.Serialize(new
            {
                count, listen, screen, samples, fallbackMs = 1000, pollMs = 50,
                storeCpuNs = end.StoreNs - cpu.StoreNs, workerCpuNs = end.WorkerNs - cpu.WorkerNs,
            }), token);
        }
        finally
        {
            await timeout.CancelAsync();
            foreach (var db in databases) await DropDatabaseAsync(monitor, db);
        }

        async Task<object> ProbeAsync(string db)
        {
            await RecreateDatabaseAsync(monitor, db);
            var settings = new NpgsqlConnectionStringBuilder(monitor) { Database = db, Pooling = false, ApplicationName = HarnessTag };
            string harness = settings.ConnectionString;
            settings.Pooling = true;
            settings.MaxPoolSize = 6;
            settings.ApplicationName = "idle-dispatch";
            await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
            await SeedAndWarmAsync(source, harness, "default", "Fifo", 2, seedBench: false);
            var limits = BuildLimits("default", "Fifo", HostedWarmupJobs + 2);
            await using var producerScope = await WorkflowConnectionScope.OpenFromConnectionStringAsync(harness, token);
            var producer = producerScope.Connection;
            await using var submit = await CreatePreparedProducerCommandAsync(producer, "Fifo", limits);
            await using var silent = await CreatePreparedProducerCommandAsync(producer, "Fifo", limits, notify: false);
            Guid[] ids = [Guid.NewGuid(), Guid.NewGuid()];
            int[] indices = [0, 1];
            long[] started = [0, 0];
            long[] sent = [0, 0];
            var success = new AllocationOutcome(AllocationOutcomeKind.Succeeded, "done");
            await using var dispatcher = new PostgresWorkDispatcher(source, "bench-pool", limits, (grant, _) =>
            {
                int i = Array.IndexOf(ids, grant.InvocationId);
                if (i >= 0 && Interlocked.CompareExchange(ref started[i], Stopwatch.GetTimestamp(), 0) != 0)
                    throw new InvalidOperationException("Duplicate invocation.");
                return ValueTask.FromResult(success);
            }, new PostgresWorkDispatcherOptions
            {
                WorkerCount = 1, PrefetchPerWorker = 0, RequireCommittedLease = true,
                EnableListenNotifyWake = listen, PollDelay = TimeSpan.FromMilliseconds(50),
                NotificationFallback = listen ? TimeSpan.FromSeconds(1) : null,
            });
            await dispatcher.WarmAsync(token);
            var run = dispatcher.RunUntilCompletedAsync(HostedWarmupJobs + 2, token);
            await SeedPoolAsync(harness, new PostgresAllocator(), "bench-pool", limits, "Fifo", HostedWarmupJobs,
                opPrefix: "warm-", pendingCapacity: HostedWarmupJobs + 18);
            await WaitForAsync(0);
            await Task.Delay(1100, token);
            if (Interlocked.Decrement(ref pending) == 0) ready.SetResult();
            await begin.Task.WaitAsync(token);
            var before = await ReadCountersAsync(monitor, db);
            var epoch = Stopwatch.GetTimestamp();
            await Task.Delay(TimeSpan.FromSeconds(screen ? 4 : 600), token);
            var after = await ReadCountersAsync(monitor, db);
            double seconds = Stopwatch.GetElapsedTime(epoch).TotalSeconds;
            bool listening = dispatcher.ActiveWakeNotifier is PostgresWakeNotifier { IsListening: true };
            sent[0] = Stopwatch.GetTimestamp();
            await ExecutePreparedLatencyBatchAsync(submit, ids, indices, 0, 1);
            await WaitForAsync(1);
            await Task.Delay(1100, token);
            sent[1] = Stopwatch.GetTimestamp();
            await ExecutePreparedLatencyBatchAsync(silent, ids, indices, 1, 1);
            await run.WaitAsync(TimeSpan.FromSeconds(5), token);
            await VerifyDispatchAsync(harness, HostedWarmupJobs + 2);
            if (started.Any(t => t == 0)) throw new InvalidOperationException("Missing handler invocation.");
            return new
            {
                db, seconds, listening, ids, sql = after.Statements - before.Statements, wal = after.WalBytes - before.WalBytes,
                wake = Stopwatch.GetElapsedTime(sent[0], started[0]).TotalMilliseconds,
                dropped = Stopwatch.GetElapsedTime(sent[1], started[1]).TotalMilliseconds,
            };

            async Task WaitForAsync(int measured)
            {
                while (dispatcher.CompletedCount < HostedWarmupJobs + measured)
                {
                    if (run.IsCompleted && dispatcher.CompletedCount < HostedWarmupJobs + measured)
                        throw new InvalidOperationException("Dispatcher exited early.", run.Exception);
                    await Task.Delay(10, token);
                }
            }
        }
    }
}
