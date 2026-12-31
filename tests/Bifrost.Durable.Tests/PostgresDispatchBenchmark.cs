using System.Diagnostics;
using System.Globalization;

using Bifrost.Postgres;
using Npgsql;

using Bifrost.Durable.Allocation;
using Bifrost.Execution;
using Bifrost.Services;

namespace Bifrost.Durable.Tests;

public sealed class PostgresDispatchBenchmark
{
    private const int Jobs = 64;
    private const int Workers = 4;

    private enum Policy
    {
        Fifo,
        Exact,
        Relaxed,
        Keyed,
        KeyedExact,
        KeyedRelaxed,
    }

    private sealed record Burst(double[] Latency, double[] Completed, ClientTime[] Clients);

    private sealed class ClientTime
    {
        internal int Attempts;
        internal double RejectedMs;
        internal double AcceptedMs;
        internal double AdmissionCommitMs;
        internal double ClaimMs;
        internal double CompleteMs;
        internal double FinishCommitMs;
    }

    [Test]
    [NotInParallel]
    [DispatchBenchmarkRequested]
    public async Task MeasureDispatchPolicies()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        var ct = timeout.Token;
        int clients = int.Parse(Environment.GetEnvironmentVariable("BIFROST_PG_CLIENTS") ?? "4", CultureInfo.InvariantCulture);
        int round = int.Parse(Environment.GetEnvironmentVariable("BIFROST_PG_ROUND") ?? "1", CultureInfo.InvariantCulture);
        ArgumentOutOfRangeException.ThrowIfLessThan(clients, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(clients, Jobs);
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN"))
        {
            ApplicationName = "bifrost-dispatch-client",
        };
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        var allocator = new PostgresAllocator();
        await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var connection = connectionScope.Connection;
        await using (var setup = await connection.BeginTransactionAsync(ct))
        {
            await allocator.InitializeAsync(setup, ct);
            await FencedCommit.CommitOnceAsync(setup, ct);
        }

        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_PG_DISPATCH_CSV") ?? throw new InvalidOperationException("Expected non-null value."));
        await output.WriteLineAsync("round,clients,keys,policy,jobs,grants_per_s,p50_ms,p95_ms,p99_ms,polls_per_grant,wal_bytes,completed_per_s,complete_p95_ms,rejected_ms,accepted_ms,admit_commit_ms,claim_ms,complete_ms,finish_commit_ms");
        string? mode = Environment.GetEnvironmentVariable("BIFROST_PG_GRANT_MODE");
        if (mode is not (null or "poll" or "next")) throw new ArgumentException("Expected poll or next.");
        var cells = from policy in Enum.GetValues<Policy>()
                    from keys in policy is Policy.Keyed or Policy.KeyedExact or Policy.KeyedRelaxed ? new[] { 1, 8 } : [0]
                    where Environment.GetEnvironmentVariable("BIFROST_PG_EIGHT_KEYS") != "1" || keys == 8
                    where mode is null || (keys == 8 && policy == Policy.KeyedRelaxed)
                    select (policy, keys);
        var random = new Random(31 * round + clients);
        foreach (var (policy, keys) in cells.OrderBy(_ => random.Next()))
        {
            await using var start = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", connection);
            string beforeWal = (string)((await start.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."));
            var result = await MeasurePostgresAsync(source, allocator, keys, policy, ct, clients, round, mode == "next");
            await using var end = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", connection);
            PgParamBuilder.For(end.Parameters).Text(beforeWal);
            long wal = (long)((await end.ExecuteScalarAsync(ct)) ?? throw new InvalidOperationException("Expected non-null value."));
            Array.Sort(result.Latency);
            var latency = result.Latency;
            Array.Sort(result.Completed);
            var times = result.Clients;
            await output.WriteLineAsync(FormattableString.Invariant($"{round},{clients},{keys},{policy},{Jobs},{1000 * Jobs / latency[^1]:F3},{latency[(Jobs - 1) / 2]:F3},{latency[(int)Math.Ceiling(Jobs * .95) - 1]:F3},{latency[(int)Math.Ceiling(Jobs * .99) - 1]:F3},{(double)times.Sum(x => x.Attempts) / Jobs:F3},{wal},{1000 * Jobs / result.Completed[^1]:F3},{result.Completed[(int)Math.Ceiling(Jobs * .95) - 1]:F3},{times.Sum(x => x.RejectedMs):F3},{times.Sum(x => x.AcceptedMs):F3},{times.Sum(x => x.AdmissionCommitMs):F3},{times.Sum(x => x.ClaimMs):F3},{times.Sum(x => x.CompleteMs):F3},{times.Sum(x => x.FinishCommitMs):F3}"));
            await output.FlushAsync(ct);
        }
    }

    // Equal successful work quotas in both arms. Only named polling retries a client-owned ticket.
    private static async Task<Burst> MeasurePostgresAsync(NpgsqlDataSource source, PostgresAllocator allocator, int keys, Policy policy, CancellationToken ct, int clientCount, int round, bool grantNext)
    {
        string pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits
        {
            Pool = Workers,
            PerTenant = Workers,
            FirstInFirstOut = policy == Policy.Fifo,
            FairnessKey = keys > 0 ? new() { Pending = Jobs, Concurrency = Workers } : null,
            RelaxedPriority = policy is Policy.Relaxed or Policy.KeyedRelaxed ? new(Workers) : null,
            VirtualPriority = policy == Policy.Fifo ? null : new(policy == Policy.Keyed ? TimeSpan.Zero : TimeSpan.FromMinutes(1), TimeSpan.Zero, PoolWide: policy == Policy.Exact),
        };
        var requests = new AllocationRequest[Jobs];
        await using (var connectionScope = await WorkflowConnectionScope.OpenAsync(source, ct))
        await using (var tx = await connectionScope.Connection.BeginTransactionAsync(ct))
        {
            await allocator.SetGenerationAsync(tx, "tenant", pool, 1, ct);
            var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
            for (int i = 0; i < Jobs; i++)
            {
                var request = BurstRequest(keys, pool, deadline, i);
                requests[i] = request;
                if (await allocator.RecordWorkflowIntentAsync(tx, request, new() { Pool = Jobs, PerTenant = Jobs }, 0, limits, ct) != IntentStatus.Recorded)
                    throw new InvalidOperationException("The benchmark backlog was refused.");
            }

            await FencedCommit.CommitOnceAsync(tx, ct);
        }

        var indices = requests.Select((request, index) => (request.InvocationId, index)).ToDictionary();
        var settled = new int[Jobs];
        var latency = new double[Jobs];
        var completed = new double[Jobs];
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int connected = 0;
        long start = 0;
        using var runCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var clients = Enumerable.Range(0, clientCount).Select(client => RunClientAsync(client, runCts.Token)).ToArray();
        var clientExit = Task.WhenAny(clients);
        if (await Task.WhenAny(ready.Task, clientExit).WaitAsync(ct) == clientExit)
        {
            await runCts.CancelAsync();
            try
            {
                await Task.WhenAll(clients);
            }
            catch when (!ct.IsCancellationRequested)
            {
            }

            await await clientExit;
        }

        await using var profile = await DispatchDatabaseProfile.StartAsync(source, round, clientCount, keys, policy.ToString(), ct);
        start = Stopwatch.GetTimestamp();
        gate.SetResult();
        var times = await Task.WhenAll(clients);
        if (settled.Any(count => count != 1)) throw new InvalidOperationException("Every ticket must settle once.");
        return new(latency, completed, times);

        async Task<ClientTime> RunClientAsync(int client, CancellationToken clientCt)
        {
            await using var connectionScope = await WorkflowConnectionScope.OpenAsync(source, clientCt);
            var connection = connectionScope.Connection;
            var pending = new Queue<int>(Enumerable.Range(0, Jobs).Where(i => i % clientCount == client));
            if (Interlocked.Increment(ref connected) == clientCount) ready.SetResult();
            await gate.Task.WaitAsync(clientCt);
            var time = new ClientTime();
            int quota = pending.Count;
            while (quota > 0)
            {
                int index = grantNext ? -1 : pending.Dequeue();
                long phase = Stopwatch.GetTimestamp();
                await using var admission = await connection.BeginTransactionAsync(clientCt);
                var result = grantNext
                    ? (await allocator.GrantNextWorkflowAsync(admission, pool, limits,
                        static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), clientCt)).Result
                    : await allocator.AdmitWorkflowAsync(admission, requests[index], limits, clientCt);
                double admissionMs = Stopwatch.GetElapsedTime(phase).TotalMilliseconds;
                phase = Stopwatch.GetTimestamp();
                await FencedCommit.CommitOnceAsync(admission, clientCt);
                time.AdmissionCommitMs += Stopwatch.GetElapsedTime(phase).TotalMilliseconds;
                time.Attempts++;
                if (result.Status == AdmissionStatus.Full)
                {
                    time.RejectedMs += admissionMs;
                    ProcessPending(pending, index, grantNext);
                    continue;
                }

                if (result.Status != AdmissionStatus.Accepted) throw new InvalidOperationException(result.Status.ToString());
                quota--;
                index = indices[result.Receipt!.InvocationId];
                var request = requests[index];
                time.AcceptedMs += admissionMs;
                phase = Stopwatch.GetTimestamp();
                await using var finish = await connection.BeginTransactionAsync(clientCt);
                var work = result.Receipt!.WorkId;
                var lease = await allocator.ClaimAsync(finish, request.Tenant, work, TimeSpan.FromMinutes(1), clientCt);
                time.ClaimMs += Stopwatch.GetElapsedTime(phase).TotalMilliseconds;
                latency[index] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                phase = Stopwatch.GetTimestamp();
                var outcome = await allocator.CompleteAsync(finish, request.Tenant, work, lease!.LeaseId, new(AllocationOutcomeKind.Succeeded, "done"), clientCt);
                if (outcome.Status != OutcomeStatus.Applied) throw new InvalidOperationException(outcome.Status.ToString());
                time.CompleteMs += Stopwatch.GetElapsedTime(phase).TotalMilliseconds;
                phase = Stopwatch.GetTimestamp();
                await FencedCommit.CommitOnceAsync(finish, clientCt);
                time.FinishCommitMs += Stopwatch.GetElapsedTime(phase).TotalMilliseconds;
                Interlocked.Increment(ref settled[index]);
                completed[index] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            }

            return time;

            static void ProcessPending(Queue<int> pending, int index, bool grantNext)
            {
                if (!grantNext) pending.Enqueue(index);
            }
        }

        static AllocationRequest BurstRequest(int keys, string pool, DateTimeOffset deadline, int i)
        {
            var request = new AllocationRequest("tenant", pool, 1, Guid.NewGuid(), pool, $"op-{i}", "{}", deadline)
            {
                FairnessKey = keys > 0 ? (i % keys).ToString(CultureInfo.InvariantCulture) : null,
                WorkClass = i % 7 == 0 ? PoolWorkClass.Interactive : i % 7 == 1 ? PoolWorkClass.Default : PoolWorkClass.Batch,
            };

            return request;
        }
    }

    internal sealed class DispatchBenchmarkRequestedAttribute() : SkipAttribute("Set BIFROST_PG_DISPATCH_CSV to run the PostgreSQL dispatch benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_PG_DISPATCH_CSV")));
    }
}
