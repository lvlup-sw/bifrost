using System.Diagnostics;
using System.Globalization;

using Npgsql;

using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Services;

namespace Strategos.Durable.Tests;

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

    private sealed record Burst(double[] Latency, int Attempts);

    [Test]
    [DispatchBenchmarkRequested]
    public async Task MeasureDispatchPolicies()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(8));
        var ct = timeout.Token;
        int clients = int.Parse(Environment.GetEnvironmentVariable("BIFROST_PG_CLIENTS") ?? "4", CultureInfo.InvariantCulture);
        int round = int.Parse(Environment.GetEnvironmentVariable("BIFROST_PG_ROUND") ?? "1", CultureInfo.InvariantCulture);
        ArgumentOutOfRangeException.ThrowIfLessThan(clients, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(clients, Jobs);
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN")!);
        var allocator = new PostgresAllocator();
        await using var connection = await source.OpenConnectionAsync(ct);
        await using (var setup = await connection.BeginTransactionAsync(ct))
        {
            await allocator.InitializeAsync(setup, ct);
            await setup.CommitAsync(ct);
        }

        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_PG_DISPATCH_CSV")!);
        await output.WriteLineAsync("round,clients,keys,policy,jobs,grants_per_s,p50_ms,p95_ms,p99_ms,polls_per_grant,wal_bytes");
        var cells = from policy in Enum.GetValues<Policy>()
                    from keys in policy is Policy.Keyed or Policy.KeyedExact or Policy.KeyedRelaxed ? new[] { 1, 8 } : [0]
                    select (policy, keys);
        var random = new Random(31 * round + clients);
        foreach (var (policy, keys) in cells.OrderBy(_ => random.Next()))
        {
            await using var start = new NpgsqlCommand("SELECT pg_current_wal_insert_lsn()::text", connection);
            string beforeWal = (string)(await start.ExecuteScalarAsync(ct))!;
            var result = await MeasurePostgresAsync(source, allocator, keys, policy, ct, clients);
            await using var end = new NpgsqlCommand("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), $1::pg_lsn)::bigint", connection);
            end.Parameters.AddWithValue(beforeWal);
            long wal = (long)(await end.ExecuteScalarAsync(ct))!;
            Array.Sort(result.Latency);
            var latency = result.Latency;
            await output.WriteLineAsync(FormattableString.Invariant($"{round},{clients},{keys},{policy},{Jobs},{1000 * Jobs / latency[^1]:F3},{latency[(Jobs - 1) / 2]:F3},{latency[(int)Math.Ceiling(Jobs * .95) - 1]:F3},{latency[(int)Math.Ceiling(Jobs * .99) - 1]:F3},{(double)result.Attempts / Jobs:F3},{wal}"));
            await output.FlushAsync(ct);
        }
    }

    private static async Task<Burst> MeasurePostgresAsync(NpgsqlDataSource source, PostgresAllocator allocator, int keys, Policy policy, CancellationToken ct, int clientCount)
    {
        string pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits(Workers, Workers)
        {
            FirstInFirstOut = policy == Policy.Fifo,
            FairnessKey = keys > 0 ? new(Jobs, Workers) : null,
            RelaxedPriority = policy is Policy.Relaxed or Policy.KeyedRelaxed ? new(Workers) : null,
            VirtualPriority = policy == Policy.Fifo ? null : new(policy == Policy.Keyed ? TimeSpan.Zero : TimeSpan.FromMinutes(1), TimeSpan.Zero, PoolWide: policy == Policy.Exact),
        };
        var requests = new AllocationRequest[Jobs];
        await using (var connection = await source.OpenConnectionAsync(ct))
        await using (var tx = await connection.BeginTransactionAsync(ct))
        {
            await allocator.SetGenerationAsync(tx, "tenant", pool, 1, ct);
            var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
            for (int i = 0; i < Jobs; i++)
            {
                var request = new AllocationRequest("tenant", pool, 1, Guid.NewGuid(), pool, $"op-{i}", "{}", deadline)
                {
                    FairnessKey = keys > 0 ? (i % keys).ToString(CultureInfo.InvariantCulture) : null,
                    WorkClass = i % 7 == 0 ? PoolWorkClass.Interactive : i % 7 == 1 ? PoolWorkClass.Default : PoolWorkClass.Batch,
                };
                requests[i] = request;
                if (await allocator.RecordWorkflowIntentAsync(tx, request, new(Jobs, Jobs), 0, limits, ct) != IntentStatus.Recorded)
                    throw new InvalidOperationException("The benchmark backlog was refused.");
            }

            await tx.CommitAsync(ct);
        }

        var latency = new double[Jobs];
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ready = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int connected = 0;
        long start = 0;
        var clients = Enumerable.Range(0, clientCount).Select(RunClientAsync).ToArray();
        await ready.Task.WaitAsync(ct);
        start = Stopwatch.GetTimestamp();
        gate.SetResult();
        return new(latency, (await Task.WhenAll(clients)).Sum());

        async Task<int> RunClientAsync(int client)
        {
            await using var connection = await source.OpenConnectionAsync(ct);
            var pending = new Queue<int>(Enumerable.Range(0, Jobs).Where(i => i % clientCount == client));
            if (Interlocked.Increment(ref connected) == clientCount) ready.SetResult();
            await gate.Task.WaitAsync(ct);
            int attempts = 0;
            while (pending.TryDequeue(out int index))
            {
                var request = requests[index];
                await using var admission = await connection.BeginTransactionAsync(ct);
                var result = await allocator.AdmitWorkflowAsync(admission, request, limits, ct);
                await admission.CommitAsync(ct);
                attempts++;
                if (result.Status == AdmissionStatus.Full)
                {
                    pending.Enqueue(index);
                    continue;
                }

                if (result.Status != AdmissionStatus.Accepted) throw new InvalidOperationException(result.Status.ToString());
                latency[index] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                await using var finish = await connection.BeginTransactionAsync(ct);
                var work = result.Receipt!.WorkId;
                var lease = await allocator.ClaimAsync(finish, request.Tenant, work, TimeSpan.FromMinutes(1), ct);
                var outcome = await allocator.CompleteAsync(finish, request.Tenant, work, lease!.LeaseId, new(AllocationOutcomeKind.Succeeded, "done"), ct);
                if (outcome.Status != OutcomeStatus.Applied) throw new InvalidOperationException(outcome.Status.ToString());
                await finish.CommitAsync(ct);
            }

            return attempts;
        }
    }

    internal sealed class DispatchBenchmarkRequestedAttribute() : SkipAttribute("Set BIFROST_PG_DISPATCH_CSV to run the PostgreSQL dispatch benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_PG_DISPATCH_CSV")));
    }
}
