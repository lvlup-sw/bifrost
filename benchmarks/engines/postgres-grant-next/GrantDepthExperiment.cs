using System.Diagnostics;
using Bifrost.Durable.Allocation;
using Bifrost.Postgres;
using Npgsql;

namespace Bifrost.Durable.Tests;

public sealed partial class GrantDepthExperiment
{
    [Test]
    [PostgresDispatchBenchmark.DispatchBenchmarkRequested]
    public async Task Drain()
    {
        string path = Environment.GetEnvironmentVariable("BIFROST_PG_DISPATCH_CSV")!;
        using var timeout = new CancellationTokenSource(TimeSpan.FromHours(3));
        var ct = timeout.Token;
        int jobs = int.Parse(Environment.GetEnvironmentVariable("BENCH_JOBS")!);
        int grants = int.Parse(Environment.GetEnvironmentVariable("BENCH_GRANTS")!);
        int completions = int.Parse(Environment.GetEnvironmentVariable("BENCH_COMPLETIONS")!);
        bool indexed = Environment.GetEnvironmentVariable("BENCH_INDEX") == "1";
        PostgresAllocator.IndexedTurns = indexed;
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("BIFROST_ALLOCATION_TEST_CONN"));
        string workload = settings.Database!;
        settings.Database = workload + "_warm";
        await RunAsync(settings, 200, indexed, grants, completions, path + ".warm", ct);
        settings.Database = workload;
        await RunAsync(settings, jobs, indexed, grants, completions, path, ct);
    }

    private static async Task RunAsync(NpgsqlConnectionStringBuilder settings, int jobs, bool indexed,
        int grants, int completions, string path, CancellationToken ct)
    {
        await using var source = BifrostNpgsqlDataSourceDefaults.CreatePooled(settings.ConnectionString);
        await using var coordinatorScope = await WorkflowConnectionScope.OpenAsync(source, ct);
        var coordinator = coordinatorScope.Connection;
        var allocator = new PostgresAllocator();
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(jobs, 1), RelaxedPriority = new(4, 4) };
        await SeedPendingWorkloadAsync(coordinator, allocator, limits, jobs, indexed, ct);

        if (indexed)
        {
            await VerifyIndexedStripesAsync(coordinator, limits, ct);
        }

        var keys = await LoadFairnessKeysAsync(coordinator, ct);

        if (Environment.GetEnvironmentVariable("BENCH_MODE") is "wave" or "refill" or "fused" or "sql" or "handoff" or "front" or "fronthandoff")
        {
            await DrainSlotsAsync(source, coordinator, allocator, limits, jobs, keys, path, ct);
            return;
        }

        var workers = new List<NpgsqlConnection>();
        try
        {
            for (int i = 0; i < 4; i++) workers.Add(await source.OpenConnectionAsync(ct));
            await ExecuteDefaultDrainAsync(coordinator, allocator, limits, workers, keys, jobs, indexed, grants, completions, path, ct);
        }
        finally
        {
            foreach (var worker in workers) await worker.DisposeAsync();
        }
    }

    private static async Task SeedPendingWorkloadAsync(
        NpgsqlConnection coordinator,
        PostgresAllocator allocator,
        AllocationLimits limits,
        int jobs,
        bool indexed,
        CancellationToken ct)
    {
        await using var tx = await coordinator.BeginTransactionAsync(ct);
        await allocator.InitializeAsync(tx, ct);
        if (indexed)
        {
            await new NpgsqlCommand(await File.ReadAllTextAsync(Environment.GetEnvironmentVariable("BENCH_SCHEMA")!, ct), coordinator, tx).ExecuteNonQueryAsync(ct);
        }

        await allocator.SetGenerationAsync(tx, "tenant", "scope", 1, ct);
        var sample = new AllocationRequest("tenant", "scope", 1, Guid.NewGuid(), "pool", "0", "{}", DateTimeOffset.UtcNow.AddDays(1)) { FairnessKey = "0" };
        if (await allocator.RecordWorkflowIntentAsync(tx, sample, new(jobs, jobs), 0, limits, ct) != IntentStatus.Recorded)
            throw new InvalidOperationException("Seed rejected");
        await using var seed = new NpgsqlCommand("""
            INSERT INTO bifrost_allocation.intent (tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline,fairness_key)
            SELECT tenant,gen_random_uuid(),scope,generation,pool,n::text,request_fingerprint,payload,deadline,(n%8)::text
            FROM bifrost_allocation.intent CROSS JOIN generate_series(1,$1-1) n WHERE operation_key='0';
            """, coordinator, tx);
        PgParamBuilder.For(seed.Parameters).Int(jobs);
        await seed.ExecuteNonQueryAsync(ct);
        await new NpgsqlCommand("""
            INSERT INTO bifrost_allocation.workflow_pending(tenant,invocation_id,pool,priority)
            SELECT tenant,invocation_id,pool,0 FROM bifrost_allocation.intent WHERE operation_key!='0' ORDER BY operation_key::int;
            ANALYZE bifrost_allocation.intent; ANALYZE bifrost_allocation.workflow_pending;
            """, coordinator, tx).ExecuteNonQueryAsync(ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
    }

    private static async Task VerifyIndexedStripesAsync(NpgsqlConnection coordinator, AllocationLimits limits, CancellationToken ct)
    {
        await using var reader = await new NpgsqlCommand("SELECT position,bench_stripe FROM bifrost_allocation.workflow_pending", coordinator).ExecuteReaderAsync(ct);
        var topology = limits.RelaxedPriority!.Bind();
        while (await reader.ReadAsync(ct))
        {
            if (topology.GetStripe(reader.GetInt64(0)) != reader.GetInt32(1))
                throw new InvalidOperationException("Stripe mismatch");
        }
    }

    private static async Task<Dictionary<Guid, int>> LoadFairnessKeysAsync(NpgsqlConnection coordinator, CancellationToken ct)
    {
        var keys = new Dictionary<Guid, int>();
        await using var readKeys = new NpgsqlCommand("SELECT invocation_id,fairness_key::int FROM bifrost_allocation.intent", coordinator);
        await using var rows = await readKeys.ExecuteReaderAsync(ct);
        while (await rows.ReadAsync(ct))
        {
            keys.Add(rows.GetGuid(0), rows.GetInt32(1));
        }

        return keys;
    }

    private static async Task ExecuteDefaultDrainAsync(
        NpgsqlConnection coordinator,
        PostgresAllocator allocator,
        AllocationLimits limits,
        List<NpgsqlConnection> workers,
        Dictionary<Guid, int> keys,
        int jobs,
        bool indexed,
        int grants,
        int completions,
        string path,
        CancellationToken ct)
    {
        var settled = new HashSet<Guid>();
        long first = 0;
        int grantTx = 0;
        int completionTx = 0;
        long start = Stopwatch.GetTimestamp();
        while (settled.Count < jobs)
        {
            var (group, addedGrantTx) = await GrantWaveOfFourAsync(coordinator, allocator, limits, keys, settled.Count, grants, ct);
            grantTx += addedGrantTx;
            var leases = await ClaimWaveLeasesAsync(allocator, workers, group, ct);
            var times = await CompleteWaveLeasesAsync(allocator, workers, leases, completions, ct);
            if (first == 0) first = times.Min();
            completionTx += times.Length;
            foreach (var grant in group)
            {
                if (!settled.Add(grant.InvocationId))
                    throw new InvalidOperationException("Duplicate ticket");
            }

            if (settled.Count != jobs)
            {
                continue;
            }

            await VerifyAndWriteWaveCsvAsync(coordinator, path, jobs, indexed, grants, completions, grantTx, completionTx, start, first, times.Max(), ct);
        }
    }

    private static async Task<(List<AllocationReceipt> Group, int GrantTx)> GrantWaveOfFourAsync(
        NpgsqlConnection coordinator,
        PostgresAllocator allocator,
        AllocationLimits limits,
        Dictionary<Guid, int> keys,
        int settledCount,
        int grants,
        CancellationToken ct)
    {
        var group = new List<AllocationReceipt>(4);
        int grantTx = 0;
        while (group.Count < 4)
        {
            await using var tx = await coordinator.BeginTransactionAsync(ct);
            for (int i = 0; i < grants && group.Count < 4; i++)
            {
                var next = await allocator.GrantNextWorkflowAsync(tx, "pool", limits, AllowMaxLeaseAsync, ct);
                if (next.Result.Status != AdmissionStatus.Accepted) throw new InvalidOperationException("Expected an eligible grant");
                if (keys[next.Result.Receipt!.InvocationId] != (settledCount + group.Count) % 8)
                    throw new InvalidOperationException("A continuously eligible key lost its turn");
                group.Add(next.Result.Receipt);
            }

            await FencedCommit.CommitOnceAsync(tx, ct);
            grantTx++;
        }

        return (group, grantTx);
    }

    private static ValueTask<DateTimeOffset?> AllowMaxLeaseAsync(
        Bifrost.Execution.Continuation.DispatchAddress address,
        CancellationToken cancellationToken) =>
        ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue);

    private static Task<AllocationLease[]> ClaimWaveLeasesAsync(
        PostgresAllocator allocator,
        List<NpgsqlConnection> workers,
        List<AllocationReceipt> group,
        CancellationToken ct)
    {
        var tasks = new Task<AllocationLease>[group.Count];
        for (int i = 0; i < group.Count; i++)
        {
            tasks[i] = ClaimSingleLeaseAsync(allocator, workers[i], group[i].WorkId, ct);
        }

        return Task.WhenAll(tasks);
    }

    private static async Task<AllocationLease> ClaimSingleLeaseAsync(
        PostgresAllocator allocator,
        NpgsqlConnection worker,
        Guid workId,
        CancellationToken ct)
    {
        await using var tx = await worker.BeginTransactionAsync(ct);
        var lease = await allocator.ClaimAsync(tx, "tenant", workId, TimeSpan.FromMinutes(5), ct);
        await FencedCommit.CommitOnceAsync(tx, ct);
        return lease ?? throw new InvalidOperationException("Lease missing");
    }

    private static Task<long[]> CompleteWaveLeasesAsync(
        PostgresAllocator allocator,
        List<NpgsqlConnection> workers,
        AllocationLease[] leases,
        int completions,
        CancellationToken ct)
    {
        var chunks = leases.Chunk(completions).ToArray();
        var tasks = new Task<long>[chunks.Length];
        for (int i = 0; i < chunks.Length; i++)
        {
            tasks[i] = CompleteSingleChunkAsync(allocator, workers[i], chunks[i], ct);
        }

        return Task.WhenAll(tasks);
    }

    private static async Task<long> CompleteSingleChunkAsync(
        PostgresAllocator allocator,
        NpgsqlConnection worker,
        AllocationLease[] batch,
        CancellationToken ct)
    {
        await using var tx = await worker.BeginTransactionAsync(ct);
        foreach (var lease in batch)
        {
            var result = await allocator.CompleteAsync(tx, "tenant", lease.WorkId, lease.LeaseId, new(AllocationOutcomeKind.Succeeded, "done"), ct);
            if (result.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Completion missing");
        }

        await FencedCommit.CommitOnceAsync(tx, ct);
        return Stopwatch.GetTimestamp();
    }

    private static async Task VerifyAndWriteWaveCsvAsync(
        NpgsqlConnection coordinator,
        string path,
        int jobs,
        bool indexed,
        int grants,
        int completions,
        int grantTx,
        int completionTx,
        long start,
        long first,
        long last,
        CancellationToken ct)
    {
        double wall = Stopwatch.GetElapsedTime(start, last).TotalSeconds;
        double window = Stopwatch.GetElapsedTime(first, last).TotalSeconds;
        await using var verify = new NpgsqlCommand("""
            SELECT count(*) FILTER (WHERE outcome_kind IS NOT NULL),count(DISTINCT work_id),
                (SELECT count(*) FROM bifrost_allocation.workflow_pending),
                (SELECT extract(epoch FROM max(recorded_at)-min(recorded_at))::float8 FROM bifrost_allocation.outcome)
            FROM bifrost_allocation.intent
            """, coordinator);
        await using var row = await verify.ExecuteReaderAsync(ct);
        await row.ReadAsync(ct);
        if (row.GetInt64(0) != jobs || row.GetInt64(1) != jobs || row.GetInt64(2) != 0) throw new InvalidOperationException("Incomplete drain");
        await File.WriteAllTextAsync(path, FormattableString.Invariant($"{jobs},{indexed},{grants},{completions},{grantTx},{completionTx},{wall:F6},{jobs / wall:F3},{jobs / window:F3},{jobs / row.GetDouble(3):F3}\n"), ct);
    }
}
