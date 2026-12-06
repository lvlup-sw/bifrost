using System.Diagnostics;
using Npgsql;
using Strategos.Durable.Allocation;

namespace Strategos.Durable.Tests;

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
        var settings = new NpgsqlConnectionStringBuilder(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN"));
        string workload = settings.Database!;
        settings.Database = workload + "_warm";
        await RunAsync(settings, 200, indexed, grants, completions, path + ".warm", ct);
        settings.Database = workload;
        await RunAsync(settings, jobs, indexed, grants, completions, path, ct);
    }

    private static async Task RunAsync(NpgsqlConnectionStringBuilder settings, int jobs, bool indexed,
        int grants, int completions, string path, CancellationToken ct)
    {
        await using var source = NpgsqlDataSource.Create(settings.ConnectionString);
        await using var coordinator = await source.OpenConnectionAsync(ct);
        var allocator = new PostgresAllocator();
        var limits = new AllocationLimits(4, 4) { FairnessKey = new(jobs, 1), RelaxedPriority = new(4, 4) };
        await using (var tx = await coordinator.BeginTransactionAsync(ct))
        {
            await allocator.InitializeAsync(tx, ct);
            if (indexed) await new NpgsqlCommand(await File.ReadAllTextAsync(Environment.GetEnvironmentVariable("BENCH_SCHEMA")!, ct), coordinator, tx).ExecuteNonQueryAsync(ct);
            await allocator.SetGenerationAsync(tx, "tenant", "scope", 1, ct);
            var sample = new AllocationRequest("tenant", "scope", 1, Guid.NewGuid(), "pool", "0", "{}", DateTimeOffset.UtcNow.AddDays(1)) { FairnessKey = "0" };
            if (await allocator.RecordWorkflowIntentAsync(tx, sample, new(jobs, jobs), 0, limits, ct) != IntentStatus.Recorded) throw new InvalidOperationException("Seed rejected");
            await using var seed = new NpgsqlCommand("""
                INSERT INTO strategos_allocation.intent (tenant,invocation_id,scope,generation,pool,operation_key,request_fingerprint,payload,deadline,fairness_key)
                SELECT tenant,gen_random_uuid(),scope,generation,pool,n::text,request_fingerprint,payload,deadline,(n%8)::text
                FROM strategos_allocation.intent CROSS JOIN generate_series(1,$1-1) n WHERE operation_key='0';
                """, coordinator, tx);
            seed.Parameters.AddWithValue(jobs);
            await seed.ExecuteNonQueryAsync(ct);
            await new NpgsqlCommand("""
                INSERT INTO strategos_allocation.workflow_pending(tenant,invocation_id,pool,priority)
                SELECT tenant,invocation_id,pool,0 FROM strategos_allocation.intent WHERE operation_key!='0' ORDER BY operation_key::int;
                ANALYZE strategos_allocation.intent; ANALYZE strategos_allocation.workflow_pending;
                """, coordinator, tx).ExecuteNonQueryAsync(ct);
            await tx.CommitAsync(ct);
        }

        if (indexed)
        {
            await using var reader = await new NpgsqlCommand("SELECT position,bench_stripe FROM strategos_allocation.workflow_pending", coordinator).ExecuteReaderAsync(ct);
            var topology = limits.RelaxedPriority!.Bind();
            while (await reader.ReadAsync(ct))
                if (topology.GetStripe(reader.GetInt64(0)) != reader.GetInt32(1)) throw new InvalidOperationException("Stripe mismatch");
        }

        var keys = new Dictionary<Guid, int>();
        await using (var readKeys = new NpgsqlCommand("SELECT invocation_id,fairness_key::int FROM strategos_allocation.intent", coordinator))
        await using (var rows = await readKeys.ExecuteReaderAsync(ct))
        {
            while (await rows.ReadAsync(ct)) keys.Add(rows.GetGuid(0), rows.GetInt32(1));
        }

        if (Environment.GetEnvironmentVariable("BENCH_MODE") is "wave" or "refill" or "fused" or "sql" or "handoff" or "front" or "fronthandoff")
        {
            await DrainSlotsAsync(source, coordinator, allocator, limits, jobs, keys, path, ct);
            return;
        }

        var workers = new List<NpgsqlConnection>();
        var settled = new HashSet<Guid>();
        long first = 0;
        int grantTx = 0;
        int completionTx = 0;
        try
        {
            for (int i = 0; i < 4; i++) workers.Add(await source.OpenConnectionAsync(ct));
            long start = Stopwatch.GetTimestamp();
            while (settled.Count < jobs)
            {
                var group = new List<AllocationReceipt>(4);
                while (group.Count < 4)
                {
                    await using var tx = await coordinator.BeginTransactionAsync(ct);
                    for (int i = 0; i < grants && group.Count < 4; i++)
                    {
                        var next = await allocator.GrantNextWorkflowAsync(tx, "pool", limits, static (_, _) => ValueTask.FromResult<DateTimeOffset?>(DateTimeOffset.MaxValue), ct);
                        if (next.Result.Status != AdmissionStatus.Accepted) throw new InvalidOperationException("Expected an eligible grant");
                        if (keys[next.Result.Receipt!.InvocationId] != (settled.Count + group.Count) % 8)
                            throw new InvalidOperationException("A continuously eligible key lost its turn");
                        group.Add(next.Result.Receipt);
                    }

                    await tx.CommitAsync(ct);
                    grantTx++;
                }

                var leases = await Task.WhenAll(group.Select(async (grant, i) =>
                {
                    await using var tx = await workers[i].BeginTransactionAsync(ct);
                    var lease = await allocator.ClaimAsync(tx, "tenant", grant.WorkId, TimeSpan.FromMinutes(5), ct);
                    await tx.CommitAsync(ct);
                    return lease ?? throw new InvalidOperationException("Lease missing");
                }));
                var times = await Task.WhenAll(leases.Chunk(completions).Select(async (batch, i) =>
                {
                    await using var tx = await workers[i].BeginTransactionAsync(ct);
                    foreach (var lease in batch)
                    {
                        var result = await allocator.CompleteAsync(tx, "tenant", lease.WorkId, lease.LeaseId, new(AllocationOutcomeKind.Succeeded, "done"), ct);
                        if (result.Status != OutcomeStatus.Applied) throw new InvalidOperationException("Completion missing");
                    }

                    await tx.CommitAsync(ct);
                    return Stopwatch.GetTimestamp();
                }));
                if (first == 0) first = times.Min();
                completionTx += times.Length;
                foreach (var grant in group)
                    if (!settled.Add(grant.InvocationId)) throw new InvalidOperationException("Duplicate ticket");
                if (settled.Count == jobs)
                {
                    double wall = Stopwatch.GetElapsedTime(start, times.Max()).TotalSeconds;
                    double window = Stopwatch.GetElapsedTime(first, times.Max()).TotalSeconds;
                    await using var verify = new NpgsqlCommand("""
                        SELECT count(*) FILTER (WHERE outcome_kind IS NOT NULL),count(DISTINCT work_id),
                            (SELECT count(*) FROM strategos_allocation.workflow_pending),
                            (SELECT extract(epoch FROM max(recorded_at)-min(recorded_at))::float8 FROM strategos_allocation.outcome)
                        FROM strategos_allocation.intent
                        """, coordinator);
                    await using var row = await verify.ExecuteReaderAsync(ct);
                    await row.ReadAsync(ct);
                    if (row.GetInt64(0) != jobs || row.GetInt64(1) != jobs || row.GetInt64(2) != 0) throw new InvalidOperationException("Incomplete drain");
                    await File.WriteAllTextAsync(path, FormattableString.Invariant($"{jobs},{indexed},{grants},{completions},{grantTx},{completionTx},{wall:F6},{jobs / wall:F3},{jobs / window:F3},{jobs / row.GetDouble(3):F3}\n"), ct);
                }
            }
        }
        finally
        {
            foreach (var worker in workers) await worker.DisposeAsync();
        }
    }
}
