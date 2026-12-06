using System.Diagnostics;
using System.Globalization;

using Npgsql;

using Strategos.Builders;
using Strategos.Durable.Allocation;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

namespace Strategos.Durable.Tests;

/// <summary>Opt-in burst drain measurement using the production dispatcher and workflow allocator.</summary>
public sealed partial class KeyedDispatchBenchmark
{
    private const int Jobs = 64;
    private const int Workers = 4;
    private const int Stripes = 16;

    [Test]
    [BenchmarkRequested]
    public async Task MeasureKeyedDispatch()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(20));
        var ct = timeout.Token;
        await using var source = NpgsqlDataSource.Create(Environment.GetEnvironmentVariable("STRATEGOS_ALLOCATION_TEST_CONN")
            ?? throw new InvalidOperationException("Supply a disposable benchmark database."));
        var allocator = new PostgresAllocator();
        await using (var connection = await source.OpenConnectionAsync(ct))
        await using (var tx = await connection.BeginTransactionAsync(ct))
        {
            await allocator.InitializeAsync(tx, ct);
            await tx.CommitAsync(ct);
        }

        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_KEYED_BENCHMARK_CSV")!);
        await output.WriteLineAsync("backend,round,keys,policy,jobs,dispatches_per_s,p50_ms,p95_ms,attempts_per_dispatch");
        foreach (bool postgres in new[] { false, true })
        {
            for (int round = 0; round <= 8; round++)
            {
                foreach (int keys in round % 4 < 2 ? new[] { 1, 8 } : [8, 1])
                {
                    foreach (bool relaxed in round % 2 == 0 ? new[] { false, true } : [true, false])
                    {
                        var samples = new List<double>();
                        double elapsed = 0;
                        int attempts = 0;
                        for (int burst = 0; burst < (postgres ? 1 : 32); burst++)
                        {
                            var result = postgres
                                ? await MeasurePostgresAsync(source, allocator, keys, relaxed, ct)
                                : await MeasureLocalAsync(keys, relaxed, ct);
                            elapsed += result.Latency.Max();
                            samples.AddRange(result.Latency);
                            attempts += result.Attempts;
                        }

                        if (round == 0) continue;
                        samples.Sort();
                        var backend = postgres ? "postgres" : "memory";
                        var policy = relaxed ? "relaxed" : "exact";
                        var row = FormattableString.Invariant($"{backend},{round},{keys},{policy},{samples.Count},{1000 * samples.Count / elapsed:F3},{samples[(samples.Count - 1) / 2]:F6},{samples[(int)Math.Ceiling(0.95 * samples.Count) - 1]:F6},{(double)attempts / samples.Count:F3}");
                        await output.WriteLineAsync(row.AsMemory(), ct);
                        await output.FlushAsync(ct);
                    }
                }
            }
        }
    }

    [Test]
    [BenchmarkRequested]
    public async Task MeasureConcurrentKeyedDispatch()
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_KEYED_BENCHMARK_CSV")!);
        await output.WriteLineAsync("round,workers,keys,policy,depth,jobs,dispatches_per_s,p50_ms,p95_ms");
        string[] policies = ["exact", "relaxed", "concurrent-relaxed"];
        for (int round = 0; round <= 12; round++)
        {
            foreach (int workers in round % 2 == 0 ? new[] { 4, 16 } : [16, 4])
            {
                foreach (int keys in round % 4 < 2 ? new[] { 1, 8 } : [8, 1])
                {
                    for (int i = 0; i < policies.Length; i++)
                    {
                        string policy = policies[(round + i) % policies.Length];
                        foreach (int depth in new[] { 64, 1024 })
                        {
                            var samples = new List<double>();
                            double elapsed = 0;
                            for (int burst = 0; burst < 2048 / depth; burst++)
                            {
                                var result = await MeasureLocalAsync(keys, policy != "exact", timeout.Token, workers, policy == "concurrent-relaxed", depth);
                                elapsed += result.Latency.Max();
                                samples.AddRange(result.Latency);
                            }

                            if (round == 0) continue;
                            samples.Sort();
                            await output.WriteLineAsync(FormattableString.Invariant($"{round},{workers},{keys},{policy},{depth},{samples.Count},{1000 * samples.Count / elapsed:F3},{samples[(samples.Count - 1) / 2]:F6},{samples[(int)Math.Ceiling(0.95 * samples.Count) - 1]:F6}"));
                        }
                    }
                }
            }
        }
    }

    private static async Task<Burst> MeasureLocalAsync(int keys, bool relaxed, CancellationToken ct, int workers = Workers, bool concurrent = false, int depth = Jobs, int stripes = Stripes)
    {
        var definition = Service.Create("keyed-benchmark");
        var schema = new Schema<Item>("benchmark.item");
        var pool = definition.Pool("work").PendingCapacity(depth, 1, depth).PerTenantConcurrency(workers)
            .OrderBy(relaxed ? PoolOrdering.TenantRotationRelaxedPriority : PoolOrdering.TenantRotation);
        if (keys > 0) pool.FairnessKey("item.key", schema, KeyOf);
        var job = TypedJob<Item, int>.From(definition.Job("dispatch", 1, schema, new Schema<int>("benchmark.result")).In(pool).Handler("benchmark.worker"));
        var service = ServiceCompiler.Compile(definition.Build()).Service!;
        long start = 0;
        var latency = new double[depth];
        var worker = new WorkerBindings(service.Worker, service.Digest).Bind(job, "benchmark.worker", (_, item, _) =>
        {
            latency[item.Index] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            return ValueTask.FromResult(item.Index);
        }).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new(depth, depth, workers, TimeSpan.FromMinutes(1))
            {
                FairnessKey = keys > 0 ? new(depth, workers) : null,
                RelaxedStripeCount = relaxed ? stripes : null,
                UseConcurrentKeyedDequeue = concurrent,
            },
        };
        await using var dispatcher = new LocalDispatcher(service.Dispatcher, worker, service.Digest, limits, null, null, null,
            keys > 0 ? [LocalFairnessBinding.Create(pool.Key, "item.key", schema, KeyOf)] : []);
        dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
        var tasks = new Task<int>[depth];
        var deadline = DateTimeOffset.UtcNow.AddMinutes(5);
        for (int i = 0; i < depth; i++)
        {
            var item = CreateItem(i, Math.Max(1, keys));
            tasks[i] = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"op-{i}"), deadline, item, ClassOf(i)), ct).Ticket!.Completion;
        }

        start = Stopwatch.GetTimestamp();
        dispatcher.SetPoolConcurrencyTarget(pool.Key, workers);
        await Task.WhenAll(tasks).WaitAsync(ct);
        return new(latency, depth);
    }

    private static async Task<Burst> MeasurePostgresAsync(NpgsqlDataSource source, PostgresAllocator allocator, int keys, bool relaxed, CancellationToken ct, int clientCount = Workers)
    {
        string pool = Guid.NewGuid().ToString("N");
        var limits = new AllocationLimits(Workers, Workers)
        {
            FairnessKey = new(Jobs, Workers),
            RelaxedPriority = relaxed ? new(Workers, Stripes) : null,
            VirtualPriority = new(TimeSpan.FromMinutes(1), TimeSpan.Zero),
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
                    FairnessKey = CreateItem(i, keys).Key,
                    WorkClass = ClassOf(i),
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

    private static Item CreateItem(int i, int keys) => new(i, (i % keys).ToString(CultureInfo.InvariantCulture));

    private static string KeyOf(Item item) => item.Key;

    private static PoolWorkClass ClassOf(int i) => (i + i / 8) % 4 == 0 ? PoolWorkClass.Interactive : PoolWorkClass.Batch;

    private sealed record Item(int Index, string Key);

    private sealed record Burst(double[] Latency, int Attempts);

    internal sealed class BenchmarkRequestedAttribute() : SkipAttribute("Set BIFROST_KEYED_BENCHMARK_CSV to run the benchmark.")
    {
        public override Task<bool> ShouldSkip(TestRegisteredContext context) =>
            Task.FromResult(string.IsNullOrWhiteSpace(Environment.GetEnvironmentVariable("BIFROST_KEYED_BENCHMARK_CSV")));
    }
}
