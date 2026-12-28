using System.Diagnostics;
using System.Globalization;
using System.Runtime;

using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
int block = int.Parse(args[0], CultureInfo.InvariantCulture);
string mode = args.Length > 2 ? args[2] : "deep";
if (mode is not ("deep" or "shallow" or "matched" or "coordination" or "hot" or "multitenant" or "saturation" or "contended"))
    throw new ArgumentException("Use deep, shallow, matched, coordination, hot, multitenant, saturation or contended.", nameof(args));
bool shallow = mode == "shallow";
bool matched = mode == "matched";
bool coordination = mode == "coordination";
bool multitenant = mode == "multitenant";
bool saturation = mode == "saturation";
bool contended = mode == "contended";
if (GCSettings.IsServerGC || GCSettings.LatencyMode == GCLatencyMode.NoGCRegion)
    throw new InvalidOperationException("Use normal workstation GC");
int rounds = int.Parse(Environment.GetEnvironmentVariable("BIFROST_BENCH_ROUNDS") ?? "7", CultureInfo.InvariantCulture);
ArgumentOutOfRangeException.ThrowIfLessThan(rounds, 1);
using var output = new StreamWriter(args[1]);
if (contended)
{
    await RunContendedModeAsync(output, block, rounds);
    return;
}

if (multitenant)
{
    await RunMultitenantModeAsync(output, block, rounds);
    return;
}

if (saturation)
{
    await RunSaturationModeAsync(output, block, rounds);
    return;
}

int depth = shallow && args.Length == 4 ? int.Parse(args[3], CultureInfo.InvariantCulture) : 4;
ArgumentOutOfRangeException.ThrowIfLessThan(depth, 4);
int count = ResolveTrialCount(shallow, matched, depth);
output.WriteLine("block,round,workers,keys,policy,count,drain_ms,total_ms,entry_p95_ms,interactive_entry_p95_ms,submit_ms,join_setup_ms,submit_bytes,submit_gc_pause_ms,gen0,gen1,gen2,capacity,completion_p95_ms,drain_bytes,completed_work_items");
var cells = (from workers in new[] { 4, 16 }
             from policy in Enum.GetValues<Policy>()
             where !shallow || policy == Policy.KeyedRelaxed
             from keys in KeysForPolicy(shallow, policy)
             where mode != "hot" || (policy == Policy.KeyedRelaxed && keys == 1)
             where !coordination || (policy == Policy.Keyed && keys == 8)
             select (workers, policy, keys)).ToArray();
for (int round = 0; round < rounds; ++round)
{
    var orderedCells = Shuffle(cells, new Random(block * 1009 + round * 997));
    foreach (var (workers, policy, keys) in orderedCells)
    {
        var r = await Trial.Run(count, matched ? 4 : workers, keys, policy, (11 * block + round * 7) & 63, shallow, matched ? workers : 0, coordination);
        output.WriteLine($"{block},{round},{workers},{keys},{policy},{count},{r.Drain:F6},{r.Total:F6},{r.Entry:F6},{r.InteractiveEntry:F6},{r.Submit:F6},{r.JoinSetup:F6},{r.SubmitBytes},{r.Pause:F6},{r.Gen0},{r.Gen1},{r.Gen2},{(matched ? 4 : workers)},{r.CompletionP95:F6},{r.DrainBytes},{r.CompletedWorkItems}");
    }

    output.Flush();
}

static T[] Shuffle<T>(IEnumerable<T> items, Random random) =>
    items.OrderBy(_ => random.Next()).ToArray();

static int ResolveTrialCount(bool shallow, bool matched, int depth)
{
    if (shallow)
    {
        return checked(128 * depth);
    }

    return matched ? 64 : 65_536;
}

static int[] KeysForPolicy(bool shallow, Policy policy)
{
    if (shallow)
    {
        return [128];
    }

    return policy is Policy.Keyed or Policy.KeyedExact or Policy.KeyedRelaxed ? [1, 8] : [0];
}

static async Task RunContendedModeAsync(StreamWriter output, int block, int rounds)
{
    await output.WriteLineAsync("block,round,scenario,api,ordering,threads,workers,tenants,ops,elapsed_ms,ops_per_sec,allocated_bytes,bytes_per_op,completed_work_items");
    var scenarios = ContendedTrial.Scenarios;
    for (int round = 0; round < rounds; ++round)
    {
        var ordered = Shuffle(scenarios, new Random(block * 1009 + round * 997));
        foreach (var scenario in ordered)
        {
            var c = await ContendedTrial.Run(scenario);
            await output.WriteLineAsync($"{block},{round},{c.Scenario},{c.Api},{c.Ordering},{c.Threads},{c.Workers},{c.Tenants},{c.Ops},{c.ElapsedMs:F6},{c.OpsPerSec:F2},{c.AllocatedBytes},{c.BytesPerOp:F2},{c.CompletedWorkItems}");
        }

        await output.FlushAsync();
    }
}

static async Task RunMultitenantModeAsync(StreamWriter output, int block, int rounds)
{
    const int mtCount = 65_536;
    await output.WriteLineAsync("block,round,workers,tenants,keys,policy,count,drain_ms,total_ms,submit_ms,submit_bytes,drain_bytes,completed_work_items,gc_pause_ms,gen0,gen1,gen2");
    var mtCells = (from workers in new[] { 4, 16 }
                   from tenants in new[] { 1, 2, 8 }
                   from policy in new[] { Policy.Relaxed, Policy.KeyedRelaxed }
                   let keys = policy == Policy.KeyedRelaxed ? 8 : 0
                   select (workers, tenants, policy, keys)).ToArray();
    for (int round = 0; round < rounds; ++round)
    {
        var ordered = Shuffle(mtCells, new Random(block * 1009 + round * 997));
        foreach (var (workers, tenants, policy, keys) in ordered)
        {
            var r = await Trial.Run(mtCount, workers, keys, policy, (11 * block + round * 7) & 63, false, 0, true, tenants);
            await output.WriteLineAsync($"{block},{round},{workers},{tenants},{keys},{policy},{mtCount},{r.Drain:F6},{r.Total:F6},{r.Submit:F6},{r.SubmitBytes},{r.DrainBytes},{r.CompletedWorkItems},{r.Pause:F6},{r.Gen0},{r.Gen1},{r.Gen2}");
        }

        await output.FlushAsync();
    }
}

static async Task RunSaturationModeAsync(StreamWriter output, int block, int rounds)
{
    await output.WriteLineAsync("block,round,scenario,threads,ops,elapsed_ms,ops_per_sec,allocated_bytes,bytes_per_op,completed_work_items");
    var scenarios = new[]
    {
        "reject-keyed-ref-1t",
        "reject-keyed-struct-1t",
        "reject-keyed-ref-16t",
        "reject-keyed-struct-16t",
        "reject-watermark-1t",
        "wait-on-full-w8",
        "wait-on-full-w32",
        "wait-on-full-w64",
    };
    for (int round = 0; round < rounds; ++round)
    {
        var ordered = Shuffle(scenarios, new Random(block * 1009 + round * 997));
        foreach (var scenario in ordered)
        {
            var s = await SaturationTrial.Run(scenario);
            await output.WriteLineAsync($"{block},{round},{scenario},{s.Threads},{s.Ops},{s.ElapsedMs:F6},{s.OpsPerSec:F2},{s.AllocatedBytes},{s.BytesPerOp:F2},{s.CompletedWorkItems}");
        }

        await output.FlushAsync();
    }
}

enum Policy
{
    Fifo,
    Exact,
    Relaxed,
    Keyed,
    KeyedExact,
    KeyedRelaxed,
}

sealed record Work(int Id, string Key);
readonly record struct StructWork(int Id, string Key);
sealed record Timing(double Drain, double Total, double Entry, double InteractiveEntry, double Submit, double JoinSetup, long SubmitBytes, double Pause, int Gen0, int Gen1, int Gen2, double CompletionP95, long DrainBytes, long CompletedWorkItems);
sealed record SaturationTiming(int Threads, int Ops, double ElapsedMs, double OpsPerSec, long AllocatedBytes, double BytesPerOp, long CompletedWorkItems);
sealed record ContendedTiming(string Scenario, string Api, PoolOrdering Ordering, int Threads, int Workers, int Tenants, int Ops, double ElapsedMs, double OpsPerSec, long AllocatedBytes, double BytesPerOp, long CompletedWorkItems);
static class Trial
{
    private static int? ResolveRelaxedStripeCount(bool shallow, int clients, Policy policy)
    {
        if (shallow)
        {
            return 256;
        }

        return clients != 0 && policy is (Policy.Relaxed or Policy.KeyedRelaxed) ? 16 : null;
    }

    public static async Task<Timing> Run(int count, int workers, int keys, Policy policy, int offset, bool shallow, int clients, bool coordination, int tenants = 1)
    {
        var tenantNames = tenants == 1 ? ["tenant"] : Enumerable.Range(0, tenants).Select(i => $"tenant-{i}").ToArray();
        var keyNames = Enumerable.Range(0, Math.Max(1, keys)).Select(i => $"key-{i}").ToArray();
        var input = new LocalDispatchRequest<Work>[count];
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        for (int i = 0; i < count; i++)
        {
            var kind = (i % 7) switch { 0 => PoolWorkClass.Interactive, 1 => PoolWorkClass.Default, _ => PoolWorkClass.Batch };
            string tenantName = tenantNames[i % tenantNames.Length];
            string keyName = keyNames[(i / tenantNames.Length) % keyNames.Length];
            input[i] = new(tenantName, Guid.NewGuid(), new($"op-{i}"), deadline, new(i, keyName), kind);
        }

        static string SelectKey(Work item) => item.Key;
        var ordering = policy switch
        {
            Policy.Fifo => PoolOrdering.FirstInFirstOut,
            Policy.Exact => PoolOrdering.PoolWidePriority,
            Policy.Relaxed or Policy.KeyedRelaxed => PoolOrdering.TenantRotationRelaxedPriority,
            _ => PoolOrdering.TenantRotation,
        };
        var schema = new Schema<Work>("bench.item");
        var job = new TypedJob<Work, int>(new("dispatch", 1), schema, new("bench.result"));
        var pool = new PoolDefinition("work", ordering, count, workers, 1, count,
            FairnessKey: keys > 0 ? new("item.key", [schema.Id], PlatformSchemas.FairnessKey) : null);
        var definition = new ServiceDefinition("policy-comparison", 1, [pool],
            [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
                new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition).Service!;
        long release = 0;
        var stamps = new long[count];
        ValueTask<int> Handle(JobAttemptContext ctx, Work work, CancellationToken token)
        {
            if (clients != 0 || ((work.Id >> 3) & 63) == offset) stamps[work.Id] = Stopwatch.GetTimestamp();
            return ValueTask.FromResult(work.Id + 17);
        }

        var binding = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "bench.worker", Handle).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new()
            {
                Pending = count,
                PendingPerTenant = count,
                Concurrency = workers,
                InteractiveBoost = policy == Policy.Keyed ? TimeSpan.Zero : TimeSpan.FromMinutes(1),
                FairnessKey = keys > 0 ? new() { Pending = count, Concurrency = workers } : null,
                RelaxedStripeCount = ResolveRelaxedStripeCount(shallow, clients, policy),
            }
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null,
            keys > 0 ? [LocalFairnessBinding.Create(pool.Key, "item.key", schema, SelectKey)] : []);
        using var caller = new CancellationTokenSource();
        dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
        var receipts = new Task<int>[count];
        var pauses = GC.GetTotalPauseDuration();
        int gen0 = GC.CollectionCount(0), gen1 = GC.CollectionCount(1), gen2 = GC.CollectionCount(2);
        long beforeBytes = GC.GetAllocatedBytesForCurrentThread();
        long start = Stopwatch.GetTimestamp();
        for (int i = 0; i < count; i++)
        {
            var a = dispatcher.TryDispatch(job, input[i], caller.Token);
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Admission {i}: {a.Outcome}");
            receipts[i] = a.Ticket!.Completion;
        }

        long submitted = Stopwatch.GetTimestamp();
        long submitBytes = GC.GetAllocatedBytesForCurrentThread() - beforeBytes;
        var pause = GC.GetTotalPauseDuration() - pauses;
        gen0 = GC.CollectionCount(0) - gen0;
        gen1 = GC.CollectionCount(1) - gen1;
        gen2 = GC.CollectionCount(2) - gen2;
        long joinStart = Stopwatch.GetTimestamp();
        var observed = clients == 0 ? [] : new long[count];
        var all = clients == 0 ? Task.WhenAll(receipts) : Task.WhenAll(Enumerable.Range(0, clients).Select(ObserveAssignedAsync));
        long allocated = coordination ? GC.GetTotalAllocatedBytes(precise: true) : 0;
        long workItems = coordination ? ThreadPool.CompletedWorkItemCount : 0;
        release = Stopwatch.GetTimestamp();
        dispatcher.SetPoolConcurrencyTarget(pool.Key, workers);
        await all.WaitAsync(TimeSpan.FromMinutes(2));
        long end = clients == 0 ? Stopwatch.GetTimestamp() : observed.Max();
        long workItemDelta = coordination ? ThreadPool.CompletedWorkItemCount - workItems : 0;
        long drainBytes = coordination ? GC.GetTotalAllocatedBytes(precise: true) - allocated : 0;
        var latencies = new List<double>();
        var interactive = new List<double>();
        for (int i = 0; i < count; i++)
        {
            if (await receipts[i] != i + 17) throw new InvalidOperationException("Incorrect individual result.");
            if (clients == 0 && ((i >> 3) & 63) != offset) continue;
            if (stamps[i] < release || stamps[i] > end) throw new InvalidOperationException("Invalid sampled entry.");
            double ms = Stopwatch.GetElapsedTime(release, stamps[i]).TotalMilliseconds;
            latencies.Add(ms);
            if (input[i].Class == PoolWorkClass.Interactive) interactive.Add(ms);
        }

        static double P95(List<double> values)
        {
            values.Sort();
            return values[(int)Math.Ceiling(values.Count * .95) - 1];
        }

        return new(Stopwatch.GetElapsedTime(release, end).TotalMilliseconds, Stopwatch.GetElapsedTime(start, end).TotalMilliseconds,
            P95(latencies), P95(interactive), Stopwatch.GetElapsedTime(start, submitted).TotalMilliseconds,
            Stopwatch.GetElapsedTime(joinStart, release).TotalMilliseconds, submitBytes, pause.TotalMilliseconds, gen0, gen1, gen2,
            clients == 0 ? 0 : P95(observed.Select(stamp => Stopwatch.GetElapsedTime(release, stamp).TotalMilliseconds).ToList()),
            drainBytes, workItemDelta);

        async Task<int> ObserveAssignedAsync(int client)
        {
            for (int i = client; i < count; i += clients)
            {
                if (await receipts[i] != i + 17) throw new InvalidOperationException("Incorrect terminal outcome.");
                observed[i] = Stopwatch.GetTimestamp();
            }

            return client;
        }
    }
}

static class SaturationTrial
{
    private const int RejectionOps = 100_000;

    public static Task<SaturationTiming> Run(string scenario) => scenario switch
    {
        "reject-keyed-ref-1t" => MeasureRefRejection(threads: 1, watermark: false),
        "reject-keyed-ref-16t" => MeasureRefRejection(threads: 16, watermark: false),
        "reject-keyed-struct-1t" => MeasureStructRejection(threads: 1),
        "reject-keyed-struct-16t" => MeasureStructRejection(threads: 16),
        "reject-watermark-1t" => MeasureRefRejection(threads: 1, watermark: true),
        "wait-on-full-w8" => MeasureWaitOnFull(waiters: 8),
        "wait-on-full-w32" => MeasureWaitOnFull(waiters: 32),
        "wait-on-full-w64" => MeasureWaitOnFull(waiters: 64),
        _ => throw new ArgumentOutOfRangeException(nameof(scenario)),
    };

    private static async Task<SaturationTiming> MeasureRefRejection(int threads, bool watermark)
    {
        const int cap = 16;
        static string SelectKey(Work item) => item.Key;
        var schema = new Schema<Work>("bench.item");
        var job = new TypedJob<Work, int>(new("dispatch", 1), schema, new("bench.result"));
        var pool = new PoolDefinition("work", PoolOrdering.TenantRotationRelaxedPriority, cap, 4, 1, cap,
            FairnessKey: watermark ? null : new("item.key", [schema.Id], PlatformSchemas.FairnessKey));
        var definition = new ServiceDefinition("saturation-ref", 1, [pool],
            [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
                new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition).Service!;
        var binding = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "bench.worker", static (_, item, _) => ValueTask.FromResult(item.Id)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new()
            {
                Pending = cap,
                PendingPerTenant = cap,
                Concurrency = 4,
                InteractiveBoost = TimeSpan.FromMinutes(1),
                FairnessKey = watermark ? null : new() { Pending = cap, Concurrency = 4 },
                PriorityAdmission = watermark ? new() { Batch = 0.5, Default = 0.75, Interactive = 1.0 } : null,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null,
            watermark ? [] : [LocalFairnessBinding.Create(pool.Key, "item.key", schema, SelectKey)]);
        dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        int preload = watermark ? cap / 2 : cap;
        for (int i = 0; i < preload; ++i)
        {
            var a = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"fill-{i}"), deadline, new(i, "hot"), PoolWorkClass.Interactive));
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Preload failed: {a.Outcome}");
        }

        var expected = watermark ? LocalAdmissionOutcome.WatermarkExceeded : LocalAdmissionOutcome.PoolFull;
        var probe = new LocalDispatchRequest<Work>("tenant", Guid.NewGuid(), new("probe"), deadline, new(999, "hot"), PoolWorkClass.Batch);
        try
        {
            return await ExecuteRejectionProbe(threads, () =>
            {
                if (dispatcher.TryDispatch(job, probe).Outcome != expected)
                    throw new InvalidOperationException("Unexpected rejection outcome.");
            });
        }
        finally
        {
            await dispatcher.AbortAsync();
        }
    }

    private static async Task<SaturationTiming> MeasureStructRejection(int threads)
    {
        const int cap = 16;
        static string SelectKey(StructWork item) => item.Key;
        var schema = new Schema<StructWork>("bench.struct");
        var job = new TypedJob<StructWork, int>(new("dispatch", 1), schema, new("bench.result"));
        var pool = new PoolDefinition("work", PoolOrdering.TenantRotationRelaxedPriority, cap, 4, 1, cap,
            FairnessKey: new("item.key", [schema.Id], PlatformSchemas.FairnessKey));
        var definition = new ServiceDefinition("saturation-struct", 1, [pool],
            [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
                new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition).Service!;
        var binding = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "bench.worker", static (_, item, _) => ValueTask.FromResult(item.Id)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new()
            {
                Pending = cap,
                PendingPerTenant = cap,
                Concurrency = 4,
                InteractiveBoost = TimeSpan.FromMinutes(1),
                FairnessKey = new() { Pending = cap, Concurrency = 4 },
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null,
            [LocalFairnessBinding.Create(pool.Key, "item.key", schema, SelectKey)]);
        dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        for (int i = 0; i < cap; ++i)
        {
            var a = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"fill-{i}"), deadline, new(i, "hot"), PoolWorkClass.Interactive));
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Preload failed: {a.Outcome}");
        }

        var probe = new LocalDispatchRequest<StructWork>("tenant", Guid.NewGuid(), new("probe"), deadline, new(999, "hot"), PoolWorkClass.Batch);
        try
        {
            return await ExecuteRejectionProbe(threads, () =>
            {
                if (dispatcher.TryDispatch(job, probe).Outcome != LocalAdmissionOutcome.PoolFull)
                    throw new InvalidOperationException("Unexpected struct rejection outcome.");
            });
        }
        finally
        {
            await dispatcher.AbortAsync();
        }
    }

    private static async Task<SaturationTiming> ExecuteRejectionProbe(int threads, Action invoke)
    {
        if (threads == 1)
        {
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            long workBefore = ThreadPool.CompletedWorkItemCount;
            long start = Stopwatch.GetTimestamp();
            for (int i = 0; i < RejectionOps; ++i) invoke();
            double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            long alloc = GC.GetAllocatedBytesForCurrentThread() - allocBefore;
            long workItems = ThreadPool.CompletedWorkItemCount - workBefore;
            return new(1, RejectionOps, elapsedMs, RejectionOps / (elapsedMs / 1000.0), alloc, (double)alloc / RejectionOps, workItems);
        }

        int perThread = RejectionOps / threads;
        int totalOps = perThread * threads;
        using var ready = new CountdownEvent(threads);
        using var go = new ManualResetEventSlim();
        var workers = new Task<long>[threads];
        for (int t = 0; t < threads; t++)
        {
            workers[t] = StartRejectionWorker(ready, go, perThread, invoke);
        }

        ready.Wait();
        long mtWorkBefore = ThreadPool.CompletedWorkItemCount;
        long mtStart = Stopwatch.GetTimestamp();
        go.Set();
        var threadAllocs = await Task.WhenAll(workers);
        double mtElapsedMs = Stopwatch.GetElapsedTime(mtStart).TotalMilliseconds;
        long totalAlloc = threadAllocs.Sum();
        long mtWorkItems = ThreadPool.CompletedWorkItemCount - mtWorkBefore;
        return new(threads, totalOps, mtElapsedMs, totalOps / (mtElapsedMs / 1000.0), totalAlloc, (double)totalAlloc / totalOps, mtWorkItems);
    }

    private static Task<long> StartRejectionWorker(CountdownEvent ready, ManualResetEventSlim go, int perThread, Action invoke) =>
        Task.Factory.StartNew(() =>
        {
            ready.Signal();
            go.Wait();
            long threadAllocBefore = GC.GetAllocatedBytesForCurrentThread();
            for (int i = 0; i < perThread; ++i) invoke();
            return GC.GetAllocatedBytesForCurrentThread() - threadAllocBefore;
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    private static async Task<SaturationTiming> MeasureWaitOnFull(int waiters)
    {
        var schema = new Schema<int>("bench.int");
        var job = new TypedJob<int, int>(new("dispatch", 1), schema, new("bench.result"));
        var pool = new PoolDefinition("work", PoolOrdering.FirstInFirstOut, waiters, 4, 1, waiters);
        var definition = new ServiceDefinition("wait-on-full", 1, [pool],
            [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
                new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition).Service!;
        var binding = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "bench.worker", static (_, id, _) => ValueTask.FromResult(id + 1)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new()
            {
                Pending = waiters,
                PendingPerTenant = waiters,
                Concurrency = 4,
                InteractiveBoost = TimeSpan.Zero,
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null, []);
        dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        var initialTickets = new Task<int>[waiters];
        for (int i = 0; i < waiters; ++i)
        {
            var a = dispatcher.TryDispatch(job, new("tenant", Guid.NewGuid(), new($"init-{i}"), deadline, i));
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException("Initial fill failed.");
            initialTickets[i] = a.Ticket!.Completion;
        }

        var waiterRequests = Enumerable.Range(0, waiters)
            .Select(i => new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new($"wait-{i}"), deadline, waiters + i))
            .ToArray();
        using var waiterCts = new CancellationTokenSource();
        long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
        long workBefore = ThreadPool.CompletedWorkItemCount;
        long start = Stopwatch.GetTimestamp();
        var waitingTasks = new Task<LocalAdmission<int>>[waiters];
        for (int i = 0; i < waiters; ++i)
        {
            waitingTasks[i] = dispatcher.DispatchAsync(job, waiterRequests[i], waiterCts.Token).AsTask();
        }

        dispatcher.SetPoolConcurrencyTarget(pool.Key, 4);
        var admissions = await Task.WhenAll(waitingTasks);
#pragma warning disable VSTHRD003
        await Task.WhenAll(initialTickets);
        await Task.WhenAll(admissions.Select(a => a.Ticket!.Completion));
#pragma warning restore VSTHRD003
        double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        long alloc = GC.GetTotalAllocatedBytes(precise: true) - allocBefore;
        long workItems = ThreadPool.CompletedWorkItemCount - workBefore;
        return new(waiters, waiters, elapsedMs, waiters / (elapsedMs / 1000.0), alloc, (double)alloc / waiters, workItems);
    }
}

static class ContendedTrial
{
    private const int TotalOps = 32_768;

    public static readonly (string Name, bool UseValue)[] Scenarios =
    [
        ("direct-fifo-1t-w4-tn1", false),
        ("direct-fifo-1t-w4-tn1", true),
        ("direct-relaxed-1t-w4-tn1", false),
        ("direct-relaxed-1t-w4-tn1", true),
        ("direct-fifo-16t-w32-tn1", false),
        ("direct-fifo-16t-w32-tn1", true),
        ("direct-relaxed-16t-w32-tn1", false),
        ("direct-relaxed-16t-w32-tn1", true),
        ("direct-fifo-16t-w32-tn8", false),
        ("direct-fifo-16t-w32-tn8", true),
        ("direct-relaxed-16t-w32-tn8", false),
        ("direct-relaxed-16t-w32-tn8", true),
        ("queue-fifo-16t-w4-tn1", false),
        ("queue-fifo-16t-w4-tn1", true),
        ("queue-relaxed-16t-w4-tn1", false),
        ("queue-relaxed-16t-w4-tn1", true),
        ("queue-fifo-16t-w4-tn8", false),
        ("queue-fifo-16t-w4-tn8", true),
        ("queue-relaxed-16t-w4-tn8", false),
        ("queue-relaxed-16t-w4-tn8", true),
        ("queue-fifo-32t-w8-tn8", false),
        ("queue-fifo-32t-w8-tn8", true),
        ("queue-relaxed-32t-w8-tn8", false),
        ("queue-relaxed-32t-w8-tn8", true),
        ("window-fifo-16t-w4-tn8", false),
        ("window-fifo-16t-w4-tn8", true),
        ("window-relaxed-16t-w4-tn8", false),
        ("window-relaxed-16t-w4-tn8", true),
        ("slab-submit-fifo-1t", false),
        ("slab-submit-fifo-1t", true),
        ("slab-submit-relaxed-1t", false),
        ("slab-submit-relaxed-1t", true),
    ];

    public static Task<ContendedTiming> Run((string Name, bool UseValue) entry) => entry.Name switch
    {
        "direct-fifo-1t-w4-tn1" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 1, workers: 4, tenants: 1, burstQueue: false, windowSize: 0),
        "direct-relaxed-1t-w4-tn1" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 1, workers: 4, tenants: 1, burstQueue: false, windowSize: 0),
        "direct-fifo-16t-w32-tn1" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 16, workers: 32, tenants: 1, burstQueue: false, windowSize: 0),
        "direct-relaxed-16t-w32-tn1" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 16, workers: 32, tenants: 1, burstQueue: false, windowSize: 0),
        "direct-fifo-16t-w32-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 16, workers: 32, tenants: 8, burstQueue: false, windowSize: 0),
        "direct-relaxed-16t-w32-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 16, workers: 32, tenants: 8, burstQueue: false, windowSize: 0),
        "queue-fifo-16t-w4-tn1" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 16, workers: 4, tenants: 1, burstQueue: true, windowSize: 0),
        "queue-relaxed-16t-w4-tn1" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 16, workers: 4, tenants: 1, burstQueue: true, windowSize: 0),
        "queue-fifo-16t-w4-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 16, workers: 4, tenants: 8, burstQueue: true, windowSize: 0),
        "queue-relaxed-16t-w4-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 16, workers: 4, tenants: 8, burstQueue: true, windowSize: 0),
        "queue-fifo-32t-w8-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 32, workers: 8, tenants: 8, burstQueue: true, windowSize: 0),
        "queue-relaxed-32t-w8-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 32, workers: 8, tenants: 8, burstQueue: true, windowSize: 0),
        "window-fifo-16t-w4-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut, threads: 16, workers: 4, tenants: 8, burstQueue: false, windowSize: 32),
        "window-relaxed-16t-w4-tn8" => MeasureLiveAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority, threads: 16, workers: 4, tenants: 8, burstQueue: false, windowSize: 32),
        "slab-submit-fifo-1t" => MeasureProducerSlabSubmitAsync(entry.Name, entry.UseValue, PoolOrdering.FirstInFirstOut),
        "slab-submit-relaxed-1t" => MeasureProducerSlabSubmitAsync(entry.Name, entry.UseValue, PoolOrdering.TenantRotationRelaxedPriority),
        _ => throw new ArgumentOutOfRangeException(nameof(entry)),
    };

    private static void SubmitSlabBatch(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        bool useValue,
        ValueTask<int>[] valBuf,
        Task<int>[] taskBuf)
    {
        if (useValue)
        {
            for (int i = 0; i < requests.Length; i++)
            {
                valBuf[i] = dispatcher.TryDispatchValue(job, requests[i]).Ticket.Completion;
            }

            return;
        }

        for (int i = 0; i < requests.Length; i++)
        {
            taskBuf[i] = dispatcher.TryDispatch(job, requests[i]).Ticket!.Completion;
        }
    }

    private static async Task DrainSlabBatchAsync(
        bool useValue,
        ValueTask<int>[] valBuf,
        Task<int>[] taskBuf,
        string mismatchMessage)
    {
        for (int i = 0; i < valBuf.Length; i++)
        {
#pragma warning disable VSTHRD003
            int res = useValue ? await valBuf[i] : await taskBuf[i];
#pragma warning restore VSTHRD003
            if (res != i + 17) throw new InvalidOperationException(mismatchMessage);
        }
    }

    private static async Task<ContendedTiming> MeasureProducerSlabSubmitAsync(string scenario, bool useValue, PoolOrdering ordering)
    {
        const int batch = 16;
        const int batches = TotalOps / batch;
        int ops = batches * batch;
        string api = useValue ? "ValueTask" : "Task";
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        var requests = Enumerable.Range(0, batch)
            .Select(i => new LocalDispatchRequest<int>("tenant", Guid.NewGuid(), new($"op-{i}"), deadline, i))
            .ToArray();
        var schema = new Schema<int>("bench.int");
        var job = new TypedJob<int, int>(new("dispatch", 1), schema, new("bench.result"));
        var pool = new PoolDefinition("work", ordering, batch, 4, 1, batch);
        var definition = new ServiceDefinition("slab-submit", 1, [pool],
            [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
                new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition).Service!;
        var binding = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "bench.worker", static (_, id, _) => ValueTask.FromResult(id + 17)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new()
            {
                Pending = batch,
                PendingPerTenant = batch,
                Concurrency = 4,
                InteractiveBoost = ordering == PoolOrdering.FirstInFirstOut ? TimeSpan.Zero : TimeSpan.FromMinutes(1),
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null, []);

        var taskBuf = new Task<int>[batch];
        var valBuf = new ValueTask<int>[batch];
        for (int w = 0; w < 16; w++)
        {
            dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
            SubmitSlabBatch(dispatcher, job, requests, useValue, valBuf, taskBuf);
            dispatcher.SetPoolConcurrencyTarget(pool.Key, 4);
            await DrainSlabBatchAsync(useValue, valBuf, taskBuf, "Warmup mismatch.");
        }

        long totalSubmitBytes = 0;
        long totalSubmitTicks = 0;
        long workBefore = ThreadPool.CompletedWorkItemCount;
        for (int b = 0; b < batches; b++)
        {
            dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
            SpinWait spinWait = default;
            while (dispatcher.FindPoolHealth(pool.Key)?.Concurrency.Active > 0)
            {
                spinWait.SpinOnce();
            }

            long beforeThread = GC.GetAllocatedBytesForCurrentThread();
            long t0 = Stopwatch.GetTimestamp();
            SubmitSlabBatch(dispatcher, job, requests, useValue, valBuf, taskBuf);
            totalSubmitTicks += Stopwatch.GetTimestamp() - t0;
            totalSubmitBytes += GC.GetAllocatedBytesForCurrentThread() - beforeThread;
            dispatcher.SetPoolConcurrencyTarget(pool.Key, 4);
            await DrainSlabBatchAsync(useValue, valBuf, taskBuf, "Batch mismatch.");
        }

        double submitMs = totalSubmitTicks * 1000.0 / Stopwatch.Frequency;
        long workItems = ThreadPool.CompletedWorkItemCount - workBefore;
        return new(scenario, api, ordering, 1, 4, 1, ops, submitMs, ops / (submitMs / 1000.0), totalSubmitBytes, (double)totalSubmitBytes / ops, workItems);
    }

    private static async Task RunWarmupRangeAsync(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        bool useValue,
        int warmupCount)
    {
        for (int w = 0; w < warmupCount; w++)
        {
            if (useValue)
            {
                var warm = dispatcher.TryDispatchValue(job, requests[w]);
                if (await warm.Ticket.Completion != w + 17)
                    throw new InvalidOperationException("Warmup value mismatch.");
                continue;
            }

            var warmTask = dispatcher.TryDispatch(job, requests[w]);
#pragma warning disable VSTHRD003
            if (await warmTask.Ticket!.Completion != w + 17)
#pragma warning restore VSTHRD003
                throw new InvalidOperationException("Warmup mismatch.");
        }
    }

    private static async Task RunDirectRangeAsync(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        bool useValue,
        int startIdx,
        int endIdx)
    {
        if (useValue)
        {
            for (int i = startIdx; i < endIdx; i++)
            {
                var a = dispatcher.TryDispatchValue(job, requests[i]);
                if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Rejected: {a.Outcome}");
                if (await a.Ticket.Completion != i + 17) throw new InvalidOperationException("Result mismatch.");
            }

            return;
        }

        for (int i = startIdx; i < endIdx; i++)
        {
            var a = dispatcher.TryDispatch(job, requests[i]);
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Rejected: {a.Outcome}");
#pragma warning disable VSTHRD003
            if (await a.Ticket!.Completion != i + 17) throw new InvalidOperationException("Result mismatch.");
#pragma warning restore VSTHRD003
        }
    }

    private static void RunBurstRange(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        bool useValue,
        ValueTask<int>[]? valueTickets,
        Task<int>[]? tickets,
        int startIdx,
        int endIdx)
    {
        if (useValue)
        {
            var target = valueTickets ?? throw new InvalidOperationException("Missing value tickets.");
            for (int i = startIdx; i < endIdx; i++)
            {
                var a = dispatcher.TryDispatchValue(job, requests[i]);
                if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Rejected: {a.Outcome}");
                target[i] = a.Ticket.Completion;
            }

            return;
        }

        var taskTarget = tickets ?? throw new InvalidOperationException("Missing task tickets.");
        for (int i = startIdx; i < endIdx; i++)
        {
            var a = dispatcher.TryDispatch(job, requests[i]);
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Rejected: {a.Outcome}");
            taskTarget[i] = a.Ticket!.Completion;
        }
    }

    private static async Task RunWindowRangeValueAsync(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        (int Expected, ValueTask<int> Task)[] valueWindow,
        int windowSize,
        int startIdx,
        int endIdx)
    {
        int wMask = windowSize - 1;
        int countInWindow = 0;
        int head = 0;
        for (int i = startIdx; i < endIdx; i++)
        {
            if (countInWindow == windowSize)
            {
                var oldest = valueWindow[head];
                if (await oldest.Task != oldest.Expected)
                    throw new InvalidOperationException("Window value mismatch.");
                head = (head + 1) & wMask;
                --countInWindow;
            }

            var a = dispatcher.TryDispatchValue(job, requests[i]);
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Rejected: {a.Outcome}");
            valueWindow[(head + countInWindow) & wMask] = (i + 17, a.Ticket.Completion);
            ++countInWindow;
        }

        for (int k = 0; k < countInWindow; k++)
        {
            var item = valueWindow[(head + k) & wMask];
            if (await item.Task != item.Expected)
                throw new InvalidOperationException("Window drain mismatch.");
        }
    }

    private static async Task RunWindowRangeTaskAsync(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        (int Expected, Task<int> Task)[] taskWindow,
        int windowSize,
        int startIdx,
        int endIdx)
    {
        int wMask = windowSize - 1;
        int countInWindow = 0;
        int head = 0;
        for (int i = startIdx; i < endIdx; i++)
        {
            if (countInWindow == windowSize)
            {
                var oldest = taskWindow[head];
#pragma warning disable VSTHRD003
                if (await oldest.Task != oldest.Expected)
#pragma warning restore VSTHRD003
                    throw new InvalidOperationException("Window task mismatch.");
                head = (head + 1) & wMask;
                --countInWindow;
            }

            var a = dispatcher.TryDispatch(job, requests[i]);
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Rejected: {a.Outcome}");
            taskWindow[(head + countInWindow) & wMask] = (i + 17, a.Ticket!.Completion);
            ++countInWindow;
        }

        for (int k = 0; k < countInWindow; k++)
        {
            var item = taskWindow[(head + k) & wMask];
#pragma warning disable VSTHRD003
            if (await item.Task != item.Expected)
#pragma warning restore VSTHRD003
                throw new InvalidOperationException("Window drain mismatch.");
        }
    }

    private static Task StartLiveProducer(
        LocalDispatcher dispatcher,
        TypedJob<int, int> job,
        LocalDispatchRequest<int>[] requests,
        bool useValue,
        bool burstQueue,
        int windowSize,
        ValueTask<int>[]? valueTickets,
        Task<int>[]? tickets,
        CountdownEvent ready,
        ManualResetEventSlim go,
        int threadIndex,
        int perThread) =>
        Task.Factory.StartNew(async () =>
        {
            int startIdx = threadIndex * perThread;
            int endIdx = startIdx + perThread;
            var valueWindow = windowSize > 0 && useValue ? new (int Expected, ValueTask<int> Task)[windowSize] : null;
            var taskWindow = windowSize > 0 && !useValue ? new (int Expected, Task<int> Task)[windowSize] : null;
            ready.Signal();
            go.Wait();
            if (burstQueue)
            {
                RunBurstRange(dispatcher, job, requests, useValue, valueTickets, tickets, startIdx, endIdx);
                return;
            }

            if (windowSize > 0)
            {
                if (useValue)
                {
                    await RunWindowRangeValueAsync(dispatcher, job, requests, valueWindow!, windowSize, startIdx, endIdx);
                    return;
                }

                await RunWindowRangeTaskAsync(dispatcher, job, requests, taskWindow!, windowSize, startIdx, endIdx);
                return;
            }

            await RunDirectRangeAsync(dispatcher, job, requests, useValue, startIdx, endIdx);
        }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    private static async Task AwaitBurstCompletionAsync(
        bool useValue,
        int ops,
        ValueTask<int>[]? valueTickets,
        Task<int>[]? tickets)
    {
        if (useValue)
        {
            var target = valueTickets ?? throw new InvalidOperationException("Missing value tickets.");
            for (int i = 0; i < ops; i++)
            {
                if (await target[i] != i + 17)
                    throw new InvalidOperationException("Burst value result mismatch.");
            }

            return;
        }

        var taskTarget = tickets ?? throw new InvalidOperationException("Missing task tickets.");
        for (int i = 0; i < ops; i++)
        {
#pragma warning disable VSTHRD003
            if (await taskTarget[i] != i + 17)
#pragma warning restore VSTHRD003
                throw new InvalidOperationException("Burst result mismatch.");
        }
    }

    private static async Task<ContendedTiming> MeasureLiveAsync(string scenario, bool useValue, PoolOrdering ordering, int threads, int workers, int tenants, bool burstQueue, int windowSize)
    {
        string api = useValue ? "ValueTask" : "Task";
        int perThread = TotalOps / threads;
        int ops = perThread * threads;
        var tenantNames = tenants == 1 ? ["tenant"] : Enumerable.Range(0, tenants).Select(i => $"tenant-{i}").ToArray();
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        var requests = new LocalDispatchRequest<int>[ops];
        for (int i = 0; i < ops; i++)
        {
            var kind = (i % 7) switch { 0 => PoolWorkClass.Interactive, 1 => PoolWorkClass.Default, _ => PoolWorkClass.Batch };
            requests[i] = new(tenantNames[i % tenantNames.Length], Guid.NewGuid(), new($"op-{i}"), deadline, i, kind);
        }

        var schema = new Schema<int>("bench.int");
        var job = new TypedJob<int, int>(new("dispatch", 1), schema, new("bench.result"));
        var pool = new PoolDefinition("work", ordering, ops, workers, 1, ops);
        var definition = new ServiceDefinition("contended-live", 1, [pool],
            [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
                new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
        var compiled = ServiceCompiler.Compile(definition).Service!;
        var binding = new WorkerBindings(compiled.Worker, compiled.Digest)
            .Bind(job, "bench.worker", static (_, id, _) => ValueTask.FromResult(id + 17)).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new()
            {
                Pending = ops,
                PendingPerTenant = ops,
                Concurrency = workers,
                InteractiveBoost = ordering == PoolOrdering.FirstInFirstOut ? TimeSpan.Zero : TimeSpan.FromMinutes(1),
            },
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null, []);

        await RunWarmupRangeAsync(dispatcher, job, requests, useValue, Math.Min(1024, ops));

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        if (!burstQueue && windowSize == 0 && threads == 1)
        {
            long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
            long workBefore = ThreadPool.CompletedWorkItemCount;
            long start = Stopwatch.GetTimestamp();
            await RunDirectRangeAsync(dispatcher, job, requests, useValue, 0, ops);
            double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
            long alloc = GC.GetTotalAllocatedBytes(precise: true) - allocBefore;
            long workItems = ThreadPool.CompletedWorkItemCount - workBefore;
            return new(scenario, api, ordering, threads, workers, tenants, ops, elapsedMs, ops / (elapsedMs / 1000.0), alloc, (double)alloc / ops, workItems);
        }

        using var ready = new CountdownEvent(threads);
        using var go = new ManualResetEventSlim();
        var tickets = burstQueue && !useValue ? new Task<int>[ops] : null;
        var valueTickets = burstQueue && useValue ? new ValueTask<int>[ops] : null;
        var producerTasks = new Task[threads];
        for (int t = 0; t < threads; t++)
        {
            producerTasks[t] = StartLiveProducer(dispatcher, job, requests, useValue, burstQueue, windowSize, valueTickets, tickets, ready, go, t, perThread);
        }

        ready.Wait();
        long mtAllocBefore = GC.GetTotalAllocatedBytes(precise: true);
        long mtWorkBefore = ThreadPool.CompletedWorkItemCount;
        long mtStart = Stopwatch.GetTimestamp();
        go.Set();
        await Task.WhenAll(producerTasks);
        if (burstQueue)
        {
            await AwaitBurstCompletionAsync(useValue, ops, valueTickets, tickets);
        }

        double mtElapsedMs = Stopwatch.GetElapsedTime(mtStart).TotalMilliseconds;
        long mtAlloc = GC.GetTotalAllocatedBytes(precise: true) - mtAllocBefore;
        long mtWorkItems = ThreadPool.CompletedWorkItemCount - mtWorkBefore;
        return new(scenario, api, ordering, threads, workers, tenants, ops, mtElapsedMs, ops / (mtElapsedMs / 1000.0), mtAlloc, (double)mtAlloc / ops, mtWorkItems);
    }
}
