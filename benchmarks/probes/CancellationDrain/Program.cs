using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using Bifrost.Concurrency;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

const int count = 65_536;
CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
int block = int.Parse(args[0], CultureInfo.InvariantCulture), rounds = int.Parse(args[1], CultureInfo.InvariantCulture);
string label = args[2];
bool activeCancellation = args.Length >= 4 && args[3] == "active";
bool contendedCancellation = args.Length >= 4 && args[3] == "contended";
bool profileGc = args.Any(static arg => arg == "--profile-gc");
if (GCSettings.IsServerGC || GCSettings.LatencyMode == GCLatencyMode.NoGCRegion)
    throw new InvalidOperationException("Use normal workstation GC");
if (contendedCancellation)
{
    await RunContendedSuiteAsync(label, block, rounds);
    return;
}

if (activeCancellation)
{
    await RunActiveSuiteAsync(label, block, rounds);
    return;
}

string profileHeader = profileGc ? ",gc_pause_ms,allocated_bytes" : "";
Console.WriteLine($"build,block,round,mode,workers,jobs,drain_ms,total_ms,gc0,gc1,gc2{profileHeader}");
var cases = (from mode in new[] { "bare", "shared", "private", "none" }
             from workers in new[] { 4, 16 }
             select (mode, workers)).ToArray();
for (int round = 0; round < rounds; ++round)
{
    var orderedCases = Shuffle(cases, new Random(block * 1987 + round * 113));
    foreach (var (mode, workers) in orderedCases)
    {
        var row = mode == "bare" ? await Bare(workers, profileGc) : await Dispatch(mode, workers, profileGc);
        string profile = profileGc ? $",{row.PauseMs:F6},{row.Bytes}" : "";
        Console.WriteLine($"{label},{block},{round},{mode},{workers},{count},{row.Drain:F6},{row.Total:F6},{row.Gen0},{row.Gen1},{row.Gen2}{profile}");
    }
}

static T[] Shuffle<T>(IEnumerable<T> items, Random random) =>
    items.OrderBy(_ => random.Next()).ToArray();

static async Task RunContendedSuiteAsync(string label, int block, int rounds)
{
    Console.WriteLine("build,block,round,scenario,threads,workers,jobs,elapsed_ms,allocated_bytes,bytes_per_op");
    var contendedCases = new[]
    {
        ("contended-cancel-fifo-16t", PoolOrdering.FirstInFirstOut, 16, 4),
        ("contended-cancel-relaxed-16t", PoolOrdering.TenantRotationRelaxedPriority, 16, 4),
        ("contended-abort-fifo-16t", PoolOrdering.FirstInFirstOut, 16, 4),
        ("contended-abort-relaxed-16t", PoolOrdering.TenantRotationRelaxedPriority, 16, 4),
    };
    for (int round = 0; round < rounds; ++round)
    {
        var ordered = Shuffle(contendedCases, new Random(block * 1987 + round * 113));
        foreach (var (scenario, ordering, threads, workers) in ordered)
        {
            var row = await ContendedCancel(scenario, ordering, threads, workers);
            Console.WriteLine($"{label},{block},{round},{scenario},{threads},{workers},{row.Ops},{row.ElapsedMs:F6},{row.Bytes},{row.BytesPerOp:F2}");
        }
    }
}

static async Task RunActiveSuiteAsync(string label, int block, int rounds)
{
    Console.WriteLine("build,block,round,mode,policy,workers,jobs,cancel_ms,cancel_bytes,cancel_gc_pause_ms,gc0,gc1,gc2,survivors,drain_ms,drain_bytes");
    var activeCases = (from activeMode in new[] { "cancel-shared", "cancel-half", "abort" }
                       from policy in Enum.GetValues<ActivePolicy>()
                       from workers in new[] { 4, 16 }
                       select (activeMode, policy, workers)).ToArray();
    for (int round = 0; round < rounds; ++round)
    {
        var ordered = Shuffle(activeCases, new Random(block * 1987 + round * 113));
        foreach (var (activeMode, policy, workers) in ordered)
        {
            var row = await ActiveCancel(activeMode, policy, workers);
            Console.WriteLine($"{label},{block},{round},{activeMode},{policy},{workers},{count},{row.CancelMs:F6},{row.CancelBytes},{row.CancelPauseMs:F6},{row.Gen0},{row.Gen1},{row.Gen2},{row.Survivors},{row.DrainMs:F6},{row.DrainBytes}");
        }
    }
}

static PoolWorkClass ClassFor(int i) => (i % 7) switch
{
    0 => PoolWorkClass.Interactive,
    1 => PoolWorkClass.Default,
    _ => PoolWorkClass.Batch,
};

static async Task<Timing> Bare(int workers, bool profileGc)
{
    var queue = ConcurrentPriorityQueue<long, DispatchRank>.Create(new() { StripeCount = new RelaxedDispatchTopology(Environment.ProcessorCount).StripeCount });
    for (int i = 0; i < count; ++i) queue.Enqueue(i + 1L, DispatchRank.Create(i, i + 1L, ClassFor(i), TimeSpan.FromMinutes(1)));
    using var ready = new CountdownEvent(workers);
    using var start = new ManualResetEventSlim();
    var jobs = Enumerable.Range(0, workers)
        .Select(worker => StartBareWorker(queue, ready, start, worker, workers))
        .ToArray();
    ready.Wait();
    var gc = GcSnapshot.Capture(profileGc);
    long release = Stopwatch.GetTimestamp();
    start.Set();
    var results = await Task.WhenAll(jobs);
    long end = results.Max(r => r.End);
    if (queue.Count != 0 || results.Sum(r => r.Sum) != count * (count + 1L) / 2) throw new InvalidOperationException("Wrong drain");
    return Timing.Measure(release, release, end, gc, profileGc);
}

static Task<(long End, long Sum)> StartBareWorker(
    ConcurrentPriorityQueue<long, DispatchRank> queue,
    CountdownEvent ready,
    ManualResetEventSlim start,
    int worker,
    int workers) =>
    Task.Factory.StartNew(() =>
    {
        ready.Signal();
        start.Wait();
        long sum = 0;
        for (int i = worker; i < count; i += workers)
        {
            if (!queue.TryDequeue(out long id, out _)) throw new InvalidOperationException("Queue empty");
            sum += id;
        }

        return (End: Stopwatch.GetTimestamp(), Sum: sum);
    }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

static CancellationToken SelectDispatchToken(
    CancellationTokenSource[]? privateCallers,
    string mode,
    CancellationTokenSource sharedCaller,
    int index)
{
    if (privateCallers is not null)
    {
        return privateCallers[index].Token;
    }

    return mode == "shared" ? sharedCaller.Token : default;
}

static void DisposeSources(CancellationTokenSource[]? sources)
{
    if (sources is null)
    {
        return;
    }

    foreach (var source in sources)
    {
        source.Dispose();
    }
}

static async Task<Timing> Dispatch(string mode, int workers, bool profileGc)
{
    using var caller = new CancellationTokenSource();
    var privateCallers = mode == "private" ? Enumerable.Range(0, count).Select(_ => new CancellationTokenSource()).ToArray() : null;
    var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
    var input = Enumerable.Range(0, count).Select(i => new LocalDispatchRequest<int>("hot", Guid.NewGuid(),
        new($"op-{i}"), deadline, i, ClassFor(i))).ToArray();
    var schema = new Schema<int>("bench.int");
    var job = new TypedJob<int, int>(new("dispatch", 1), schema, new("bench.result"));
    var pool = new PoolDefinition("work", PoolOrdering.TenantRotationRelaxedPriority, count, workers, 1, count);
    var definition = new ServiceDefinition("cancellation-drain", 1, [pool],
        [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
            new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
    var compiled = ServiceCompiler.Compile(definition).Service!;
    var bindings = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "bench.worker", static (_, i, _) => ValueTask.FromResult(i + 17)).Build();
    var limits = new Dictionary<string, LocalPoolLimits>
    {
        [pool.Key] = new()
        {
            Pending = count,
            PendingPerTenant = count,
            Concurrency = workers,
            InteractiveBoost = TimeSpan.FromMinutes(1),
        },
    };
    await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, []);
    dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
    var tickets = new Task<int>[count];
    long first = Stopwatch.GetTimestamp();
    for (int i = 0; i < count; ++i)
    {
        var token = SelectDispatchToken(privateCallers, mode, caller, i);
        var admission = dispatcher.TryDispatch(job, input[i], token);
        if (admission.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException("Admission failed");
        tickets[i] = admission.Ticket!.Completion;
    }

    var observed = Task.WhenAll(tickets);
    var gc = GcSnapshot.Capture(profileGc);
    long release = Stopwatch.GetTimestamp();
    dispatcher.SetPoolConcurrencyTarget(pool.Key, workers);
    var results = await observed;
    var timing = Timing.Measure(first, release, Stopwatch.GetTimestamp(), gc, profileGc);
    for (int i = 0; i < count; ++i)
    {
        if (results[i] != i + 17) throw new InvalidOperationException("Wrong result");
    }

    DisposeSources(privateCallers);
    return timing;
}

static CancellationToken SelectActiveToken(
    CancellationTokenSource[]? halfCallers,
    CancellationTokenSource sharedCaller,
    int index)
{
    if (halfCallers is null)
    {
        return sharedCaller.Token;
    }

    return index % 2 == 0 ? halfCallers[index / 2].Token : CancellationToken.None;
}

static void AssertAllCanceled(Task<int>[] tickets, string message)
{
    for (int i = 0; i < tickets.Length; ++i)
    {
        if (!tickets[i].IsCanceled) throw new InvalidOperationException(message);
    }
}

static Task<int>[] PartitionHalfCanceledSurvivors(Task<int>[] tickets)
{
    var survivorTasks = new Task<int>[count / 2];
    for (int i = 0; i < count; ++i)
    {
        if (i % 2 == 0)
        {
            if (!tickets[i].IsCanceled) throw new InvalidOperationException("Expected even ticket cancelled.");
            continue;
        }

        survivorTasks[i / 2] = tickets[i];
    }

    return survivorTasks;
}

static void AssertHalfSurvivorResults(int[] results)
{
    for (int i = 0; i < results.Length; ++i)
    {
        int originalId = i * 2 + 1;
        if (results[i] != originalId + 17) throw new InvalidOperationException("Wrong survivor result.");
    }
}

static async Task<ActiveTiming> MeasureActiveCancelCoreAsync(
    string mode,
    LocalDispatcher dispatcher,
    string poolKey,
    int workers,
    CancellationTokenSource caller,
    CancellationTokenSource[]? halfCallers,
    Task<int>[] tickets)
{
    var cancelGc = GcSnapshot.Capture(detailed: true);
    long cancelStart = Stopwatch.GetTimestamp();
    if (mode == "cancel-shared")
    {
        long cancelEnd = ActiveTiming.CancelSynchronously(caller);
        var cancelFinish = GcSnapshot.Capture(detailed: true);
        AssertAllCanceled(tickets, "Expected cancelled ticket.");
        dispatcher.SetPoolConcurrencyTarget(poolKey, workers);
        return ActiveTiming.Create(cancelStart, cancelEnd, cancelGc, cancelFinish, 0, 0, 0);
    }

    if (mode == "abort")
    {
        await dispatcher.AbortAsync();
        long cancelEnd = Stopwatch.GetTimestamp();
        var cancelFinish = GcSnapshot.Capture(detailed: true);
        AssertAllCanceled(tickets, "Expected aborted ticket.");
        return ActiveTiming.Create(cancelStart, cancelEnd, cancelGc, cancelFinish, 0, 0, 0);
    }

    var half = halfCallers ?? throw new InvalidOperationException("Missing half callers.");
    long halfCancelEnd = ActiveTiming.CancelSynchronously(half);
    var halfCancelFinish = GcSnapshot.Capture(detailed: true);
    var survivorTasks = PartitionHalfCanceledSurvivors(tickets);
    var allSurvivors = Task.WhenAll(survivorTasks);
    long drainBytesStart = GC.GetTotalAllocatedBytes(precise: true);
    long drainStart = Stopwatch.GetTimestamp();
    dispatcher.SetPoolConcurrencyTarget(poolKey, workers);
    var results = await allSurvivors;
    long drainEnd = Stopwatch.GetTimestamp();
    long drainBytes = GC.GetTotalAllocatedBytes(precise: true) - drainBytesStart;
    AssertHalfSurvivorResults(results);
    return ActiveTiming.Create(
        cancelStart,
        halfCancelEnd,
        cancelGc,
        halfCancelFinish,
        survivorTasks.Length,
        Stopwatch.GetElapsedTime(drainStart, drainEnd).TotalMilliseconds,
        drainBytes);
}

static async Task<ActiveTiming> ActiveCancel(string mode, ActivePolicy policy, int workers)
{
    int keys = policy is ActivePolicy.KeyedRelaxed or ActivePolicy.Keyed ? 8 : 0;
    var ordering = policy switch
    {
        ActivePolicy.Fifo => PoolOrdering.FirstInFirstOut,
        ActivePolicy.Keyed => PoolOrdering.TenantRotation,
        _ => PoolOrdering.TenantRotationRelaxedPriority,
    };
    var keyNames = Enumerable.Range(0, Math.Max(1, keys)).Select(i => $"key-{i}").ToArray();
    var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
    var input = new LocalDispatchRequest<KeyedItem>[count];
    for (int i = 0; i < count; ++i)
    {
        input[i] = new("hot", Guid.NewGuid(), new($"op-{i}"), deadline, new(i, keyNames[i % keyNames.Length]), ClassFor(i));
    }

    static string SelectKey(KeyedItem item) => item.Key;
    var schema = new Schema<KeyedItem>("bench.keyed");
    var job = new TypedJob<KeyedItem, int>(new("dispatch", 1), schema, new("bench.result"));
    var pool = new PoolDefinition("work", ordering, count, workers, 1, count,
        FairnessKey: keys > 0 ? new("item.key", [schema.Id], PlatformSchemas.FairnessKey) : null);
    var definition = new ServiceDefinition("cancellation-active", 1, [pool],
        [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
            new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
    var compiled = ServiceCompiler.Compile(definition).Service!;
    var bindings = new WorkerBindings(compiled.Worker, compiled.Digest)
        .Bind(job, "bench.worker", static (_, item, _) => ValueTask.FromResult(item.Id + 17)).Build();
    var limits = new Dictionary<string, LocalPoolLimits>
    {
        [pool.Key] = new()
        {
            Pending = count,
            PendingPerTenant = count,
            Concurrency = workers,
            InteractiveBoost = policy == ActivePolicy.Keyed ? TimeSpan.Zero : TimeSpan.FromMinutes(1),
            FairnessKey = keys > 0 ? new() { Pending = count, Concurrency = workers } : null,
        },
    };
    await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null,
        keys > 0 ? [LocalFairnessBinding.Create(pool.Key, "item.key", schema, SelectKey)] : []);
    dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
    using var caller = new CancellationTokenSource();
    var halfCallers = mode == "cancel-half" ? Enumerable.Range(0, count / 2).Select(_ => new CancellationTokenSource()).ToArray() : null;
    var tickets = new Task<int>[count];
    for (int i = 0; i < count; ++i)
    {
        var token = SelectActiveToken(halfCallers, caller, i);
        var admission = dispatcher.TryDispatch(job, input[i], token);
        if (admission.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException("Admission failed");
        tickets[i] = admission.Ticket!.Completion;
    }

    try
    {
        return await MeasureActiveCancelCoreAsync(mode, dispatcher, pool.Key, workers, caller, halfCallers, tickets);
    }
    finally
    {
        DisposeSources(halfCallers);
    }
}

static Task StartContendedProducer(
    LocalDispatcher dispatcher,
    TypedJob<int, int> job,
    LocalDispatchRequest<int>[] requests,
    CancellationTokenSource[]? sources,
    Task<int>[] tickets,
    CountdownEvent ready,
    ManualResetEventSlim go,
    int threadIndex,
    int perThread) =>
    Task.Factory.StartNew(() =>
    {
        int startIdx = threadIndex * perThread;
        int endIdx = startIdx + perThread;
        ready.Signal();
        go.Wait();
        for (int i = startIdx; i < endIdx; ++i)
        {
            var ct = sources is not null && (i & 1) == 0 ? sources[i >> 1].Token : CancellationToken.None;
            var a = dispatcher.TryDispatch(job, requests[i], ct);
            if (a.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException($"Unexpected {a.Outcome}");
            tickets[i] = a.Ticket!.Completion;
        }
    }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);

static List<Task<int>> CollectContendedSurvivors(Task<int>[] tickets, int ops)
{
    var survivors = new List<Task<int>>(ops / 2);
    for (int i = 0; i < ops; ++i)
    {
        if ((i & 1) == 0)
        {
            if (!tickets[i].IsCanceled) throw new InvalidOperationException("Expected cancelled ticket.");
            continue;
        }

        survivors.Add(tickets[i]);
    }

    return survivors;
}

static async Task FinishContendedPhaseAsync(
    bool abortMode,
    LocalDispatcher dispatcher,
    string poolKey,
    int workers,
    CancellationTokenSource[]? sources,
    Task<int>[] tickets,
    int ops)
{
    if (abortMode)
    {
        await dispatcher.AbortAsync();
        AssertAllCanceled(tickets, "Expected aborted ticket.");
        return;
    }

    var activeSources = sources ?? throw new InvalidOperationException("Missing contended sources.");
    Parallel.For(0, activeSources.Length, idx => activeSources[idx].Cancel());
    dispatcher.SetPoolConcurrencyTarget(poolKey, workers);
    var survivors = CollectContendedSurvivors(tickets, ops);
    await Task.WhenAll(survivors);
}

static async Task<ContendedCancelTiming> ContendedCancel(string scenario, PoolOrdering ordering, int threads, int workers)
{
    const int totalOps = 16_384;
    int perThread = totalOps / threads;
    int ops = perThread * threads;
    bool abortMode = scenario.Contains("abort", StringComparison.Ordinal);
    var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
    var requests = new LocalDispatchRequest<int>[ops];
    for (int i = 0; i < ops; ++i)
    {
        requests[i] = new($"tenant-{i & 7}", Guid.NewGuid(), new($"op-{i}"), deadline, i, ClassFor(i));
    }

    var schema = new Schema<int>("bench.int");
    var job = new TypedJob<int, int>(new("dispatch", 1), schema, new("bench.result"));
    var pool = new PoolDefinition("work", ordering, ops, workers, 1, ops);
    var definition = new ServiceDefinition("contended-cancel", 1, [pool],
        [new(job.Key, pool.Key, schema.Id, job.Result.Id, JobRecovery.Reconcile, null, null,
            new("bench.worker", [schema.Id], job.Result.Id))], [], [], [], [], []);
    var compiled = ServiceCompiler.Compile(definition).Service!;
    var bindings = new WorkerBindings(compiled.Worker, compiled.Digest)
        .Bind(job, "bench.worker", static (_, i, _) => ValueTask.FromResult(i + 17)).Build();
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
    await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, []);
    dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
    var sources = abortMode ? null : Enumerable.Range(0, ops / 2).Select(_ => new CancellationTokenSource()).ToArray();
    var tickets = new Task<int>[ops];

    try
    {
        using var ready = new CountdownEvent(threads);
        using var go = new ManualResetEventSlim();
        var producerTasks = new Task[threads];
        for (int t = 0; t < threads; ++t)
        {
            producerTasks[t] = StartContendedProducer(dispatcher, job, requests, sources, tickets, ready, go, t, perThread);
        }

        ready.Wait();
        long allocBefore = GC.GetTotalAllocatedBytes(precise: true);
        long start = Stopwatch.GetTimestamp();
        go.Set();
        await Task.WhenAll(producerTasks);
        await FinishContendedPhaseAsync(abortMode, dispatcher, pool.Key, workers, sources, tickets, ops);
        double elapsedMs = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        long bytes = GC.GetTotalAllocatedBytes(precise: true) - allocBefore;
        return new(ops, elapsedMs, bytes, (double)bytes / ops);
    }
    finally
    {
        DisposeSources(sources);
    }
}

enum ActivePolicy
{
    Relaxed,
    KeyedRelaxed,
    Fifo,
    Keyed,
}

sealed record KeyedItem(int Id, string Key);

sealed record ActiveTiming(
    double CancelMs,
    long CancelBytes,
    double CancelPauseMs,
    int Gen0,
    int Gen1,
    int Gen2,
    int Survivors,
    double DrainMs,
    long DrainBytes)
{
    /// <summary>Measure callbacks on the cancelling thread and stop the clock before checking the tickets.</summary>
    internal static long CancelSynchronously(CancellationTokenSource caller)
    {
        caller.Cancel();
        return Stopwatch.GetTimestamp();
    }

    /// <summary>Cancel the even tickets in submission order, with a single end timestamp for the batch.</summary>
    internal static long CancelSynchronously(CancellationTokenSource[] callers)
    {
        for (int i = 0; i < callers.Length; ++i)
        {
            callers[i].Cancel();
        }

        return Stopwatch.GetTimestamp();
    }

    internal static ActiveTiming Create(
        long cancelStart,
        long cancelEnd,
        GcSnapshot gcStart,
        GcSnapshot gcFinish,
        int survivors,
        double drainMs,
        long drainBytes) =>
        new(
            Stopwatch.GetElapsedTime(cancelStart, cancelEnd).TotalMilliseconds,
            gcFinish.Allocated - gcStart.Allocated,
            (gcFinish.Paused - gcStart.Paused).TotalMilliseconds,
            gcFinish.Gen0 - gcStart.Gen0,
            gcFinish.Gen1 - gcStart.Gen1,
            gcFinish.Gen2 - gcStart.Gen2,
            survivors,
            drainMs,
            drainBytes);
}

readonly record struct GcSnapshot(int Gen0, int Gen1, int Gen2, TimeSpan Paused, long Allocated)
{
    internal static GcSnapshot Capture(bool detailed) => new(
        GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2),
        detailed ? GC.GetTotalPauseDuration() : default,
        detailed ? GC.GetTotalAllocatedBytes(precise: true) : 0);
}

sealed record ContendedCancelTiming(int Ops, double ElapsedMs, long Bytes, double BytesPerOp);

sealed record Timing(double Drain, double Total, int Gen0, int Gen1, int Gen2, double PauseMs, long Bytes)
{
    internal static Timing Measure(long first, long release, long end, GcSnapshot start, bool detailed)
    {
        var finish = GcSnapshot.Capture(detailed);
        return new(Stopwatch.GetElapsedTime(release, end).TotalMilliseconds,
            Stopwatch.GetElapsedTime(first, end).TotalMilliseconds, finish.Gen0 - start.Gen0, finish.Gen1 - start.Gen1,
            finish.Gen2 - start.Gen2, (finish.Paused - start.Paused).TotalMilliseconds, finish.Allocated - start.Allocated);
    }
}
