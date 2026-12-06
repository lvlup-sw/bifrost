using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using Bifrost.Concurrency;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

const int count = 65_536;
CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
int block = int.Parse(args[0]), rounds = int.Parse(args[1]);
string label = args[2];
bool profileGc = args.Length == 4 && args[3] == "--profile-gc";
string profileHeader = profileGc ? ",gc_pause_ms,allocated_bytes" : "";
Console.WriteLine($"build,block,round,mode,workers,jobs,drain_ms,total_ms,gc0,gc1,gc2{profileHeader}");
var cases = from mode in new[] { "bare", "shared", "private", "none" }
            from workers in new[] { 4, 16 }
            select (mode, workers);
if (GCSettings.IsServerGC || GCSettings.LatencyMode == GCLatencyMode.NoGCRegion)
    throw new InvalidOperationException("Use normal workstation GC");
for (int round = 0; round < rounds; ++round)
{
    var random = new Random(block * 1987 + round * 113);
    foreach (var (mode, workers) in cases.OrderBy(_ => random.Next()))
    {
        var row = mode == "bare" ? await Bare(workers, profileGc) : await Dispatch(mode, workers, profileGc);
        string profile = profileGc ? $",{row.PauseMs:F6},{row.Bytes}" : "";
        Console.WriteLine($"{label},{block},{round},{mode},{workers},{count},{row.Drain:F6},{row.Total:F6},{row.Gen0},{row.Gen1},{row.Gen2}{profile}");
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
    var queue = ConcurrentPriorityQueue<long, DispatchRank>.Create(new() { SubQueueCount = new RelaxedDispatchTopology(Environment.ProcessorCount).StripeCount });
    for (int i = 0; i < count; ++i) queue.Enqueue(i + 1L, DispatchRank.Create(i, i + 1L, ClassFor(i), TimeSpan.FromMinutes(1)));
    using var ready = new CountdownEvent(workers);
    using var start = new ManualResetEventSlim();
    var jobs = Enumerable.Range(0, workers).Select(worker => Task.Factory.StartNew(() =>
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
    }, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)).ToArray();
    ready.Wait();
    var gc = GcSnapshot.Capture(profileGc);
    long release = Stopwatch.GetTimestamp();
    start.Set();
    var results = await Task.WhenAll(jobs);
    long end = results.Max(r => r.End);
    if (queue.Count != 0 || results.Sum(r => r.Sum) != count * (count + 1L) / 2) throw new InvalidOperationException("Wrong drain");
    return Timing.Measure(release, release, end, gc, profileGc);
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
        [pool.Key] = new(count, count, workers, TimeSpan.FromMinutes(1))
    };
    await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, bindings, compiled.Digest, limits, null, null, null, []);
    dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
    var tickets = new Task<int>[count];
    long first = Stopwatch.GetTimestamp();
    for (int i = 0; i < count; ++i)
    {
        var token = privateCallers is not null ? privateCallers[i].Token : mode == "shared" ? caller.Token : default;
        var admission = dispatcher.TryDispatch(job, input[i], token);
        if (admission.Outcome != LocalAdmissionOutcome.Accepted) throw new InvalidOperationException("Admission failed");
        tickets[i] = admission.Ticket!.Completion;
    }

    var observed = Task.WhenAll(tickets);
    var gc = GcSnapshot.Capture(profileGc);
    long release = Stopwatch.GetTimestamp();
    dispatcher.SetPoolConcurrencyTarget(pool.Key, workers);
    var results = await observed.ConfigureAwait(false);
    var timing = Timing.Measure(first, release, Stopwatch.GetTimestamp(), gc, profileGc);
    for (int i = 0; i < count; ++i)
    {
        if (results[i] != i + 17) throw new InvalidOperationException("Wrong result");
    }

    if (privateCallers is not null)
    {
        foreach (var source in privateCallers) source.Dispose();
    }

    return timing;
}

readonly record struct GcSnapshot(int Gen0, int Gen1, int Gen2, TimeSpan Paused, long Allocated)
{
    internal static GcSnapshot Capture(bool detailed) => new(
        GC.CollectionCount(0), GC.CollectionCount(1), GC.CollectionCount(2),
        detailed ? GC.GetTotalPauseDuration() : default,
        detailed ? GC.GetTotalAllocatedBytes(precise: true) : 0);
}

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
