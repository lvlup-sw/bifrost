using System.Diagnostics;
using System.Globalization;
using System.Runtime;

using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
int block = int.Parse(args[0]);
string mode = args.Length > 2 ? args[2] : "deep";
if (mode is not ("deep" or "shallow" or "matched" or "coordination" or "hot"))
    throw new ArgumentException("Use deep, shallow, matched, coordination or hot.", nameof(args));
bool shallow = mode == "shallow";
bool matched = mode == "matched";
bool coordination = mode == "coordination";
if (GCSettings.IsServerGC || GCSettings.LatencyMode == GCLatencyMode.NoGCRegion)
    throw new InvalidOperationException("Use normal workstation GC");
int depth = shallow && args.Length == 4 ? int.Parse(args[3]) : 4;
ArgumentOutOfRangeException.ThrowIfLessThan(depth, 4);
int count = shallow ? checked(128 * depth) : matched ? 64 : 65_536;
using var output = new StreamWriter(args[1]);
output.WriteLine("block,round,workers,keys,policy,count,drain_ms,total_ms,entry_p95_ms,interactive_entry_p95_ms,submit_ms,join_setup_ms,submit_bytes,submit_gc_pause_ms,gen0,gen1,gen2,capacity,completion_p95_ms,drain_bytes,completed_work_items");
var cells = from workers in new[] { 4, 16 }
            from policy in Enum.GetValues<Policy>()
            where !shallow || policy == Policy.KeyedRelaxed
            from keys in shallow ? new[] { 128 } : policy is Policy.Keyed or Policy.KeyedExact or Policy.KeyedRelaxed ? new[] { 1, 8 } : [0]
            where mode != "hot" || (policy == Policy.KeyedRelaxed && keys == 1)
            where !coordination || (policy == Policy.Keyed && keys == 8)
            select (workers, policy, keys);
int rounds = int.Parse(Environment.GetEnvironmentVariable("BIFROST_BENCH_ROUNDS") ?? "7", CultureInfo.InvariantCulture);
ArgumentOutOfRangeException.ThrowIfLessThan(rounds, 1);
for (int round = 0; round < rounds; ++round)
{
    var random = new Random(block * 1009 + round * 997);
    foreach (var (workers, policy, keys) in cells.OrderBy(_ => random.Next()))
    {
        var r = await Trial.Run(count, matched ? 4 : workers, keys, policy, (11 * block + round * 7) & 63, shallow, matched ? workers : 0, coordination);
        output.WriteLine($"{block},{round},{workers},{keys},{policy},{count},{r.Drain:F6},{r.Total:F6},{r.Entry:F6},{r.InteractiveEntry:F6},{r.Submit:F6},{r.JoinSetup:F6},{r.SubmitBytes},{r.Pause:F6},{r.Gen0},{r.Gen1},{r.Gen2},{(matched ? 4 : workers)},{r.CompletionP95:F6},{r.DrainBytes},{r.CompletedWorkItems}");
    }

    output.Flush();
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
sealed record Timing(double Drain, double Total, double Entry, double InteractiveEntry, double Submit, double JoinSetup, long SubmitBytes, double Pause, int Gen0, int Gen1, int Gen2, double CompletionP95, long DrainBytes, long CompletedWorkItems);
static class Trial
{
    public static async Task<Timing> Run(int count, int workers, int keys, Policy policy, int offset, bool shallow, int clients, bool coordination)
    {
        var keyNames = Enumerable.Range(0, Math.Max(1, keys)).Select(i => $"key-{i}").ToArray();
        var input = new LocalDispatchRequest<Work>[count];
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        for (int i = 0; i < count; i++)
        {
            var kind = (i % 7) switch { 0 => PoolWorkClass.Interactive, 1 => PoolWorkClass.Default, _ => PoolWorkClass.Batch };
            input[i] = new("tenant", Guid.NewGuid(), new($"op-{i}"), deadline, new(i, keyNames[i % keyNames.Length]), kind);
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
            [pool.Key] = new(count, count, workers, policy == Policy.Keyed ? TimeSpan.Zero : TimeSpan.FromMinutes(1))
            {
                FairnessKey = keys > 0 ? new(count, workers) : null,
                RelaxedStripeCount = shallow ? 256 : clients != 0 && policy is (Policy.Relaxed or Policy.KeyedRelaxed) ? 16 : null,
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
                if (await receipts[i].ConfigureAwait(false) != i + 17) throw new InvalidOperationException("Incorrect terminal outcome.");
                observed[i] = Stopwatch.GetTimestamp();
            }

            return client;
        }
    }
}
