using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using System.Runtime.InteropServices;

using Strategos.Builders;
using Strategos.Execution;
using Strategos.Services;
using Strategos.Services.Compilation;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
int block = int.Parse(args[0]);
bool smoke = args.Contains("smoke");
if (GCSettings.IsServerGC || GCSettings.LatencyMode == GCLatencyMode.NoGCRegion)
    throw new InvalidOperationException("Use normal workstation GC");
bool shallow = args.Contains("shallow");
bool warmProducer = args.Length == 5 && args[2] == "warm-producer";
bool producer = warmProducer || (args.Length == 5 && args[2] == "producer");
int count = smoke || shallow ? 512 : 65_536;
using var output = new StreamWriter(args[1]);
output.WriteLine("block,round,workers,keys,policy,count,drain_ms,total_ms,entry_p95_ms,interactive_entry_p95_ms,submit_ms,join_setup_ms,submit_bytes,submit_gc_pause_ms,gen0,gen1,gen2,submit_thread_cpu_ms");
Console.WriteLine($"{RuntimeInformation.FrameworkDescription}, cpu={Environment.ProcessorCount}, serverGC={GCSettings.IsServerGC}, process={block}");
int keys = shallow ? 128 : 8;
IEnumerable<(int workers, Policy policy)> cells = producer
    ? [(int.Parse(args[3]), Enum.Parse<Policy>(args[4]))]
    : from workers in new[] { 4, 16 } from policy in Enum.GetValues<Policy>() select (workers, policy);
int rounds = smoke ? 1 : warmProducer ? 17 : 7;
for (int round = 0; round < rounds; ++round)
{
    var random = new Random(block * 1009 + round * 997);
    foreach (var (w, p) in cells.OrderBy(_ => random.Next()))
    {
        var result = await Trial.Run(count, w, keys, p, (11 * block + round * 7) & 63, producer);
        output.WriteLine($"{block},{round},{w},{keys},{p},{count},{result.Drain:F6},{result.Total:F6},{result.Entry:F6},{result.InteractiveEntry:F6},{result.Submit:F6},{result.JoinSetup:F6},{result.SubmitBytes},{result.Pause:F6},{result.Gen0},{result.Gen1},{result.Gen2},{result.Cpu:F6}");
    }

    output.Flush();
}

enum Policy
{
    Exact,
    RelaxedConcurrent,
}

sealed record Work(int Id, string Key);
sealed record Timing(double Drain, double Total, double Entry, double InteractiveEntry, double Submit, double JoinSetup, long SubmitBytes, double Pause, int Gen0, int Gen1, int Gen2, double? Cpu);
static class Trial
{
    // Linux schedstat reports the current OS thread's accumulated scheduled nanoseconds.
    private static long? ReadThreadCpu()
    {
        if (!OperatingSystem.IsLinux() || !File.Exists("/proc/thread-self/schedstat")) return null;
        string stat = File.ReadAllText("/proc/thread-self/schedstat");
        return long.Parse(stat.AsSpan(0, stat.IndexOf(' ')), CultureInfo.InvariantCulture);
    }

    public static async Task<Timing> Run(int count, int workers, int keys, Policy policy, int offset, bool producer)
    {
        var keyNames = Enumerable.Range(0, keys).Select(i => $"key-{i}").ToArray();
        var input = new LocalDispatchRequest<Work>[count];
        var deadline = DateTimeOffset.UtcNow.AddMinutes(10);
        for (int i = 0; i < count; i++)
        {
            var kind = (i % 7) switch { 0 => PoolWorkClass.Interactive, 1 => PoolWorkClass.Default, _ => PoolWorkClass.Batch };
            input[i] = new("tenant", Guid.NewGuid(), new($"op-{i}"), deadline, new(i, keyNames[i % keyNames.Length]), kind);
        }

        var service = Service.Create("policy-comparison");
        var schema = new Schema<Work>("bench.item");
        var pool = service.Pool("work").PendingCapacity(count, 1, count).PerTenantConcurrency(workers)
            .OrderBy(policy != Policy.Exact ? PoolOrdering.TenantRotationRelaxedPriority :
                PoolOrdering.TenantRotation);
        static string SelectKey(Work item) => item.Key;
        pool.FairnessKey("item.key", schema, SelectKey);
        var job = TypedJob<Work, int>.From(service.Job("dispatch", 1, schema, new Schema<int>("bench.result")).In(pool).Handler("bench.worker"));
        var compiled = ServiceCompiler.Compile(service.Build()).Service!;
        long release = 0;
        var stamps = new long[count];
        ValueTask<int> Handle(JobAttemptContext ctx, Work work, CancellationToken token)
        {
            if (((work.Id >> 3) & 63) == offset) stamps[work.Id] = Stopwatch.GetTimestamp();
            return ValueTask.FromResult(work.Id + 17);
        }

        var binding = new WorkerBindings(compiled.Worker, compiled.Digest).Bind(job, "bench.worker", Handle).Build();
        var limits = new Dictionary<string, LocalPoolLimits>
        {
            [pool.Key] = new(count, count, workers, TimeSpan.FromMinutes(1))
            {
                FairnessKey = new(count, workers),
                RelaxedStripeCount = policy == Policy.Exact ? null : 256,
                UseConcurrentKeyedDequeue = policy == Policy.RelaxedConcurrent
            }
        };
        await using var dispatcher = new LocalDispatcher(compiled.Dispatcher, binding, compiled.Digest, limits, null, null, null,
            [LocalFairnessBinding.Create(pool.Key, "item.key", schema, SelectKey)]);
        using var caller = new CancellationTokenSource();
        dispatcher.SetPoolConcurrencyTarget(pool.Key, 0);
        var receipts = new Task<int>[count];
        if (producer)
        {
            // Standardize leftover garbage from earlier drains before timing a single
            // policy in a fresh process. Normal workstation collections run during admission.
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(GC.MaxGeneration, GCCollectionMode.Forced, blocking: true, compacting: true);
        }

        long? beforeCpu = producer ? ReadThreadCpu() : null;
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
        double? cpu = beforeCpu.HasValue ? (ReadThreadCpu() - beforeCpu) / 1_000_000d : null;
        long joinStart = Stopwatch.GetTimestamp();
        var all = Task.WhenAll(receipts);
        release = Stopwatch.GetTimestamp();
        dispatcher.SetPoolConcurrencyTarget(pool.Key, workers);
        var result = await all.WaitAsync(TimeSpan.FromMinutes(2));
        long end = Stopwatch.GetTimestamp();
        var latencies = new List<double>();
        var interactive = new List<double>();
        for (int i = 0; i < count; i++)
        {
            if (result[i] != i + 17) throw new InvalidOperationException("Incorrect individual result.");
            if (((i >> 3) & 63) != offset) continue;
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
            Stopwatch.GetElapsedTime(joinStart, release).TotalMilliseconds, submitBytes, pause.TotalMilliseconds, gen0, gen1, gen2, cpu);
    }
}
