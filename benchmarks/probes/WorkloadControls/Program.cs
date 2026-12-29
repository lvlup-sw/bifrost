using System.Diagnostics;
using System.Globalization;
using Bifrost.Execution;
using Bifrost.Services;
using Bifrost.Services.Compilation;

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
const int Seed = 123419;
const int Count = 262144;
var job = new TypedJob<int, int>(new("render", 1), new("request"), new("result"));
var graph = ServiceCompiler.Compile(new ServiceDefinition("sync", 1,
    [new PoolDefinition("pool", PoolOrdering.TenantRotation, 4096, 8, 1, 4096)],
    [new JobDefinition(job.Key, "pool", "request", "result", JobRecovery.Idempotent, null, null, new("render", ["request"], "result"))],
    [], [], [], [], [])).Service!;
var latency = new long[Count];
var starts = new long[Count];
var worker = new WorkerBindings(graph.Worker, graph.Digest).Bind(job, "render", (_, i, _) =>
{
    latency[i] = Stopwatch.GetTimestamp() - starts[i];
    return ValueTask.FromResult(i);
}).Build();
var limits = new Dictionary<string, LocalPoolLimits>
{
    ["pool"] = new() { Concurrency = 8, Pending = 4096, PendingPerTenant = 4096 },
};
bool paced = Environment.GetEnvironmentVariable("PACED_HOT") == "1";
foreach (var (mode, window, tenants) in new[] { ("empty", 1, 1), ("saturated", 1024, 32), ("hot", 1024, 1), ("quiet", 1024, 256) })
{
    if (paced && mode != "hot") continue;
    await using var host = new LocalDispatcher(graph.Dispatcher, worker, graph.Digest, limits);
    var random = new Random(Seed);
    var deadline = DateTimeOffset.UtcNow.AddMinutes(15);
    var requests = new LocalDispatchRequest<int>[Count];
    var tasks = new Task<int>[window];
    var op = new OperationKey("render");
    for (int i = 0; i < Count; i++)
    {
        var bytes = new byte[16];
        random.NextBytes(bytes);
        requests[i] = new LocalDispatchRequest<int>("tenant-" + random.Next(tenants), new Guid(bytes), op, deadline, i);
    }

    for (int pass = 0; pass < 3; pass++)
    {
        GC.Collect();
        long bytes = GC.GetTotalAllocatedBytes(true);
        var watch = Stopwatch.StartNew();
        await RunWindowedPassAsync(host, job, requests, tasks, starts, window, paced);
        watch.Stop();
        long allocated = GC.GetTotalAllocatedBytes(true) - bytes;
        if (pass < 2) continue;
        Array.Sort(latency);
        string queue = paced ? "hot-500k" : mode;
        Console.WriteLine($"{args[0]},{args[1]},{Seed},{queue},{Count},{Count / watch.Elapsed.TotalSeconds:F1}," +
            $"{Percentile(latency, 50):F2},{Percentile(latency, 95):F2},{Percentile(latency, 99):F2},{allocated / (double)Count:F1}");
    }
}

static async Task RunWindowedPassAsync(
    LocalDispatcher host,
    TypedJob<int, int> job,
    LocalDispatchRequest<int>[] requests,
    Task<int>[] tasks,
    long[] starts,
    int window,
    bool paced)
{
    long next = Stopwatch.GetTimestamp();
    for (int j = 0; j < Count; j += window)
    {
        for (int k = 0; k < window; k++)
        {
            int i = j + k;
            starts[i] = paced ? WaitForSlot(ref next) : Stopwatch.GetTimestamp();
            tasks[k] = host.TryDispatch(job, requests[i]).Ticket!.Completion;
        }

        await Task.WhenAll(tasks);
    }
}

static double Percentile(long[] samples, int pct) =>
    1e6 * samples[Count * pct / 100] / Stopwatch.Frequency;

static long WaitForSlot(ref long next)
{
    long now;
    while ((now = Stopwatch.GetTimestamp()) < next) Thread.SpinWait(1);
    long interval = Stopwatch.Frequency / 500000;
    next += (1 + (now - next) / interval) * interval;
    return now;
}
