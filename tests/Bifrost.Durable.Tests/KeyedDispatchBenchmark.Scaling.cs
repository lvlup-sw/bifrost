using System.Diagnostics;

using Bifrost.Concurrency;
using Strategos.Execution;

namespace Strategos.Durable.Tests;

public sealed partial class KeyedDispatchBenchmark
{
    [Test]
    [BenchmarkRequested]
    public Task MeasureWorkerReuseScaling() => MeasureScalingAsync([1, 8]);

    [Test]
    [BenchmarkRequested]
    public Task MeasureUnkeyedWorkerReuseScaling() => MeasureScalingAsync([0]);

    private static async Task MeasureScalingAsync(int[] keyCounts)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromMinutes(10));
        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_KEYED_BENCHMARK_CSV")!);
        await output.WriteLineAsync("round,workers,keys,depth,stripes,policy,jobs,per_second,p95_ms");
        string[] policies = ["exact", "dispatcher", "bare"];
        for (int round = 0; round <= 5; round++)
        {
            foreach (int workers in round % 2 == 0 ? new[] { 4, 16 } : [16, 4])
            {
                foreach (int keys in round % 2 == 0 ? keyCounts : keyCounts.Reverse())
                {
                    foreach (var (depth, stripes) in new[] { (64, 16), (1024, 16), (65536, 256) })
                    {
                        for (int i = 0; i < policies.Length; i++)
                        {
                            string policy = policies[(round + i) % policies.Length];
                            var latencies = new List<double>();
                            double elapsed = 0;
                            int jobs = Math.Max(2048, depth);
                            for (int burst = 0; burst < jobs / depth; burst++)
                            {
                                if (policy == "bare")
                                {
                                    elapsed += await DrainQueuesAsync(workers, Math.Max(1, keys), depth, stripes);
                                }
                                else
                                {
                                    bool relaxed = policy == "dispatcher";
                                    var run = await MeasureLocalAsync(keys, relaxed, timeout.Token, workers, relaxed, depth, stripes);
                                    elapsed += run.Latency.Max();
                                    latencies.AddRange(run.Latency);
                                }
                            }

                            if (round == 0) continue;
                            latencies.Sort();
                            double p95 = latencies.Count == 0 ? double.NaN : latencies[(int)Math.Ceiling(latencies.Count * 0.95) - 1];
                            await output.WriteLineAsync(FormattableString.Invariant($"{round},{workers},{keys},{depth},{stripes},{policy},{jobs},{1000 * jobs / elapsed:F3},{p95:F6}"));
                        }
                    }
                }
            }
        }
    }

    // Static key assignment isolates queue removals. A drain ends at the last pop. A dispatch
    // burst ends at last handler entry and includes selection, ticket claim and handoff.
    private static async Task<double> DrainQueuesAsync(int workers, int keys, int depth, int stripes)
    {
        var queues = Enumerable.Range(0, keys).Select(_ =>
            ConcurrentPriorityQueue<long, DispatchRank>.Create(new() { SubQueueCount = stripes })).ToArray();
        for (int i = 0; i < depth; i++)
        {
            queues[i % keys].Enqueue(i, DispatchRank.Create(i, i + 1, ClassOf(i), TimeSpan.FromMinutes(1)));
        }

        var drains = new Task<long>[workers];
        long start = Stopwatch.GetTimestamp();
        for (int i = 0; i < workers; i++)
        {
            int worker = i;
            drains[i] = Task.Run(() =>
            {
                for (int index = worker; index < depth; index += workers)
                {
                    if (!queues[index % keys].TryDequeue(out _, out _)) throw new InvalidOperationException("Incomplete bare drain.");
                }

                return Stopwatch.GetTimestamp();
            });
        }

        return Stopwatch.GetElapsedTime(start, (await Task.WhenAll(drains)).Max()).TotalMilliseconds;
    }
}
