using System.Diagnostics;

using Bifrost.Concurrency;

namespace Strategos.Durable.Tests;

public sealed partial class KeyedDispatchBenchmark
{
    // Queue-only control. Count successful enqueue/dequeue pairs at a stable population.
    [Test]
    [BenchmarkRequested]
    public async Task MeasureQueueContention()
    {
        await using var output = new StreamWriter(Environment.GetEnvironmentVariable("BIFROST_KEYED_BENCHMARK_CSV") + ".queue.csv");
        await output.WriteLineAsync("round,workers,queue,pairs_per_second");
        string[] modes = ["exact", "cpq", "cpq-with-pool-lock"];
        foreach (int workers in new[] { 1, 4, 16 })
        {
            for (int round = 0; round <= 6; round++)
            {
                for (int i = 0; i < modes.Length; i++)
                {
                    var mode = modes[(i + round) % modes.Length];
                    var rate = QueueRate(workers, mode);
                    if (round > 0)
                    {
                        await output.WriteLineAsync(FormattableString.Invariant($"{round},{workers},{mode},{rate:F0}"));
                    }
                }
            }
        }
    }

    private static double QueueRate(int workers, string mode)
    {
        const int pairs = 262144;
        var exact = new PriorityQueue<int, int>();
        var relaxed = ConcurrentPriorityQueue<int, int>.Create(new() { SubQueueCount = 16 });
        var gate = new Lock();
        bool useExact = mode == "exact";
        bool serialize = mode != "cpq";
        for (int i = 0; i < 4096; ++i)
        {
            if (useExact)
            {
                exact.Enqueue(i, i);
            }
            else
            {
                relaxed.Enqueue(i, i);
            }
        }

        using var ready = new CountdownEvent(workers);
        using var start = new ManualResetEventSlim();
        var threads = new Thread[workers];
        int missed = 0;
        for (int i = 0; i < workers; i++)
        {
            int seed = i;
            threads[i] = new Thread(() =>
            {
                var random = new Random(seed);
                ready.Signal();
                start.Wait();
                for (int j = 0; j < pairs / workers; j++)
                {
                    int rank = random.Next();
                    bool removed;
                    if (useExact)
                    {
                        lock (gate) exact.Enqueue(j, rank);
                        lock (gate) removed = exact.TryDequeue(out _, out _);
                    }
                    else if (serialize)
                    {
                        lock (gate) relaxed.Enqueue(j, rank);
                        lock (gate) removed = relaxed.TryDequeue(out _, out _);
                    }
                    else
                    {
                        relaxed.Enqueue(j, rank);
                        removed = relaxed.TryDequeue(out _, out _);
                    }

                    if (!removed)
                    {
                        Interlocked.Increment(ref missed);
                    }
                }
            });
            threads[i].Start();
        }

        ready.Wait();
        long before = Stopwatch.GetTimestamp();
        start.Set();
        foreach (var thread in threads)
        {
            thread.Join();
        }

        double seconds = Stopwatch.GetElapsedTime(before).TotalSeconds;
        if (missed != 0 || (useExact ? exact.Count : relaxed.Count) != 4096)
        {
            throw new InvalidOperationException("The queue did not complete the requested pairs.");
        }

        return pairs / seconds;
    }
}
