// =============================================================================
// <copyright file="Timing.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Diagnostics;

namespace CachePolicyBenchmarks;

internal static partial class Program
{
    private static void Measure<TKey, TValue>(string site, int capacity, Func<int, TKey> key, TValue value, string mode, IEqualityComparer<TKey>? comparer, string[] policies)
        where TKey : notnull
    {
        if (mode is not ("timing" or "scheduler"))
        {
            throw new ArgumentException(mode);
        }

        if (site == "embedding")
        {
            policies = mode == "scheduler" ? ["lfu", "pool-builder", "pool"] : [.. policies, "pool"];
        }

        int size = Math.Min(4096, capacity / 2);
        var keys = Enumerable.Range(0, size * 2).Select(key).ToArray();
        foreach (var policy in policies)
        {
            Startup<TKey, TValue>(site, policy, capacity, comparer);
        }

        int[] counts = Environment.ProcessorCount >= 16 ? [1, 4, 16] : [1, 4];
        foreach (int threads in counts)
        {
            foreach (var operation in new[] { "hit", "miss", "fill" })
            {
                Trials(site, capacity, key, value, comparer, policies, threads, operation, size, keys);
            }
        }
    }

    private static void Startup<TKey, TValue>(string site, string policy, int capacity, IEqualityComparer<TKey>? comparer)
        where TKey : notnull
    {
        for (int trial = 0; trial <= 7; trial++)
        {
            long bytes = GC.GetAllocatedBytesForCurrentThread();
            long start = Stopwatch.GetTimestamp();
            var empty = new Store<TKey, TValue>(site, policy, capacity, comparer);
            double ns = Stopwatch.GetElapsedTime(start).TotalNanoseconds;
            bytes = GC.GetAllocatedBytesForCurrentThread() - bytes;
            GC.KeepAlive(empty);
            if (trial != 0)
            {
                Console.WriteLine($"{site},{policy},{capacity},0,startup,1,{trial},1,,{ns:F0},,{bytes},");
            }
        }
    }

    private static void Trials<TKey, TValue>(string site, int capacity, Func<int, TKey> key, TValue value, IEqualityComparer<TKey>? comparer, string[] policies, int threads, string operation, int size, TKey[] keys)
        where TKey : notnull
    {
        bool fill = operation == "fill";
        int length = fill ? 65536 : 262144;
        var inputs = fill ? Enumerable.Range(size * 2, length).Select(key).ToArray() : keys;
        for (int trial = 0; trial <= 7; trial++)
        {
            for (int p = 0; p < policies.Length; p++)
            {
                var policy = policies[(p + trial) % policies.Length];
                Sample(site, capacity, key, value, comparer, policy, threads, operation, size, inputs, trial, length);
            }
        }
    }

    private static void Sample<TKey, TValue>(string site, int capacity, Func<int, TKey> key, TValue value, IEqualityComparer<TKey>? comparer, string policy, int threads, string operation, int size, TKey[] inputs, int trial, int length)
        where TKey : notnull
    {
        bool fill = operation == "fill";
        var store = new Store<TKey, TValue>(site, policy, capacity, comparer);
        int initial = fill ? capacity : size;
        for (int i = 0; i < initial; i++)
        {
            store.Write(fill ? key(-i - 1) : inputs[i], value);
        }

        store.Drain();
        int offset = operation == "miss" ? size : 0;
        int iterations = length / threads;
        var result = Race(threads, worker => Loop(worker, threads, iterations, size, offset, inputs, fill, store, value));
        store.Drain();
        if (result.Hits != (operation == "hit" ? length : 0))
        {
            throw new InvalidOperationException($"{site}/{policy}/{operation} saw {result.Hits} hits");
        }

        if (trial > 0)
        {
            Console.WriteLine($"{site},{policy},{capacity},{initial},{operation},{threads},{trial},{length},{result.Hits},{result.Wall:F0},{result.Worker:F0},{result.Bytes},");
        }
    }

    private static int Loop<TKey, TValue>(int worker, int threads, int iterations, int size, int offset, TKey[] inputs, bool fill, Store<TKey, TValue> store, TValue value)
        where TKey : notnull
    {
        int sum = 0;
        int pos = worker * size / threads;
        int first = worker * iterations;
        for (int i = 0; i < iterations; i++)
        {
            var k = fill ? inputs[first + i] : inputs[offset + ((i + pos) % size)];
            if (store.Read(k))
            {
                sum++;
            }
            else if (fill)
            {
                store.Write(k, value);
            }
        }

        return sum;
    }

    private static (int Hits, double Wall, double Worker, long Bytes) Race(int threads, Func<int, int> operation)
    {
        using var ready = new CountdownEvent(threads);
        using var start = new ManualResetEventSlim();
        using var done = new CountdownEvent(threads);
        var workers = new Thread[threads];
        var hits = new int[threads];
        var durations = new double[threads];
        var finished = new long[threads];
        for (int i = 0; i < threads; i++)
        {
            int id = i;
            workers[i] = new Thread(() =>
            {
                ready.Signal();
                start.Wait();
                long begin = Stopwatch.GetTimestamp();
                hits[id] = operation(id);
                finished[id] = Stopwatch.GetTimestamp();
                durations[id] = Stopwatch.GetElapsedTime(begin, finished[id]).TotalNanoseconds;
                done.Signal();
            });
            workers[i].Start();
        }

        ready.Wait();
        long allocated = GC.GetTotalAllocatedBytes(true);
        long release = Stopwatch.GetTimestamp();
        start.Set();
        done.Wait();
        allocated = GC.GetTotalAllocatedBytes(true) - allocated;
        foreach (var worker in workers)
        {
            worker.Join();
        }

        return (hits.Sum(), Stopwatch.GetElapsedTime(release, finished.Max()).TotalNanoseconds, durations.Sum(), allocated);
    }
}
