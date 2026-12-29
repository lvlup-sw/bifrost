// =============================================================================
// <copyright file="Extras.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Text.Json;
using Bifrost.Caching;
using BitFaster.Caching;

namespace CachePolicyBenchmarks;

internal static partial class Program
{
    private static void Extras()
    {
        Retained<(string, string)>("scopes");
        Retained<(string, string, int, string)>("runs");
        int[] counts = Environment.ProcessorCount >= 16 ? [1, 4, 16] : [1, 4];
        foreach (int threads in counts)
        {
            for (int trial = 0; trial <= 7; trial++)
            {
                Compare(threads, trial, trial % 2 == 1);
                Compare(threads, trial, trial % 2 == 0);
            }
        }
    }

    private static void Compare(int threads, int trial, bool atomic)
    {
        Factories(threads, trial, atomic);
        Expiry(threads, trial, atomic ? "lfu" : "lru");
    }

    private static void Retained<TKey>(string site)
        where TKey : notnull
    {
        foreach (var policy in new[] { "dict", "lru", "lfu" })
        {
            HeapDelta<TKey>(site, policy);
            for (int trial = 1; trial <= 7; trial++)
            {
                long bytes = HeapDelta<TKey>(site, policy);
                Console.WriteLine($"{site},{policy},65536,0,retained,1,{trial},16,,,,{bytes},");
            }
        }
    }

    private static long HeapDelta<TKey>(string site, string policy)
        where TKey : notnull
    {
        var stores = new Store<TKey, byte>[16];
        long before = GC.GetTotalMemory(true);
        for (int i = 0; i < stores.Length; i++)
        {
            stores[i] = new Store<TKey, byte>(site, policy, 65536, null);
        }

        long delta = GC.GetTotalMemory(true) - before;
        GC.KeepAlive(stores);
        return delta;
    }

    private static void Expiry(int threads, int trial, string policy)
    {
        const int size = 4096;
        var store = new Store<(string, string), object>("ledger", policy, 10000, new PairComparer(false), TimeSpan.FromMilliseconds(50));
        var keys = Enumerable.Range(0, size).Select(i => ("step", $"{i:x64}")).ToArray();
        object payload = new();
        foreach (var key in keys)
        {
            store.Write(key, payload);
        }

        if (!keys.All(store.Read))
        {
            throw new InvalidOperationException("Expiry warm-up failed");
        }

        Thread.Sleep(80);
        var result = Race(threads, worker =>
        {
            int hits = 0;
            for (int i = worker; i < keys.Length; i += threads)
            {
                hits += store.Read(keys[i]) ? 1 : 0;
            }

            return hits;
        });
        if (result.Hits != 0)
        {
            throw new InvalidOperationException("Expected all entries to expire");
        }

        if (trial > 0)
        {
            Console.WriteLine($"ledger,{policy},10000,{size},expired,{threads},{trial},{size},0,{result.Wall:F0},{result.Worker:F0},{result.Bytes},");
        }
    }

    private static void Factories(int threads, int trial, bool atomic)
    {
        var cache = BoundedCache.Lfu<string, int>(256, StringComparer.Ordinal, atomicGetOrAdd: atomic);
        var jobs = Enumerable.Range(0, 64).ToDictionary(i => $"job{i}@1", i => new { model = $"m{i}" });
        var keys = Enumerable.Range(0, 128).Select(i => JsonSerializer.Serialize(new { id = i, settings = new { workerInference = jobs } })).ToArray();
        using var sync = new Barrier(threads);
        int loads = 0;
        Func<string, int> load = json =>
        {
            Interlocked.Increment(ref loads);
            using var document = JsonDocument.Parse(json);
            return document.RootElement.GetProperty("settings").GetProperty("workerInference").EnumerateObject().Count();
        };

        foreach (string kind in new[] { "cold", "warm" })
        {
            loads = 0;
            int rounds = kind == "cold" ? 1 : 128;
            int operations = rounds * threads * keys.Length;
            var result = Race(threads, worker => ParseBatch(cache, keys, load, sync, rounds));
            if (result.Hits != operations || (kind == "warm" && loads != 0) || (kind == "cold" && atomic && loads != keys.Length))
            {
                throw new InvalidOperationException("Factory invariant failed");
            }

            if (trial == 0)
            {
                continue;
            }

            string policy = atomic ? "atomic" : "lfu";
            Console.WriteLine($"manifest,{policy},256,128,{kind},{threads},{trial},{operations},,{result.Wall:F0},{result.Worker:F0},{result.Bytes},{loads}");
        }
    }

    private static int ParseBatch(ICache<string, int> cache, string[] keys, Func<string, int> load, Barrier sync, int rounds)
    {
        int valid = 0;
        for (int i = 0; i < rounds * keys.Length; i++)
        {
            if (rounds == 1)
            {
                sync.SignalAndWait();
            }

            valid += cache.GetOrAdd(keys[i % keys.Length], load) == 64 ? 1 : 0;
        }

        return valid;
    }
}
