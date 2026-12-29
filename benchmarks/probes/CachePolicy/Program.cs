// =============================================================================
// <copyright file="Program.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Collections.Concurrent;
using System.Globalization;
using Bifrost.Caching;
using BitFaster.Caching;
using BitFaster.Caching.Lfu;

namespace CachePolicyBenchmarks;

internal static partial class Program
{
    private static void Main(string[] args)
    {
        CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
        var mode = args.Single();
        Console.Error.WriteLine($"{Environment.Version}, {Environment.ProcessorCount} processors, {typeof(ICache<,>).Assembly.FullName}");
        Console.WriteLine("site,policy,capacity,working_set,case,threads,trial,operations,hits,wall_ns,worker_ns,allocated_bytes,loads");
        if (mode == "extras")
        {
            Extras();
            return;
        }

        Run("scopes", 65536, i => ("tenant", $"scope-{i}"), (byte)1, mode);
        Run("runs", 65536, i => ("tenant", "workflow", 1, $"scope-{i}"), (byte)1, mode);
        Run("embedding", 10000, i => new EmbeddingKey((ulong)i * 11400714819323198485UL, (ulong)i * 67867967), new Half[768], mode);
        Run("ledger", 10000, i => ("step", $"{i:x64}"), new object(), mode, new PairComparer(false));
        Run("belief", 100000, i => ($"agent-{i}", "task"), new object(), mode, new PairComparer(true));
        Run("artifact", 10000, i => ("category", (long)i), new byte[256], mode);
        Run("deployment", 4096, i => ($"job-{i}", 1), "job:1", mode);
        Run("manifest", 256, i => $"{{\"job\":{i}}}", new object(), mode, StringComparer.Ordinal);
        Run("activation", 256, i => ("scope", $"identity-{i}", "graph"), new object(), mode);
        Run("wake", 16384, i => new Scope("service", "tenant", $"key-{i}"), new object(), mode);
        Run("cron", 4096, i => $"{i % 60} {i / 60 % 24} {1 + (i / 1440)} * *", new object(), mode, StringComparer.Ordinal);
        Run("zone", 4096, i => $"zone-{i}", TimeZoneInfo.Utc, mode, StringComparer.Ordinal);
    }

    private static void Run<TKey, TValue>(string site, int capacity, Func<int, TKey> key, TValue value, string mode, IEqualityComparer<TKey>? comparer = null)
        where TKey : notnull
    {
        if (mode == "scheduler" && site != "embedding")
        {
            return;
        }

        bool server = site is "scopes" or "runs";
        string[] policies = server ? ["dict", "lru", "lfu"] : ["lru", "lfu"];
        if (mode != "traces")
        {
            Measure(site, capacity, key, value, mode, comparer, policies);
            return;
        }

        var keys = Enumerable.Range(0, 4 * capacity).Select(key).ToArray();
        foreach (int size in new[] { capacity * 2, capacity, capacity / 2 })
        {
            foreach (var pattern in new[] { "skew", "scan", "moving" })
            {
                Trace(site, capacity, keys, value, comparer, policies, size, pattern);
            }
        }
    }

    private static void Trace<TKey, TValue>(string site, int capacity, TKey[] keys, TValue value, IEqualityComparer<TKey>? comparer, string[] policies, int size, string pattern)
        where TKey : notnull
    {
        for (int trial = 1; trial <= 3; trial++)
        {
            var trace = Generate(size, pattern, trial);
            int warm = trace.Length / 4;
            foreach (var policy in policies)
            {
                var store = new Store<TKey, TValue>(site, policy, capacity, comparer);
                int hits = Replay(store, keys, value, trace, warm);
                Console.WriteLine($"{site},{policy},{capacity},{size},{pattern},1,{trial},{trace.Length - warm},{hits},,,,");
            }
        }
    }

    private static int[] Generate(int size, string pattern, int trial)
    {
        var random = new Random(734 + trial);
        int cycles = Math.Max(8, 32768 / size);
        int[] trace = new int[cycles * size];
        for (int i = 0; i < trace.Length; i++)
        {
            int hot = size / 10;
            trace[i] = pattern switch
            {
                "scan" => i % size,
                "skew" => random.Next(10) < 9 ? random.Next(hot) : random.Next(hot, size),
                _ => random.Next(size) + (((i / (size * 2)) % 2) * size),
            };
        }

        return trace;
    }

    private static int Replay<TKey, TValue>(Store<TKey, TValue> store, TKey[] keys, TValue value, int[] trace, int warm)
        where TKey : notnull
    {
        int hits = 0;
        for (int i = 0; i < trace.Length; i++)
        {
            var k = keys[trace[i]];
            if (!store.Read(k))
            {
                store.Write(k, value);
            }
            else if (i >= warm)
            {
                hits++;
            }
        }

        return hits;
    }

    private sealed record Scope(string Service, string Tenant, string Key);

    private readonly record struct EmbeddingKey(ulong High, ulong Low)
    {
        public override int GetHashCode() => unchecked((int)(High ^ (High >> 32) ^ Low ^ (Low >> 32)));
    }

    private sealed class PairComparer(bool belief) : IEqualityComparer<(string, string)>
    {
        public bool Equals((string, string) x, (string, string) y) => x == y;

        public int GetHashCode((string, string) pair)
        {
            int first = StringComparer.Ordinal.GetHashCode(pair.Item1);
            int second = StringComparer.Ordinal.GetHashCode(pair.Item2);
            return belief ? unchecked((first * 397) ^ second) : HashCode.Combine(first, second);
        }
    }

    private sealed class Store<TKey, TValue>
        where TKey : notnull
    {
        private readonly ICache<TKey, TValue>? cache;
        private readonly ConcurrentDictionary<TKey, TValue>? dictionary;
        private readonly bool runs;
        private int count;

        public Store(string site, string policy, int capacity, IEqualityComparer<TKey>? comparer, TimeSpan? expiry = null)
        {
            this.runs = site == "runs";
            if (policy == "dict")
            {
                this.dictionary = new(64, this.runs ? 32768 : 64);
                return;
            }

            if (site == "ledger")
            {
                expiry ??= TimeSpan.FromHours(1);
            }

            this.cache = policy switch
            {
                "lru" when expiry is { } ttl => BoundedCache.ExpiringLru<TKey, TValue>(capacity, comparer, ttl),
                "lru" => BoundedCache.Lru<TKey, TValue>(capacity, comparer, observeRemovals: site == "belief"),
                "lfu" => BoundedCache.Lfu<TKey, TValue>(capacity, comparer, expiry),
                "pool-builder" => BoundedCache.Lfu<TKey, TValue>(capacity, comparer, expiry, CacheMaintenance.ThreadPool),
                "pool" => BoundedCache.PriorEmbedding<TKey, TValue>(capacity),
                _ => throw new ArgumentException(policy),
            };
            if (policy == "pool" && this.cache is ConcurrentLfu<TKey, TValue> prior && prior.Scheduler is not BitFaster.Caching.Scheduler.ThreadPoolScheduler)
            {
                throw new InvalidOperationException(prior.Scheduler.GetType().Name);
            }

            if (site == "belief" && this.cache.Events is { HasValue: true, Value: { } events })
            {
                events.ItemRemoved += static (_, _) => { };
            }
        }

        public bool Read(TKey key) => this.dictionary is { } map ? map.ContainsKey(key) : this.Cache.TryGet(key, out _);

        public void Write(TKey key, TValue value)
        {
            if (this.dictionary is { } map)
            {
                if (!this.runs)
                {
                    map.TryAdd(key, value);
                }
                else if (Volatile.Read(ref this.count) < 65536 && map.TryAdd(key, value))
                {
                    Interlocked.Increment(ref this.count);
                }
            }
            else
            {
                this.Cache.AddOrUpdate(key, value);
            }
        }

        public void Drain()
        {
            if (this.cache is ConcurrentLfu<TKey, TValue> lfu)
            {
                lfu.DoMaintenance();
            }
            else if (this.cache is { } other)
            {
                other.GetType().GetMethod("DoMaintenance", Type.EmptyTypes)?.Invoke(other, null);
            }
        }

        private ICache<TKey, TValue> Cache => this.cache ?? throw new InvalidOperationException();
    }
}
