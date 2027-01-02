// =============================================================================
// <copyright file="BoundedCacheTests.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using Bifrost.Caching;

using BitFaster.Caching;
using BitFaster.Caching.Scheduler;

namespace Bifrost.Tests.Caching;

/// <summary>
/// Tests of <see cref="BoundedCache"/>, the one constructor of in-memory caches (U-21): each default policy holds its
/// capacity without a background thread, honors its comparer, and removes a stale entry by value. The ledger
/// tests of <c>Bifrost.Infrastructure.Tests</c> cover the expiry after a write.
/// </summary>
[Property("Category", "Unit")]
public sealed class BoundedCacheTests
{
    private const int Capacity = 16;

    [Test]
    public async Task Lfu_DefaultMaintenanceRunsOnTheThreadPool()
    {
        var cache = BoundedCache.Lfu<int, string>(Capacity);
        await Assert.That(cache.GetType().GetProperty("Scheduler")?.GetValue(cache)).IsTypeOf<ThreadPoolScheduler>();
    }

    [Test]
    public async Task Lfu_ExplicitForegroundMaintenanceRunsOnTheCaller()
    {
        var cache = BoundedCache.Lfu<int, string>(Capacity, maintenance: CacheMaintenance.Foreground);
        await Assert.That(cache.GetType().GetProperty("Scheduler")?.GetValue(cache)).IsTypeOf<ForegroundScheduler>();
    }

    [Test]
    public async Task Lfu_AtomicFactoryHonorsTheComparerAndExpiryPolicy()
    {
        var cache = BoundedCache.Lfu<string, int>(
            Capacity, StringComparer.OrdinalIgnoreCase, TimeSpan.FromMinutes(1), CacheMaintenance.ThreadPool, atomicGetOrAdd: true);
        await Assert.That(cache.GetOrAdd("key", static _ => 1)).IsEqualTo(1);
        await Assert.That(cache.GetOrAdd("KEY", static _ => 2)).IsEqualTo(1);
        await Assert.That(cache.Policy.ExpireAfterWrite.HasValue).IsTrue();
    }

    [Test]
    public async Task Lru_ManyDistinctKeys_NeverHoldsMoreThanItsCapacity()
    {
        var cache = BoundedCache.Lru<int, string>(Capacity);

        for (int key = 0; key < 50 * Capacity; key++)
        {
            cache.AddOrUpdate(key, "value");
            await Assert.That(cache.Count).IsLessThanOrEqualTo(Capacity);
        }

        await Assert.That(cache.TryGet((50 * Capacity) - 1, out _)).IsTrue();
        await Assert.That(cache.TryGet(0, out _)).IsFalse();
    }

    /// <summary>Explicit foreground maintenance drains synchronously on the writing thread, so the bound holds without a wait.</summary>
    [Test]
    public async Task Lfu_ManyDistinctKeys_HoldsItsCapacityWithForegroundMaintenance()
    {
        var cache = BoundedCache.Lfu<int, string>(Capacity, maintenance: CacheMaintenance.Foreground);

        for (int key = 0; key < 50 * Capacity; key++)
        {
            cache.AddOrUpdate(key, "value");
        }

        await Assert.That(cache.Count).IsLessThanOrEqualTo(Capacity);
        await Assert.That(cache.Count).IsGreaterThan(0);
    }

    [Test]
    [Arguments(0)]
    [Arguments(2)]
    [Arguments(-1)]
    public async Task ACapacityBelowTheMinimumIsRejected(int capacity)
    {
        await Assert.That(() => BoundedCache.Lru<string, string>(capacity)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(() => BoundedCache.Lfu<string, string>(capacity)).Throws<ArgumentOutOfRangeException>();
        await Assert.That(BoundedCache.MinimumCapacity).IsEqualTo(3);
    }

    [Test]
    public async Task TheKeyComparerDecidesWhichKeysAreEqual()
    {
        var lru = BoundedCache.Lru<string, int>(Capacity, StringComparer.OrdinalIgnoreCase);
        var lfu = BoundedCache.Lfu<string, int>(Capacity, StringComparer.OrdinalIgnoreCase);
        var ordinal = BoundedCache.Lru<string, int>(Capacity);

        lru.AddOrUpdate("Key", 1);
        lfu.AddOrUpdate("Key", 1);
        ordinal.AddOrUpdate("Key", 1);

        await Assert.That(lru.TryGet("KEY", out _)).IsTrue();
        await Assert.That(lfu.TryGet("KEY", out _)).IsTrue();
        await Assert.That(ordinal.TryGet("KEY", out _)).IsFalse();
    }

    /// <summary>
    /// A reader that found a stale entry removes that entry and nothing else. A removal by key alone deletes the
    /// value that another writer stored after the read, which is the defect that the value-comparing form closes.
    /// </summary>
    [Test]
    public async Task AStaleRemovalLeavesANewerValueInPlace()
    {
        foreach (var cache in new[] { BoundedCache.Lru<string, string>(Capacity), BoundedCache.Lfu<string, string>(Capacity) })
        {
            cache.AddOrUpdate("step", "stale");
            await Assert.That(cache.TryGet("step", out string? read)).IsTrue();
            cache.AddOrUpdate("step", "fresh");

            bool removed = cache.TryRemove(new KeyValuePair<string, string>("step", read ?? "missing"));

            await Assert.That(removed).IsFalse();
            await Assert.That(cache.TryGet("step", out string? current)).IsTrue();
            await Assert.That(current).IsEqualTo("fresh");
            await Assert.That(cache.TryRemove(new KeyValuePair<string, string>("step", "fresh"))).IsTrue();
            await Assert.That(cache.TryGet("step", out _)).IsFalse();
        }
    }

    [Test]
    public async Task Lru_ObservedRemovals_ReportEachEviction()
    {
        var cache = BoundedCache.Lru<int, string>(Capacity, observeRemovals: true);
        var evicted = new List<int>();
        var events = cache.Events.Value ?? throw new InvalidOperationException("The cache raises no removal events.");
        events.ItemRemoved += (_, removal) => Record(evicted, removal);

        for (int key = 0; key < 4 * Capacity; key++)
        {
            cache.AddOrUpdate(key, "value");
        }

        await Assert.That(evicted).IsNotEmpty();
        await Assert.That(evicted.Count + cache.Count).IsEqualTo(4 * Capacity);
        await Assert.That(BoundedCache.Lru<int, string>(Capacity).Events.HasValue).IsFalse();
    }

    private static void Record(List<int> evicted, ItemRemovedEventArgs<int, string> removal)
    {
        if (removal.Reason == ItemRemovedReason.Evicted)
        {
            evicted.Add(removal.Key);
        }
    }
}
