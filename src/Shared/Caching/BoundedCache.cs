// =============================================================================
// <copyright file="BoundedCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using BitFaster.Caching;
using BitFaster.Caching.Lfu;
using BitFaster.Caching.Lru;
using BitFaster.Caching.Scheduler;

namespace Bifrost.Caching;

/// <summary>Where W-TinyLFU drains its policy buffers.</summary>
internal enum CacheMaintenance
{
    /// <summary>The calling thread performs maintenance.</summary>
    Foreground,

    /// <summary>The thread pool performs maintenance.</summary>
    ThreadPool,
}

/// <summary>
/// Canonical constructor of bounded in-memory caches (U-21, BFI021). LFU uses thread-pool maintenance
/// by default so concurrent readers never stall on foreground policy buffer drains.
/// </summary>
/// <remarks>
/// <para>
/// A cache holds values that the host can compute or read again. State that must not be lost, such as a registry
/// or replay history, is not a cache and does not belong here.
/// </para>
/// <para>
/// Remove an entry that a read found stale with the value-comparing
/// <c>TryRemove(new KeyValuePair&lt;TKey, TValue&gt;(key, stale))</c>, so that the removal cannot delete a newer
/// value that another thread stored after the read.
/// </para>
/// </remarks>
internal static partial class BoundedCache
{
    /// <summary>The smallest capacity that the eviction policies accept.</summary>
    internal const int MinimumCapacity = 3;

    /// <summary>
    /// Builds a cache that evicts the least recently used entry. Use it when a recent key is likely to be read
    /// again soon, such as the scope of a run in progress.
    /// </summary>
    /// <typeparam name="TKey">The key type.</typeparam>
    /// <typeparam name="TValue">The value type.</typeparam>
    /// <param name="capacity">The most entries that the cache holds, at least <see cref="MinimumCapacity"/>.</param>
    /// <param name="comparer">The key comparer, or null for the default comparer of the key type.</param>
    /// <param name="observeRemovals">True to raise <c>Events.ItemRemoved</c> for each removal and eviction.</param>
    /// <returns>The cache.</returns>
    public static ICache<TKey, TValue> Lru<TKey, TValue>(
        int capacity,
        IEqualityComparer<TKey>? comparer = null,
        bool observeRemovals = false)
        where TKey : notnull
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, MinimumCapacity);
        var builder = new ConcurrentLruBuilder<TKey, TValue>()
            .WithConcurrencyLevel(Environment.ProcessorCount)
            .WithCapacity(capacity)
            .WithKeyComparer(comparer ?? EqualityComparer<TKey>.Default);
        return observeRemovals ? builder.WithMetrics().Build() : builder.Build();
    }

    /// <summary>
    /// Builds a cache that keeps the most frequently used entries (W-TinyLFU). Use it when a small set of keys
    /// takes most of the reads, such as parsed expressions or memoized results.
    /// </summary>
    /// <typeparam name="TKey">The key type.</typeparam>
    /// <typeparam name="TValue">The value type.</typeparam>
    /// <param name="capacity">The most entries that the cache holds, at least <see cref="MinimumCapacity"/>.</param>
    /// <param name="comparer">The key comparer, or null for the default comparer of the key type.</param>
    /// <param name="expireAfterWrite">The time after a write at which an entry expires, or null for no expiry.</param>
    /// <param name="maintenance">Where to run policy maintenance. Defaults to <see cref="CacheMaintenance.ThreadPool"/>.</param>
    /// <param name="atomicGetOrAdd">Coalesce concurrent synchronous loads of the same key.</param>
    /// <returns>The cache.</returns>
    public static ICache<TKey, TValue> Lfu<TKey, TValue>(
        int capacity,
        IEqualityComparer<TKey>? comparer = null,
        TimeSpan? expireAfterWrite = null,
        CacheMaintenance maintenance = CacheMaintenance.ThreadPool,
        bool atomicGetOrAdd = false)
        where TKey : notnull
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(capacity, MinimumCapacity);
        var builder = new ConcurrentLfuBuilder<TKey, TValue>()
            .WithConcurrencyLevel(Environment.ProcessorCount)
            .WithCapacity(capacity)
            .WithScheduler(maintenance switch
            {
                CacheMaintenance.Foreground => new ForegroundScheduler(),
                CacheMaintenance.ThreadPool => new ThreadPoolScheduler(),
                _ => throw new ArgumentOutOfRangeException(nameof(maintenance)),
            })
            .WithKeyComparer(comparer ?? EqualityComparer<TKey>.Default);
        if (expireAfterWrite is { } lifetime)
        {
            builder = builder.WithExpireAfterWrite(lifetime);
        }

        return atomicGetOrAdd ? builder.WithAtomicGetOrAdd().Build() : builder.Build();
    }
}
