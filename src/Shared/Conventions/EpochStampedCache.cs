// =============================================================================
// <copyright file="EpochStampedCache.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading;

namespace Bifrost.Conventions.Shared;

/// <summary>
/// A lock-free epoch-stamped cache (DR-32) that prevents an in-flight cache-miss loader from
/// publishing a stale value after a concurrent key or global invalidation.
/// </summary>
/// <typeparam name="TKey">The cache key type.</typeparam>
/// <typeparam name="TValue">The cached value type.</typeparam>
internal sealed class EpochStampedCache<TKey, TValue>
    where TKey : notnull
{
    private readonly ConcurrentDictionary<TKey, CacheEntry> entries;
    private readonly ConcurrentDictionary<TKey, long> keyEpochs;
    private long globalEpoch;

    /// <summary>Initializes a new instance of the <see cref="EpochStampedCache{TKey, TValue}"/> class.</summary>
    /// <param name="comparer">Optional key equality comparer.</param>
    public EpochStampedCache(IEqualityComparer<TKey>? comparer = null)
    {
        this.entries = comparer is null
            ? new ConcurrentDictionary<TKey, CacheEntry>()
            : new ConcurrentDictionary<TKey, CacheEntry>(comparer);
        this.keyEpochs = comparer is null
            ? new ConcurrentDictionary<TKey, long>()
            : new ConcurrentDictionary<TKey, long>(comparer);
    }

    /// <summary>Gets the current number of stored entries.</summary>
    public int Count => this.entries.Count;

    /// <summary>Samples the epoch for <paramref name="key"/> before executing a miss load.</summary>
    /// <param name="key">The cache key.</param>
    /// <returns>The epoch stamp to pass to <see cref="TryPublish"/>.</returns>
    public EpochStamp SampleEpoch(TKey key)
    {
        var global = Interlocked.Read(ref this.globalEpoch);
        var keyEpoch = this.keyEpochs.TryGetValue(key, out var existing) ? existing : 0L;
        return new EpochStamp(global, keyEpoch);
    }

    /// <summary>Attempts a lock-free read of a non-invalidated value for <paramref name="key"/>.</summary>
    /// <param name="key">The cache key.</param>
    /// <param name="value">The cached value when present and current.</param>
    /// <returns><see langword="true"/> on a valid cache hit; otherwise <see langword="false"/>.</returns>
    public bool TryGet(TKey key, [MaybeNullWhen(false)] out TValue value)
    {
        if (this.entries.TryGetValue(key, out var entry) && this.IsCurrent(key, entry.Stamp))
        {
            value = entry.Value;
            return true;
        }

        value = default;
        return false;
    }

    /// <summary>
    /// Publishes <paramref name="value"/> for <paramref name="key"/> only if neither the key nor the
    /// global epoch has been invalidated since <paramref name="sampled"/> was captured.
    /// </summary>
    /// <param name="key">The cache key.</param>
    /// <param name="value">The loaded value.</param>
    /// <param name="sampled">The epoch sampled before loading <paramref name="value"/>.</param>
    /// <returns><see langword="true"/> when the value was published cleanly; <see langword="false"/> when rejected as stale.</returns>
    public bool TryPublish(TKey key, TValue value, EpochStamp sampled)
    {
        if (!this.IsCurrent(key, sampled))
        {
            return false;
        }

        var candidate = new CacheEntry(sampled, value);
        var stored = this.entries.AddOrUpdate(
            key,
            static (_, entry) => entry,
            static (_, existing, entry) => existing.Stamp.IsNewerThan(entry.Stamp) ? existing : entry,
            candidate);

        if (!ReferenceEquals(stored, candidate))
        {
            return false;
        }

        if (!this.IsCurrent(key, sampled))
        {
            // Value-comparing removal honors BFI018 and never removes a newer entry written concurrently.
            this.entries.TryRemove(new KeyValuePair<TKey, CacheEntry>(key, candidate));
            return false;
        }

        return true;
    }

    /// <summary>Invalidates a single key, blocking any in-flight load sampled before this call.</summary>
    /// <param name="key">The cache key to invalidate.</param>
    public void Invalidate(TKey key)
    {
        this.keyEpochs.AddOrUpdate(key, 1L, static (_, current) => current + 1L);
        if (this.entries.TryGetValue(key, out var existing))
        {
            this.entries.TryRemove(new KeyValuePair<TKey, CacheEntry>(key, existing));
        }
    }

    /// <summary>Invalidates every entry in the cache and fences all in-flight loads.</summary>
    public void InvalidateAll()
    {
        Interlocked.Increment(ref this.globalEpoch);
        this.entries.Clear();
    }

    private bool IsCurrent(TKey key, EpochStamp stamp)
    {
        if (Interlocked.Read(ref this.globalEpoch) != stamp.GlobalEpoch)
        {
            return false;
        }

        var currentKeyEpoch = this.keyEpochs.TryGetValue(key, out var existing) ? existing : 0L;
        return currentKeyEpoch == stamp.KeyEpoch;
    }

    /// <summary>An immutable epoch stamp captured before loading a cache miss.</summary>
    /// <param name="GlobalEpoch">The global invalidation epoch.</param>
    /// <param name="KeyEpoch">The per-key invalidation epoch.</param>
    internal readonly record struct EpochStamp(long GlobalEpoch, long KeyEpoch)
    {
        /// <summary>Returns whether this stamp strictly post-dates <paramref name="other"/>.</summary>
        /// <param name="other">The stamp to compare against.</param>
        /// <returns><see langword="true"/> when newer.</returns>
        public bool IsNewerThan(EpochStamp other) =>
            this.GlobalEpoch > other.GlobalEpoch
            || (this.GlobalEpoch == other.GlobalEpoch && this.KeyEpoch > other.KeyEpoch);
    }

    private sealed class CacheEntry(EpochStamp stamp, TValue value)
    {
        public EpochStamp Stamp { get; } = stamp;

        public TValue Value { get; } = value;
    }
}
