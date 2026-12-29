// =============================================================================
// <copyright file="BoundedCache.Probes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using BitFaster.Caching;
using BitFaster.Caching.Lfu;
using BitFaster.Caching.Lru;

namespace Bifrost.Caching;

/// <summary>Comparison arms compiled only into this probe.</summary>
internal static partial class BoundedCache
{
    internal static ICache<TKey, TValue> ExpiringLru<TKey, TValue>(int capacity, IEqualityComparer<TKey>? comparer, TimeSpan ttl)
        where TKey : notnull =>
        new ConcurrentLruBuilder<TKey, TValue>()
            .WithConcurrencyLevel(Environment.ProcessorCount).WithCapacity(capacity)
            .WithKeyComparer(comparer ?? EqualityComparer<TKey>.Default).WithExpireAfterWrite(ttl).Build();

    internal static ICache<TKey, TValue> PriorEmbedding<TKey, TValue>(int capacity)
        where TKey : notnull =>
        new ConcurrentLfu<TKey, TValue>(capacity);
}
