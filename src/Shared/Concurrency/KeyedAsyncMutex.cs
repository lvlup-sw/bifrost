// =============================================================================
// <copyright file="KeyedAsyncMutex.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Buffers;
using Bifrost.Conventions;

namespace Bifrost.Concurrency;

/// <summary>
/// Reference-counted per-key asynchronous mutex map that automatically evicts and disposes idle
/// <see cref="SemaphoreSlim"/> gates as soon as the last holder or waiter releases its <see cref="Lease"/>
/// (BFI011, BFI018, BFI026). Eliminates unbounded <c>ConcurrentDictionary&lt;TKey, SemaphoreSlim&gt;</c> leaks.
/// </summary>
/// <typeparam name="TKey">The gate key type.</typeparam>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class KeyedAsyncMutex<TKey> : IDisposable
    where TKey : notnull
{
    private readonly Lock sync = new();
    private readonly Dictionary<TKey, Entry> entries;
    private bool disposed;

    /// <summary>Initializes a new instance of the <see cref="KeyedAsyncMutex{TKey}"/> class.</summary>
    /// <param name="comparer">Optional key equality comparer.</param>
    public KeyedAsyncMutex(IEqualityComparer<TKey>? comparer = null)
    {
        this.entries = new Dictionary<TKey, Entry>(comparer);
    }

    /// <summary>Gets the number of currently active (held or contested) keys in the map.</summary>
    public int ActiveKeyCount
    {
        get
        {
            using var guard = this.sync.EnterScope();
            return this.entries.Count;
        }
    }

    /// <summary>Attempts to acquire exclusive access for <paramref name="key"/> without waiting.</summary>
    /// <param name="key">The target key.</param>
    /// <param name="lease">The acquired lease when this method returns <see langword="true"/>.</param>
    /// <returns><see langword="true"/> when the gate was immediately acquired; otherwise <see langword="false"/>.</returns>
    public bool TryAcquire(TKey key, out Lease lease)
    {
        using var guard = this.sync.EnterScope();
        ObjectDisposedException.ThrowIf(this.disposed, this);
        if (!this.entries.TryGetValue(key, out Entry? entry))
        {
            entry = new Entry();
            this.entries.Add(key, entry);
        }

        if (!entry.Semaphore.Wait(0))
        {
            lease = default;
            return false;
        }

        entry.RefCount++;
        lease = new Lease(this, key, entry);
        return true;
    }

    /// <summary>Acquires exclusive asynchronous access for <paramref name="key"/>.</summary>
    /// <param name="key">The target key.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A scoped <see cref="Lease"/> that releases and evicts <paramref name="key"/> when idle.</returns>
    public async ValueTask<Lease> AcquireAsync(TKey key, CancellationToken cancellationToken = default)
    {
        Entry entry = this.RetainEntry(key);
        try
        {
            await entry.Semaphore.WaitAsync(cancellationToken);
            return new Lease(this, key, entry);
        }
        catch
        {
            this.DropReference(key, entry);
            throw;
        }
    }

    /// <summary>Close admission. Each live key still has an owner or waiter to dispose it on its last return.</summary>
    public void Dispose()
    {
        using var guard = this.sync.EnterScope();
        this.disposed = true;
        this.entries.Clear();
    }

    private Entry RetainEntry(TKey key)
    {
        using var guard = this.sync.EnterScope();
        ObjectDisposedException.ThrowIf(this.disposed, this);
        if (!this.entries.TryGetValue(key, out Entry? entry))
        {
            entry = new Entry();
            this.entries.Add(key, entry);
        }

        entry.RefCount++;
        return entry;
    }

    private void DropReference(TKey key, Entry entry)
    {
        bool shouldDispose = false;
        using (this.sync.EnterScope())
        {
            entry.RefCount--;
            if (entry.RefCount == 0)
            {
                this.entries.Remove(key);
                shouldDispose = true;
            }
        }

        if (shouldDispose)
        {
            entry.Semaphore.Dispose();
        }
    }

    /// <summary>Pooled RAII lease for a single key in <see cref="KeyedAsyncMutex{TKey}"/>.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal readonly struct Lease : IDisposable
    {
        private readonly TKey key;
        private readonly KeyedAsyncMutex<TKey>? owner;
        private readonly Entry? entry;
        private readonly PooledLeaseToken token;

        internal Lease(KeyedAsyncMutex<TKey> owner, TKey key, Entry entry)
        {
            this.owner = owner;
            this.key = key;
            this.entry = entry;
            this.token = PooledLeaseToken.Acquire();
        }

        /// <summary>Releases the key's gate and evicts it when no waiters remain.</summary>
        public void Dispose()
        {
            if (!this.token.TryRelease() || this.owner is null || this.entry is null)
            {
                return;
            }

            this.entry.Semaphore.Release();
            this.owner.DropReference(this.key, this.entry);
        }
    }

    internal sealed class Entry
    {
        public readonly SemaphoreSlim Semaphore = new(1, 1);
        public int RefCount;
    }
}
