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
            this.DecrementRefOnly(key, entry);
            throw;
        }
    }

    /// <summary>Disposes any remaining unheld entries and marks the map disposed.</summary>
    public void Dispose()
    {
        List<Entry>? snapshot = this.DrainEntriesForDispose();
        if (snapshot is null)
        {
            return;
        }

        for (int i = 0; i < snapshot.Count; i++)
        {
            if (snapshot[i].RefCount == 0)
            {
                snapshot[i].Semaphore.Dispose();
            }
        }
    }

    private List<Entry>? DrainEntriesForDispose()
    {
        using var guard = this.sync.EnterScope();
        if (this.disposed)
        {
            return null;
        }

        this.disposed = true;
        if (this.entries.Count == 0)
        {
            return null;
        }

        var snapshot = new List<Entry>(this.entries.Values);
        this.entries.Clear();
        return snapshot;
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

    private void ReleaseAndDecrement(TKey key, Entry entry)
    {
        bool shouldDispose = false;
        using (this.sync.EnterScope())
        {
            entry.Semaphore.Release();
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

    private void DecrementRefOnly(TKey key, Entry entry)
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

    /// <summary>Zero-allocation RAII lease for a single key in <see cref="KeyedAsyncMutex{TKey}"/>.</summary>
    [MustScopeResource]
    [ResourcePrimitive]
    internal struct Lease : IDisposable
    {
        private readonly TKey key;
        private KeyedAsyncMutex<TKey>? owner;
        private Entry? entry;

        internal Lease(KeyedAsyncMutex<TKey> owner, TKey key, Entry entry)
        {
            this.owner = owner;
            this.key = key;
            this.entry = entry;
        }

        /// <summary>Releases the key's gate and evicts it when no waiters remain.</summary>
        public void Dispose()
        {
            var activeOwner = Interlocked.Exchange(ref this.owner, null);
            var activeEntry = this.entry;
            this.entry = null;
            if (activeOwner is not null && activeEntry is not null)
            {
                activeOwner.ReleaseAndDecrement(this.key, activeEntry);
            }
        }
    }

    internal sealed class Entry
    {
        public readonly SemaphoreSlim Semaphore = new(1, 1);
        public int RefCount;
    }
}
