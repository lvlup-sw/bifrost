// =============================================================================
// <copyright file="PooledUnnestBatch.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Collections.Generic;
using System.Threading;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Buffers;
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Buffers;
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Keeps pooled columns alive when their parameters move from a short-lived command to a batch.
/// Scope the owner around both construction and execution. Disposing a borrowed column view does
/// not return its backing array while a command or batch may still read it.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal readonly struct PooledUnnestBatch : IDisposable
{
    [ThreadStatic]
    private static Storage? cached;

    private readonly Storage? storage;
    private readonly PooledLeaseToken lease;

    private PooledUnnestBatch(Storage storage)
    {
        this.storage = storage;
        this.lease = PooledLeaseToken.Acquire();
    }

    internal static PooledUnnestBatch Open()
    {
        var state = cached ?? new Storage();
        cached = null;
        return new(state);
    }

    internal PooledUnnestColumn<T> Rent<T>(int count)
    {
        var state = this.storage ?? throw new ObjectDisposedException(nameof(PooledUnnestBatch));
        lock (state.Gate)
        {
            ObjectDisposedException.ThrowIf(!this.lease.IsActive, typeof(PooledUnnestBatch));
            if (!state.Columns.TryGetValue(typeof(T), out var columns))
            {
                columns = new Columns<T>();
                state.Columns.Add(typeof(T), columns);
            }

            return ((Columns<T>)columns).Rent(count);
        }
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (this.storage is not { } state || !this.lease.TryRelease())
        {
            return;
        }

        lock (state.Gate)
        {
            foreach (var columns in state.Columns.Values)
            {
                columns.Release();
            }
        }

        cached ??= state;
    }

    private interface IColumns
    {
        void Release();
    }

    private sealed class Storage
    {
        internal readonly Lock Gate = new();
        internal readonly Dictionary<Type, IColumns> Columns = new();
    }

    private sealed class Columns<T> : IColumns
    {
        private readonly List<PooledUnnestColumn<T>> owned = [];

        internal PooledUnnestColumn<T> Rent(int count)
        {
            this.owned.EnsureCapacity(checked(this.owned.Count + 1));
            this.owned.Add(PooledUnnestColumn<T>.Rent(count));
            return this.owned[^1].Borrow();
        }

        public void Release()
        {
            foreach (var column in this.owned)
            {
                column.Dispose();
            }

            this.owned.Clear();
            if (this.owned.Capacity > 512)
            {
                this.owned.TrimExcess();
            }
        }
    }
}
