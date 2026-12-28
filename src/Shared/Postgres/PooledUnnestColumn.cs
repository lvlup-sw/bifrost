// =============================================================================
// <copyright file="PooledUnnestColumn.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading;
#if BIFROST_SCHEMA_LOCAL
using Bifrost.Schema.Conventions;

namespace Bifrost.Schema.Postgres;
#else
using Bifrost.Conventions;

namespace Bifrost.Postgres;
#endif

/// <summary>
/// Zero-allocation RAII <c>UNNEST</c> column buffer backed by <see cref="ArrayPool{T}.Shared"/> or a
/// caller-owned reusable slot array, exposing an exact-length <see cref="ArraySegment{T}"/> consumed by
/// <see cref="PgParamBuilder"/> so Npgsql serializes exactly <see cref="Count"/> elements without heap array allocation
/// (BFI011, BFI020, BFI026).
/// </summary>
/// <typeparam name="T">The PostgreSQL column element type.</typeparam>
[MustScopeResource]
[ResourcePrimitive]
internal struct PooledUnnestColumn<T> : IDisposable
{
    private T[]? array;
    private int count;
    private bool returnToPool;

    private PooledUnnestColumn(T[]? array, int count, bool returnToPool)
    {
        this.array = array;
        this.count = count;
        this.returnToPool = returnToPool;
    }

    /// <summary>Gets the exact logical row count of this column.</summary>
    public readonly int Count => this.count;

    /// <summary>Gets a writable <see cref="Span{T}"/> of length <see cref="Count"/>.</summary>
    public readonly Span<T> Span => this.array is { } buf ? buf.AsSpan(0, this.count) : Span<T>.Empty;

    /// <summary>Gets an <see cref="ArraySegment{T}"/> of exact length <see cref="Count"/> for Npgsql array parameter binding.</summary>
    public readonly ArraySegment<T> Segment =>
        this.array is { } buf ? new ArraySegment<T>(buf, 0, this.count) : ArraySegment<T>.Empty;

    /// <summary>Gets or sets the element at <paramref name="index"/> within <see cref="Count"/>.</summary>
    /// <param name="index">The zero-based row index.</param>
    /// <returns>A reference to the column slot.</returns>
    public readonly ref T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => ref this.Span[index];
    }

    /// <summary>Rents a pooled <c>UNNEST</c> column of <paramref name="count"/> rows from <see cref="ArrayPool{T}.Shared"/>.</summary>
    /// <param name="count">The exact logical row count.</param>
    /// <returns>A scoped <see cref="PooledUnnestColumn{T}"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static PooledUnnestColumn<T> Rent(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        if (count == 0)
        {
            return new PooledUnnestColumn<T>(Array.Empty<T>(), 0, returnToPool: false);
        }

        return new PooledUnnestColumn<T>(ArrayPool<T>.Shared.Rent(count), count, returnToPool: true);
    }

    /// <summary>Rents a pooled <c>UNNEST</c> column and copies <paramref name="values"/> into it.</summary>
    /// <param name="values">The source span.</param>
    /// <returns>A scoped <see cref="PooledUnnestColumn{T}"/>.</returns>
    public static PooledUnnestColumn<T> CopyFrom(ReadOnlySpan<T> values)
    {
        if (values.IsEmpty)
        {
            return new PooledUnnestColumn<T>(Array.Empty<T>(), 0, returnToPool: false);
        }

        T[] rented = ArrayPool<T>.Shared.Rent(values.Length);
        values.CopyTo(rented.AsSpan(0, values.Length));
        return new PooledUnnestColumn<T>(rented, values.Length, returnToPool: true);
    }

    /// <summary>Rents a pooled <c>UNNEST</c> column and copies <paramref name="values"/> into it.</summary>
    /// <param name="values">The source read-only list.</param>
    /// <returns>A scoped <see cref="PooledUnnestColumn{T}"/>.</returns>
    public static PooledUnnestColumn<T> CopyFrom(IReadOnlyList<T> values)
    {
        ArgumentNullException.ThrowIfNull(values);
        int count = values.Count;
        if (count == 0)
        {
            return new PooledUnnestColumn<T>(Array.Empty<T>(), 0, returnToPool: false);
        }

        T[] rented = ArrayPool<T>.Shared.Rent(count);
        try
        {
            for (int i = 0; i < count; i++)
            {
                rented[i] = values[i];
            }

            return new PooledUnnestColumn<T>(rented, count, returnToPool: true);
        }
        catch
        {
            ArrayPool<T>.Shared.Return(rented, clearArray: RuntimeHelpers.IsReferenceOrContainsReferences<T>());
            throw;
        }
    }

    /// <summary>Views an exact-length caller-owned array until its command has executed.</summary>
    public static PooledUnnestColumn<T> WrapBorrowed(T[] borrowedBuffer)
    {
        ArgumentNullException.ThrowIfNull(borrowedBuffer);
        return new PooledUnnestColumn<T>(borrowedBuffer, borrowedBuffer.Length, returnToPool: false);
    }

    /// <summary>Wraps a caller-owned reusable array buffer of at least <paramref name="count"/> elements without returning it to <see cref="ArrayPool{T}.Shared"/>.</summary>
    /// <param name="borrowedBuffer">The caller-owned backing array.</param>
    /// <param name="count">The active row count.</param>
    /// <returns>A non-owning <see cref="PooledUnnestColumn{T}"/> view.</returns>
    public static PooledUnnestColumn<T> WrapBorrowed(T[] borrowedBuffer, int count)
    {
        ArgumentNullException.ThrowIfNull(borrowedBuffer);
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, borrowedBuffer.Length);
        return new PooledUnnestColumn<T>(borrowedBuffer, count, returnToPool: false);
    }

    /// <summary>Clears reference slots and returns the rented array to <see cref="ArrayPool{T}.Shared"/> when owned.</summary>
    public void Dispose()
    {
        var active = Interlocked.Exchange(ref this.array, null);
        int activeCount = this.count;
        bool owned = this.returnToPool;
        this.count = 0;
        this.returnToPool = false;
        if (!owned || active is null || active.Length == 0)
        {
            return;
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>() && activeCount > 0)
        {
            active.AsSpan(0, Math.Min(activeCount, active.Length)).Clear();
        }

        ArrayPool<T>.Shared.Return(active);
    }
}
