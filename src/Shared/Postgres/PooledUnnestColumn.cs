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
using Npgsql;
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
/// Zero-allocation RAII <c>UNNEST</c> column buffer backed by <see cref="ArrayPool{T}.Shared"/> or a
/// caller-owned reusable slot array, exposing an exact-length <see cref="ArraySegment{T}"/> consumed by
/// <see cref="PgParamBuilder"/> so Npgsql serializes exactly <see cref="Count"/> elements without heap array allocation
/// (BFI011, BFI020, BFI026).
/// </summary>
/// <typeparam name="T">The PostgreSQL column element type.</typeparam>
[MustScopeResource]
[ResourcePrimitive]
internal readonly struct PooledUnnestColumn<T> : IDisposable
{
    private readonly T[]? array;
    private readonly int count;
    private readonly Ownership ownership;
    private readonly PooledLeaseToken lease;

    private PooledUnnestColumn(T[] array, int count, Ownership ownership)
    {
        this.array = array;
        this.count = count;
        this.ownership = ownership;
        this.lease = ownership == Ownership.Borrowed ? default : PooledLeaseToken.Acquire();
    }

    private PooledUnnestColumn(PooledUnnestColumn<T> owner)
    {
        this.array = owner.array;
        this.count = owner.count;
        this.lease = owner.lease;
        this.ownership = owner.ownership == Ownership.Borrowed ? Ownership.Borrowed : Ownership.View;
    }

    private enum Ownership
    {
        Borrowed,
        PreparedBorrow,
        Rental,
        View,
    }

    private T[]? ActiveBuffer =>
        this.ownership == Ownership.Borrowed || this.lease.IsActive ? this.array : null;

    /// <summary>Gets the exact logical row count of this column.</summary>
    public int Count => this.ActiveBuffer is null ? 0 : this.count;

    /// <summary>Gets a writable <see cref="Span{T}"/> of length <see cref="Count"/>.</summary>
    public Span<T> Span => this.ActiveBuffer is { } buf ? buf.AsSpan(0, this.count) : Span<T>.Empty;

    /// <summary>Gets an <see cref="ArraySegment{T}"/> of exact length <see cref="Count"/> for Npgsql array parameter binding.</summary>
    public ArraySegment<T> Segment =>
        this.ActiveBuffer is { } buf ? new ArraySegment<T>(buf, 0, this.count) : ArraySegment<T>.Empty;

    /// <summary>Gets or sets the element at <paramref name="index"/> within <see cref="Count"/>.</summary>
    /// <param name="index">The zero-based row index.</param>
    /// <returns>A reference to the column slot.</returns>
    public ref T this[int index]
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
            return new PooledUnnestColumn<T>(Array.Empty<T>(), 0, Ownership.Borrowed);
        }

        return new PooledUnnestColumn<T>(ArrayPool<T>.Shared.Rent(count), count, Ownership.Rental);
    }

    /// <summary>Rents a pooled <c>UNNEST</c> column and copies <paramref name="values"/> into it.</summary>
    /// <param name="values">The source span.</param>
    /// <returns>A scoped <see cref="PooledUnnestColumn{T}"/>.</returns>
    public static PooledUnnestColumn<T> CopyFrom(ReadOnlySpan<T> values)
    {
        if (values.IsEmpty)
        {
            return new PooledUnnestColumn<T>(Array.Empty<T>(), 0, Ownership.Borrowed);
        }

        T[] rented = ArrayPool<T>.Shared.Rent(values.Length);
        values.CopyTo(rented.AsSpan(0, values.Length));
        return new PooledUnnestColumn<T>(rented, values.Length, Ownership.Rental);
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
            return new PooledUnnestColumn<T>(Array.Empty<T>(), 0, Ownership.Borrowed);
        }

        T[] rented = ArrayPool<T>.Shared.Rent(count);
        try
        {
            for (int i = 0; i < count; i++)
            {
                rented[i] = values[i];
            }

            return new PooledUnnestColumn<T>(rented, count, Ownership.Rental);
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
        return new PooledUnnestColumn<T>(borrowedBuffer, borrowedBuffer.Length, Ownership.Borrowed);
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
        return new PooledUnnestColumn<T>(borrowedBuffer, count, Ownership.Borrowed);
    }

    /// <summary>A batch retains ownership. Its borrowed column stops exposing the array when the batch returns it.</summary>
    internal PooledUnnestColumn<T> Borrow() => new(this);

    /// <summary>A prepared slot owns its binding until disposal. Its caller keeps the underlying buffer.</summary>
    internal PooledUnnestColumn<T> BindBorrowed()
    {
        if (this.ownership != Ownership.Borrowed || this.array is not { } buffer)
        {
            throw new InvalidOperationException("A prepared borrow requires a caller-owned column.");
        }

        return this.count == 0 ? Rent(0) : new PooledUnnestColumn<T>(buffer, this.count, Ownership.PreparedBorrow);
    }

    /// <summary>Clears reference slots and returns the rented array to <see cref="ArrayPool{T}.Shared"/> when owned.</summary>
    public void Dispose() => this.Return(null);

    /// <summary>Only the copy winning the return may detach a prepared command's view.</summary>
    internal void Return(NpgsqlParameter<ArraySegment<T>>? parameter)
    {
        if (this.ownership is not (Ownership.Rental or Ownership.PreparedBorrow) ||
            this.array is not { } active || !this.lease.TryRelease())
        {
            return;
        }

        if (parameter is not null && ReferenceEquals(parameter.TypedValue.Array, active))
        {
            parameter.TypedValue = ArraySegment<T>.Empty;
        }

        if (this.ownership == Ownership.PreparedBorrow)
        {
            return;
        }

        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>())
        {
            active.AsSpan(0, this.count).Clear();
        }

        ArrayPool<T>.Shared.Return(active);
    }
}
