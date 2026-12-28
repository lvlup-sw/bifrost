// =============================================================================
// <copyright file="PooledArrayLease.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using System.Threading;
#if NETSTANDARD2_0
using Bifrost.Generators.Conventions;
#else
using Bifrost.Conventions;
#endif

namespace Bifrost.Buffers;

/// <summary>
/// Zero-allocation RAII lease over a rented <see cref="ArrayPool{T}.Shared"/> buffer (BFI011, BFI021, BFI026).
/// Exposes <see cref="Span"/> and <see cref="Memory"/> sliced to the exact requested length and automatically
/// clears reference-bearing elements on disposal.
/// </summary>
/// <typeparam name="T">The buffer element type.</typeparam>
[MustScopeResource]
[ResourcePrimitive]
internal struct PooledArrayLease<T> : IDisposable
{
    private T[]? array;
    private int length;

    private PooledArrayLease(T[]? array, int length)
    {
        this.array = array;
        this.length = length;
    }

    /// <summary>Gets the logical requested length of the lease.</summary>
    public readonly int Length => this.length;

    /// <summary>Gets a value indicating whether the lease holds zero elements.</summary>
    public readonly bool IsEmpty => this.length == 0;

    /// <summary>Gets a <see cref="Span{T}"/> sliced to <see cref="Length"/>.</summary>
    public readonly Span<T> Span => this.array is { } current ? current.AsSpan(0, this.length) : Span<T>.Empty;

    /// <summary>Gets a <see cref="Memory{T}"/> sliced to <see cref="Length"/>.</summary>
    public readonly Memory<T> Memory => this.array is { } current ? current.AsMemory(0, this.length) : Memory<T>.Empty;

    /// <summary>Gets an <see cref="ArraySegment{T}"/> sliced to <see cref="Length"/>.</summary>
    public readonly ArraySegment<T> Segment =>
        this.array is { } current ? new ArraySegment<T>(current, 0, this.length) : new ArraySegment<T>(Array.Empty<T>());

    /// <summary>Gets the underlying backing array (whose capacity can exceed <see cref="Length"/>).</summary>
    public readonly T[] RawArray => this.array ?? Array.Empty<T>();

    /// <summary>Gets a reference to the element at <paramref name="index"/> within <see cref="Length"/>.</summary>
    /// <param name="index">The zero-based element index.</param>
    /// <returns>A reference to the element.</returns>
    public readonly ref T this[int index]
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        get => ref this.Span[index];
    }

    /// <summary>Rents a buffer of at least <paramref name="length"/> elements from <see cref="ArrayPool{T}.Shared"/>.</summary>
    /// <param name="length">The exact logical element count required.</param>
    /// <returns>A scoped <see cref="PooledArrayLease{T}"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static PooledArrayLease<T> Rent(int length)
    {
#if NETSTANDARD2_0
        if (length < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(length));
        }
#else
        ArgumentOutOfRangeException.ThrowIfNegative(length);
#endif
        if (length == 0)
        {
            return default;
        }

        return new PooledArrayLease<T>(ArrayPool<T>.Shared.Rent(length), length);
    }

    /// <summary>Rents a zero-initialized buffer of <paramref name="length"/> elements.</summary>
    /// <param name="length">The exact logical element count required.</param>
    /// <returns>A zero-initialized scoped <see cref="PooledArrayLease{T}"/>.</returns>
    public static PooledArrayLease<T> RentCleared(int length)
    {
        var lease = Rent(length);
        lease.Span.Clear();
        return lease;
    }

    /// <summary>Returns the rented buffer to <see cref="ArrayPool{T}.Shared"/> if owned.</summary>
    public void Dispose()
    {
        var rented = Interlocked.Exchange(ref this.array, null);
        int validLength = this.length;
        this.length = 0;
        if (rented is null || rented.Length == 0)
        {
            return;
        }

#if NETSTANDARD2_0
        // RuntimeHelpers.IsReferenceOrContainsReferences is unavailable on this target.
        if (validLength > 0)
#else
        if (RuntimeHelpers.IsReferenceOrContainsReferences<T>() && validLength > 0)
#endif
        {
            rented.AsSpan(0, Math.Min(validLength, rented.Length)).Clear();
        }

        ArrayPool<T>.Shared.Return(rented);
    }
}
