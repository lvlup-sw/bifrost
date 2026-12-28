// =============================================================================
// <copyright file="ValueByteBuffer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using Bifrost.Conventions;

namespace Bifrost.Buffers;

/// <summary>
/// Stack-first byte scratch buffer that uses caller-supplied <c>stackalloc</c> storage up to its capacity
/// and spills to <see cref="ArrayPool{T}.Shared"/> only for larger payloads (BFI011, BFI021, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal ref struct ValueByteBuffer
{
    private readonly ArrayPool<byte>? pool;
    private Span<byte> buffer;
    private byte[]? rented;
    private PooledLeaseToken lease;
    private int length;

    /// <summary>Initializes a new instance of the <see cref="ValueByteBuffer"/> struct over an initial scratch span.</summary>
    /// <param name="initialBuffer">The caller-provided stack scratch span.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueByteBuffer(Span<byte> initialBuffer)
        : this(initialBuffer, null)
    {
    }

    private ValueByteBuffer(Span<byte> initialBuffer, ArrayPool<byte>? pool)
    {
        this.pool = pool;
        this.buffer = initialBuffer;
        this.rented = null;
        this.length = 0;
    }

    /// <summary>A synchronous operation that mutates the supplied buffer by reference.</summary>
    /// <typeparam name="TState">Explicit operation state.</typeparam>
    /// <typeparam name="TResult">The returned result, independent of the scratch buffer.</typeparam>
    /// <param name="buffer">The scoped writer.</param>
    /// <param name="state">Operation input.</param>
    /// <returns>The result of the operation.</returns>
    public delegate TResult Writer<TState, TResult>(ref ValueByteBuffer buffer, TState state);

    /// <summary>Gets the number of written or active bytes.</summary>
    public readonly int Length => this.length;

    /// <summary>Gets the active capacity of the underlying buffer.</summary>
    public readonly int Capacity => this.RawSpan.Length;

    /// <summary>Gets the written slice of the buffer.</summary>
    public readonly Span<byte> WrittenSpan => this.RawSpan.Slice(0, this.length);

    /// <summary>Gets the full available span of the current buffer.</summary>
    public readonly Span<byte> RawSpan => this.rented is null || this.lease.IsActive
        ? this.buffer
        : throw new ObjectDisposedException(nameof(ValueByteBuffer));

    /// <summary>Runs a writer by reference and returns its final rental on both success and failure.</summary>
    /// <typeparam name="TState">Explicit operation state.</typeparam>
    /// <typeparam name="TResult">The value produced by the writer.</typeparam>
    /// <param name="scratch">The initial caller-owned storage.</param>
    /// <param name="state">The writer input.</param>
    /// <param name="write">The operation, which may grow the buffer while writing.</param>
    /// <param name="pool">An optional pool for growth beyond the supplied storage.</param>
    /// <returns>The result of the writer.</returns>
    public static TResult WithBuffer<TState, TResult>(
        Span<byte> scratch, TState state, Writer<TState, TResult> write, ArrayPool<byte>? pool = null)
    {
        ArgumentNullException.ThrowIfNull(write);
        return Run(new ValueByteBuffer(scratch, pool), state, write);
    }

    // A using declaration would make this mutable ref struct readonly, so growth would update a copy.
    private static TResult Run<TState, TResult>(ValueByteBuffer buffer, TState state, Writer<TState, TResult> write)
    {
        try
        {
            return write(ref buffer, state);
        }
        finally
        {
            buffer.Dispose();
        }
    }

    /// <summary>Creates a buffer pre-sized for <paramref name="requiredLength"/> bytes, using <paramref name="scratch"/> when large enough.</summary>
    /// <param name="scratch">The caller-supplied stack scratch span.</param>
    /// <param name="requiredLength">The required byte capacity.</param>
    /// <returns>A scoped <see cref="ValueByteBuffer"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static ValueByteBuffer Acquire(Span<byte> scratch, int requiredLength)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(requiredLength);
        var instance = new ValueByteBuffer(scratch);
        instance.EnsureCapacity(requiredLength);
        return instance;
    }

    /// <summary>Acquires a writable span of exact <paramref name="count"/> bytes from the start of the buffer.</summary>
    /// <param name="count">The required byte count.</param>
    /// <returns>A writable <see cref="Span{T}"/> of length <paramref name="count"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Span<byte> AllocateSpan(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        this.EnsureCapacity(count);
        this.length = count;
        return this.buffer.Slice(0, count);
    }

    /// <summary>Advances the written byte count by <paramref name="count"/>.</summary>
    /// <param name="count">The number of newly written bytes.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, this.Capacity - this.length);
        this.length += count;
    }

    /// <summary>Ensures the total buffer capacity is at least <paramref name="requiredCapacity"/> bytes.</summary>
    /// <param name="requiredCapacity">The minimum required capacity.</param>
    public void EnsureCapacity(int requiredCapacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(requiredCapacity);
        var current = this.RawSpan;
        if (requiredCapacity <= current.Length)
        {
            return;
        }

        ArgumentOutOfRangeException.ThrowIfGreaterThan(requiredCapacity, Array.MaxLength);
        int nextSize = Math.Max(requiredCapacity, (int)Math.Min(Array.MaxLength, (long)current.Length * 2));
        var owner = this.pool ?? ArrayPool<byte>.Shared;
        byte[] next = owner.Rent(nextSize);
        current[..this.length].CopyTo(next);

        var previous = this.rented;
        var oldLease = this.lease;
        this.lease = PooledLeaseToken.Acquire();
        this.rented = next;
        this.buffer = next;
        if (previous is not null && oldLease.TryRelease())
        {
            owner.Return(previous);
        }
    }

    /// <summary>Returns any pooled backing array to <see cref="ArrayPool{T}.Shared"/>.</summary>
    public void Dispose()
    {
        var toReturn = this.rented;
        this.rented = null;
        this.buffer = Span<byte>.Empty;
        this.length = 0;
        if (toReturn is not null && this.lease.TryRelease())
        {
            (this.pool ?? ArrayPool<byte>.Shared).Return(toReturn);
        }
    }
}
