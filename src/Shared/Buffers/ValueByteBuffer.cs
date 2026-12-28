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
    private Span<byte> buffer;
    private byte[]? rented;
    private int length;

    /// <summary>Initializes a new instance of the <see cref="ValueByteBuffer"/> struct over an initial scratch span.</summary>
    /// <param name="initialBuffer">The caller-provided stack scratch span.</param>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueByteBuffer(Span<byte> initialBuffer)
    {
        this.buffer = initialBuffer;
        this.rented = null;
        this.length = 0;
    }

    /// <summary>Gets the number of written or active bytes.</summary>
    public readonly int Length => this.length;

    /// <summary>Gets the active capacity of the underlying buffer.</summary>
    public readonly int Capacity => this.buffer.Length;

    /// <summary>Gets the written slice of the buffer.</summary>
    public readonly Span<byte> WrittenSpan => this.buffer.Slice(0, this.length);

    /// <summary>Gets the full available span of the current buffer.</summary>
    public readonly Span<byte> RawSpan => this.buffer;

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
        ArgumentOutOfRangeException.ThrowIfGreaterThan(count, this.buffer.Length - this.length);
        this.length += count;
    }

    /// <summary>Ensures the total buffer capacity is at least <paramref name="requiredCapacity"/> bytes.</summary>
    /// <param name="requiredCapacity">The minimum required capacity.</param>
    public void EnsureCapacity(int requiredCapacity)
    {
        if (requiredCapacity <= this.buffer.Length)
        {
            return;
        }

        int nextSize = Math.Max(requiredCapacity, this.buffer.Length * 2);
        byte[] next = ArrayPool<byte>.Shared.Rent(nextSize);
        if (this.length > 0)
        {
            this.buffer.Slice(0, this.length).CopyTo(next);
        }

        if (this.rented is { } previous)
        {
            ArrayPool<byte>.Shared.Return(previous);
        }

        this.rented = next;
        this.buffer = next;
    }

    /// <summary>Returns any pooled backing array to <see cref="ArrayPool{T}.Shared"/>.</summary>
    public void Dispose()
    {
        var toReturn = this.rented;
        this.rented = null;
        this.buffer = Span<byte>.Empty;
        this.length = 0;
        if (toReturn is not null)
        {
            ArrayPool<byte>.Shared.Return(toReturn);
        }
    }
}
