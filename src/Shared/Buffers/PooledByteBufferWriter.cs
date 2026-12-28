// =============================================================================
// <copyright file="PooledByteBufferWriter.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.IO;
using System.Threading;

#if BIFROST_WIRE_CONTRACTS
using Bifrost.Contracts.Conventions;

namespace Bifrost.Contracts.Buffers;
#else
using Bifrost.Conventions;

namespace Bifrost.Buffers;
#endif

/// <summary>
/// Canonical <see cref="ArrayPool{T}.Shared"/>-backed <see cref="IBufferWriter{T}"/> with optional
/// upper byte-limit enforcement (BFI011, BFI021, BFI026). Consolidates duplicate pooled buffer writers across
/// client, server, ASP.NET Core, and durable job stores.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class PooledByteBufferWriter : IBufferWriter<byte>, IDisposable
{
    private const int DefaultInitialCapacity = 1024;
    private const int MaxArrayLength = 0x7FFFFFC7;

    private readonly int maxBytes;
    private readonly bool clearOnReturn;
    private byte[]? buffer;
    private int index;
    private bool pendingSend;
    private bool discardWrites;

    /// <summary>Initializes a new instance of the <see cref="PooledByteBufferWriter"/> class.</summary>
    /// <param name="initialCapacity">The initial minimum rental size in bytes.</param>
    /// <param name="maxBytes">The optional hard byte ceiling, or <see cref="int.MaxValue"/> when unbounded.</param>
    /// <param name="clearOnReturn">Whether to clear each rental when growing or releasing the buffer.</param>
    public PooledByteBufferWriter(int initialCapacity = DefaultInitialCapacity, int maxBytes = int.MaxValue, bool clearOnReturn = false)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        this.maxBytes = Math.Min(maxBytes, MaxArrayLength);
        this.clearOnReturn = clearOnReturn;
        this.buffer = ArrayPool<byte>.Shared.Rent(Math.Min(initialCapacity, this.maxBytes));
    }

    /// <summary>
    /// Rents scratch space for a producer that measures its own committed bytes. Each advance
    /// discards the previous segment, so sizing a message never requires a second full copy.
    /// </summary>
    internal static PooledByteBufferWriter RentScratch() =>
        new(2048, clearOnReturn: true) { discardWrites = true };

    /// <summary>Gets the number of bytes written so far.</summary>
    public int WrittenCount => this.index;

    /// <summary>Gets the current capacity of the underlying buffer.</summary>
    public int Capacity => Math.Min(this.buffer?.Length ?? 0, this.maxBytes);

    /// <summary>Gets the written bytes as a <see cref="ReadOnlyMemory{T}"/>.</summary>
    public ReadOnlyMemory<byte> WrittenMemory => this.RequireBuffer().AsMemory(0, this.index);

    /// <summary>Gets the written bytes as a <see cref="ReadOnlySpan{T}"/>.</summary>
    public ReadOnlySpan<byte> WrittenSpan => this.RequireBuffer().AsSpan(0, this.index);

    /// <summary>
    /// Prevents a failed or cancelled HTTP send from returning bytes the transport could still be reading.
    /// A normal response releases this hold through <see cref="MarkConfirmedConsumed"/>.
    /// </summary>
    public void MarkSendStarted() => this.pendingSend = true;

    /// <summary>Allows the completed request's bytes to return to the pool on disposal.</summary>
    public void MarkConfirmedConsumed() => this.pendingSend = false;

    /// <inheritdoc/>
    public void Advance(int count)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(count);
        var current = this.RequireBuffer();
        if (count > current.Length - this.index)
        {
            throw new InvalidOperationException("Cannot advance past the end of the rented buffer.");
        }

        int nextIndex = this.index + count;
        if (nextIndex > this.maxBytes)
        {
            throw new InvalidDataException($"Buffered payload exceeds the {this.maxBytes}-byte limit.");
        }

        this.index = this.discardWrites ? 0 : nextIndex;
    }

    /// <inheritdoc/>
    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        this.EnsureSpace(sizeHint);
        return this.RequireBuffer().AsMemory(this.index, this.Capacity - this.index);
    }

    /// <inheritdoc/>
    public Span<byte> GetSpan(int sizeHint = 0)
    {
        this.EnsureSpace(sizeHint);
        return this.RequireBuffer().AsSpan(this.index, this.Capacity - this.index);
    }

    /// <summary>Resets the write cursor to zero while retaining the rented buffer for reuse.</summary>
    public void ResetWrittenCount()
    {
        _ = this.RequireBuffer();
        this.index = 0;
    }

    /// <summary>Clears written bytes and resets the write cursor to zero.</summary>
    public void Clear()
    {
        var current = this.RequireBuffer();
        current.AsSpan(0, this.index).Clear();
        this.index = 0;
    }

    /// <summary>Returns the underlying buffer to <see cref="ArrayPool{T}.Shared"/>.</summary>
    public void Dispose()
    {
        var rented = Interlocked.Exchange(ref this.buffer, null);
        this.index = 0;
        if (rented is not null && !this.pendingSend)
        {
            ArrayPool<byte>.Shared.Return(rented, clearArray: this.clearOnReturn);
        }
    }

    private byte[] RequireBuffer() =>
        this.buffer ?? throw new ObjectDisposedException(nameof(PooledByteBufferWriter));

    private void EnsureSpace(int sizeHint)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(sizeHint);
        var current = this.RequireBuffer();
        if (this.pendingSend)
        {
            throw new InvalidOperationException("The HTTP transport still owns this buffer.");
        }

        int needed = sizeHint == 0 ? 1 : sizeHint;
        if (needed > this.maxBytes - this.index)
        {
            throw new InvalidDataException($"Buffered payload exceeds the {this.maxBytes}-byte limit.");
        }

        int available = current.Length - this.index;
        if (needed <= available)
        {
            return;
        }

        long requiredTotal = (long)this.index + needed;
        long doubled = Math.Max((long)current.Length * 2, requiredTotal);
        int nextCapacity = (int)Math.Min(doubled, this.maxBytes);
        byte[] grown = ArrayPool<byte>.Shared.Rent(nextCapacity);
        if (this.index > 0)
        {
            current.AsSpan(0, this.index).CopyTo(grown);
        }

        this.buffer = grown;
        ArrayPool<byte>.Shared.Return(current, clearArray: this.clearOnReturn);
    }
}
