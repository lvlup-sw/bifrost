// =============================================================================
// <copyright file="PooledJsonWriterScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.IO;
using System.Text.Json;
using Bifrost.Buffers;
using Bifrost.Generators.Conventions;

namespace Bifrost.Generators.Helpers;

/// <summary>
/// Reentrancy-safe <c>[ThreadStatic]</c> rent-and-detach <see cref="Utf8JsonWriter"/> and
/// <see cref="MemoryStream"/> scope for the <c>netstandard2.0</c> generator.
/// </summary>
[ResourcePrimitive]
internal struct PooledJsonWriterScope : IDisposable
{
    private const int InitialBufferCapacity = 512;
    private const int MaxRetainedBufferCapacity = 16_384;

    [ThreadStatic]
    private static MemoryStream? cachedStream;

    [ThreadStatic]
    private static Utf8JsonWriter? cachedWriter;

    private MemoryStream? stream;
    private readonly PooledLeaseToken lease;
    private Utf8JsonWriter? writer;

    private PooledJsonWriterScope(MemoryStream stream, Utf8JsonWriter writer)
    {
        this.stream = stream;
        this.lease = PooledLeaseToken.Acquire();
        this.writer = writer;
    }

    /// <summary>Gets the active <see cref="Utf8JsonWriter"/>.</summary>
    public readonly Utf8JsonWriter Writer =>
        this.lease.IsActive && this.writer is { } active
            ? active
            : throw new InvalidOperationException("PooledJsonWriterScope is not active.");

    /// <summary>Flushes the writer and returns the written UTF-8 bytes.</summary>
    public readonly ReadOnlySpan<byte> WrittenSpan
    {
        get
        {
            var activeWriter = this.Writer;
            var activeStream = this.stream ?? throw new InvalidOperationException("PooledJsonWriterScope is not active.");
            activeWriter.Flush();
            return activeStream.TryGetBuffer(out ArraySegment<byte> segment) && segment.Array is not null
                ? new ReadOnlySpan<byte>(segment.Array, segment.Offset, (int)activeStream.Length)
                : new ReadOnlySpan<byte>(activeStream.ToArray());
        }
    }

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using default validated escaping options.</summary>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentDefaultEscaping()
    {
        var rentedStream = cachedStream;
        cachedStream = null;
        if (rentedStream is null)
        {
            rentedStream = new MemoryStream(InitialBufferCapacity);
        }
        else
        {
            rentedStream.Position = 0;
            rentedStream.SetLength(0);
        }

        var rentedWriter = cachedWriter;
        cachedWriter = null;
        if (rentedWriter is null)
        {
            rentedWriter = new Utf8JsonWriter(rentedStream);
        }
        else
        {
            rentedWriter.Reset(rentedStream);
        }

        return new PooledJsonWriterScope(rentedStream, rentedWriter);
    }

    /// <summary>Resets and reattaches the writer and stream to the thread-local cache when within retention bounds.</summary>
    public void Dispose()
    {
        if (!this.lease.TryRelease())
        {
            return;
        }

        var activeWriter = this.writer;
        var activeStream = this.stream;
        this.writer = null;
        this.stream = null;

        if (activeWriter is not null)
        {
            ReturnWriter(activeWriter);
        }

        if (activeStream is null || activeStream.Capacity > MaxRetainedBufferCapacity || cachedStream is not null)
        {
            return;
        }

        activeStream.Position = 0;
        activeStream.SetLength(0);
        cachedStream = activeStream;
    }

    private static void ReturnWriter(Utf8JsonWriter activeWriter)
    {
        activeWriter.Reset(Stream.Null);
        if (cachedWriter is null)
        {
            cachedWriter = activeWriter;
            return;
        }

        activeWriter.Dispose();
    }
}
