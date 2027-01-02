// =============================================================================
// <copyright file="PooledJsonWriterScope.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.IO;
using System.Text.Encodings.Web;
using System.Text.Json;

#if BIFROST_WIRE_CONTRACTS
using Bifrost.Contracts.Conventions;

namespace Bifrost.Contracts.Buffers;
#elif BIFROST_ANALYZER
using Bifrost.Generators.Conventions;

namespace Bifrost.Buffers;
#else
using Bifrost.Conventions;

namespace Bifrost.Buffers;
#endif

/// <summary>
/// Reentrancy-safe <c>[ThreadStatic]</c> rent-and-detach <see cref="Utf8JsonWriter"/> buffer scope (BFI011, BFI022, BFI026).
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal struct PooledJsonWriterScope : IDisposable
{
#if BIFROST_ANALYZER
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
        if (cachedWriter is not null)
        {
            activeWriter.Dispose();
            return;
        }

        activeWriter.Reset(Stream.Null);
        cachedWriter = activeWriter;
    }
#else
    /// <summary>Canonical compact unvalidated UTF-8 JSON writer options with relaxed escaping.</summary>
    public static readonly JsonWriterOptions CanonicalRelaxedOptions = new()
    {
        Indented = false,
        SkipValidation = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    private static readonly ArrayBufferWriter<byte> DetachedTarget = new(1);

    private const int InitialBufferCapacity = 512;
    private const int MaxRetainedBufferCapacity = 16_384;

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? cachedBuffer;

    [ThreadStatic]
    private static Utf8JsonWriter? cachedRelaxedWriter;

    [ThreadStatic]
    private static Utf8JsonWriter? cachedValidatedRelaxedWriter;

    [ThreadStatic]
    private static Utf8JsonWriter? cachedDefaultEscapingWriter;

    [ThreadStatic]
    private static Utf8JsonWriter? cachedSerializerWriter;

    [ThreadStatic]
    private static PooledByteBufferWriter? idleTarget;

    private const int SerializerDepth = 64;

    private const byte SlotNone = 0;
    private const byte SlotCanonicalRelaxed = 1;
    private const byte SlotValidatedRelaxed = 2;
    private const byte SlotDefaultEscaping = 3;

    private PooledByteBufferWriter? ownedTarget;

    private ArrayBufferWriter<byte>? buffer;
    private readonly PooledLeaseToken lease;
    private Utf8JsonWriter? writer;
    private byte writerSlot;

    private PooledJsonWriterScope(
        ArrayBufferWriter<byte>? buffer,
        Utf8JsonWriter writer,
        byte writerSlot)
    {
        this.buffer = buffer;
        this.lease = PooledLeaseToken.Acquire();
        this.writer = writer;
        this.writerSlot = writerSlot;
    }

    /// <summary>Gets the active <see cref="Utf8JsonWriter"/>.</summary>
    public readonly Utf8JsonWriter Writer =>
        this.lease.IsActive && this.writer is { } active
            ? active
            : throw new InvalidOperationException("PooledJsonWriterScope is not active.");

    /// <summary>Gets the written UTF-8 bytes when rented in buffered mode.</summary>
    public readonly ReadOnlySpan<byte> WrittenSpan => this.WrittenMemory.Span;

    /// <summary>Gets the written UTF-8 memory when rented in buffered mode.</summary>
    public readonly ReadOnlyMemory<byte> WrittenMemory =>
        this.lease.IsActive
            ? this.buffer?.WrittenMemory ?? this.ownedTarget?.WrittenMemory ??
                throw new InvalidOperationException("PooledJsonWriterScope was rented over an external target.")
            : throw new InvalidOperationException("PooledJsonWriterScope is not active.");

    /// <summary>Gets the number of written UTF-8 bytes when rented in buffered mode.</summary>
    public readonly int WrittenCount => this.lease.IsActive ? this.buffer?.WrittenCount ?? this.ownedTarget?.WrittenCount ?? 0 : 0;

    /// <summary>Default validated UTF-8 JSON writer options with relaxed escaping for wire payloads.</summary>
    public static readonly JsonWriterOptions DefaultRelaxedOptions = new()
    {
        Indented = false,
        SkipValidation = false,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    /// <summary>Validated UTF-8 JSON writer options using <see cref="JavaScriptEncoder.Default"/> for persisted identity keys and hashes.</summary>
    public static readonly JsonWriterOptions DefaultEscapingOptions = new()
    {
        Indented = false,
        SkipValidation = false,
        Encoder = JavaScriptEncoder.Default,
    };

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using validated relaxed-escaping options for wire JSON.</summary>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentValidatedRelaxed() => RentCore(DefaultRelaxedOptions, SlotValidatedRelaxed);

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using <see cref="JavaScriptEncoder.Default"/> for persisted identity keys and hashes.</summary>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentDefaultEscaping() => RentCore(DefaultEscapingOptions, SlotDefaultEscaping);

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using <see cref="CanonicalRelaxedOptions"/>.</summary>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentRelaxed() => RentCore(CanonicalRelaxedOptions, SlotCanonicalRelaxed);

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using explicit <paramref name="options"/>.</summary>
    /// <param name="options">The JSON writer options.</param>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope Rent(JsonWriterOptions options)
    {
        byte slot = ResolveWriterSlot(options);
        return RentCore(options, slot);
    }

    /// <summary>Buffers at most the requested number of committed bytes with relaxed UTF-8 JSON encoding.</summary>
    internal static PooledJsonWriterScope RentBounded(int maxBytes) =>
        new(maxBytes, measure: false);

    /// <summary>Counts serialized bytes without retaining a second copy of the message.</summary>
    internal static PooledJsonWriterScope RentForMeasurement() =>
        new(int.MaxValue, measure: true);

    private PooledJsonWriterScope(int maxBytes, bool measure)
    {
        this.ownedTarget = PooledByteBufferWriter.RentForJson(ref idleTarget, maxBytes, measure);
        this.writerSlot = measure ? SlotNone : SlotDefaultEscaping;
        try
        {
            this.lease = PooledLeaseToken.Acquire();
            this.writer = measure
                ? RentForSerializer(this.ownedTarget)
                : RentWriter(this.ownedTarget, DefaultEscapingOptions, SlotDefaultEscaping);
        }
        catch
        {
            this.ownedTarget.Dispose();
            throw;
        }
    }

    /// <summary>Rents a writer with the same maximum depth as a default JsonSerializer invocation.</summary>
    private static Utf8JsonWriter RentForSerializer(IBufferWriter<byte> target)
    {
        var active = cachedSerializerWriter;
        cachedSerializerWriter = null;
        if (active is null)
        {
            return new Utf8JsonWriter(target, new JsonWriterOptions { MaxDepth = SerializerDepth, Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping });
        }

        active.Reset(target);
        return active;
    }

    private static Utf8JsonWriter RentWriter(IBufferWriter<byte> target, JsonWriterOptions options, byte slot)
    {
        var writer = DetachWriter(slot);
        if (writer is null)
        {
            return new Utf8JsonWriter(target, options);
        }

        writer.Reset(target);
        return writer;
    }

    /// <summary>Rents a pooled <see cref="Utf8JsonWriter"/> bound directly to <paramref name="target"/> without intermediate RAM buffering.</summary>
    /// <param name="target">The destination buffer writer (such as a <c>PipeWriter</c>).</param>
    /// <param name="options">The JSON writer options.</param>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentForTarget(IBufferWriter<byte> target, JsonWriterOptions options = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        byte slot = ResolveWriterSlot(options);
        return new PooledJsonWriterScope(buffer: null, RentWriter(target, options, slot), slot);
    }

    /// <summary>Resets and reattaches the writer and buffer to the thread-local cache when within retention bounds.</summary>
    public void Dispose()
    {
        if (!this.lease.TryRelease())
        {
            return;
        }

        var activeWriter = this.writer;
        var activeBuffer = this.buffer;
        this.writer = null;
        this.buffer = null;

        if (activeWriter is not null)
        {
            ReturnWriter(activeWriter, this.writerSlot);
        }

        if (this.ownedTarget is { } target)
        {
            this.ownedTarget = null;
            target.Dispose();
            idleTarget ??= target;
        }

        if (activeBuffer is null || activeBuffer.Capacity > MaxRetainedBufferCapacity || cachedBuffer is not null)
        {
            return;
        }

        activeBuffer.ResetWrittenCount();
        cachedBuffer = activeBuffer;
    }

    private static PooledJsonWriterScope RentCore(JsonWriterOptions options, byte slot)
    {
        var rentedBuffer = cachedBuffer;
        cachedBuffer = null;
        if (rentedBuffer is null)
        {
            rentedBuffer = new ArrayBufferWriter<byte>(InitialBufferCapacity);
        }
        else
        {
            rentedBuffer.ResetWrittenCount();
        }

        Utf8JsonWriter? rentedWriter = DetachWriter(slot);
        if (rentedWriter is null)
        {
            rentedWriter = new Utf8JsonWriter(rentedBuffer, options);
        }
        else
        {
            rentedWriter.Reset(rentedBuffer);
        }

        return new PooledJsonWriterScope(rentedBuffer, rentedWriter, slot);
    }

    private static byte ResolveWriterSlot(JsonWriterOptions options)
    {
        if (options.Indented || options.MaxDepth != 0)
        {
            return SlotNone;
        }

        if (options.SkipValidation && ReferenceEquals(options.Encoder, JavaScriptEncoder.UnsafeRelaxedJsonEscaping))
        {
            return SlotCanonicalRelaxed;
        }

        if (!options.SkipValidation && ReferenceEquals(options.Encoder, JavaScriptEncoder.UnsafeRelaxedJsonEscaping))
        {
            return SlotValidatedRelaxed;
        }

        if (!options.SkipValidation && (options.Encoder is null || ReferenceEquals(options.Encoder, JavaScriptEncoder.Default)))
        {
            return SlotDefaultEscaping;
        }

        return SlotNone;
    }

    private static Utf8JsonWriter? DetachWriter(byte slot)
    {
        if (slot == SlotCanonicalRelaxed)
        {
            var w = cachedRelaxedWriter;
            cachedRelaxedWriter = null;
            return w;
        }

        if (slot == SlotValidatedRelaxed)
        {
            var w = cachedValidatedRelaxedWriter;
            cachedValidatedRelaxedWriter = null;
            return w;
        }

        if (slot != SlotDefaultEscaping)
        {
            return null;
        }

        var defaultWriter = cachedDefaultEscapingWriter;
        cachedDefaultEscapingWriter = null;
        return defaultWriter;
    }

    private static void ReturnSerializerWriter(Utf8JsonWriter activeWriter)
    {
        if (cachedSerializerWriter is null)
        {
            cachedSerializerWriter = activeWriter;
            return;
        }

        activeWriter.Dispose();
    }

    private static void ReturnWriter(Utf8JsonWriter activeWriter, byte slot)
    {
        if (activeWriter.Options.MaxDepth == SerializerDepth)
        {
            activeWriter.Reset(DetachedTarget);
            ReturnSerializerWriter(activeWriter);
            return;
        }

        if (slot == SlotNone)
        {
            activeWriter.Dispose();
            return;
        }

        activeWriter.Reset(DetachedTarget);
        if (slot == SlotCanonicalRelaxed && cachedRelaxedWriter is null)
        {
            cachedRelaxedWriter = activeWriter;
            return;
        }

        if (slot == SlotValidatedRelaxed && cachedValidatedRelaxedWriter is null)
        {
            cachedValidatedRelaxedWriter = activeWriter;
            return;
        }

        if (slot == SlotDefaultEscaping && cachedDefaultEscapingWriter is null)
        {
            cachedDefaultEscapingWriter = activeWriter;
            return;
        }

        activeWriter.Dispose();
    }
#endif
}
