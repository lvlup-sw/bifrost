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
#else
using Bifrost.Conventions;

namespace Bifrost.Buffers;
#endif

/// <summary>
/// Reentrancy-safe <c>[ThreadStatic]</c> rent-and-detach <see cref="Utf8JsonWriter"/> and
/// <see cref="ArrayBufferWriter{T}"/> scope (BFI011, BFI022, BFI026). Supports both in-memory buffered
/// serialization and zero-buffer streaming directly to a <see cref="Stream"/> or <see cref="IBufferWriter{T}"/>.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal struct PooledJsonWriterScope : IDisposable
{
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
    private static Utf8JsonWriter? cachedDefaultWriter;

    [ThreadStatic]
    private static Utf8JsonWriter? cachedSerializerWriter;

    [ThreadStatic]
    private static PooledByteBufferWriter? idleTarget;

    private const int SerializerDepth = 64;

    private PooledByteBufferWriter? ownedTarget;

    private ArrayBufferWriter<byte>? buffer;
    private Utf8JsonWriter? writer;
    private bool isRelaxedSlot;
    private bool cacheableWriter;

    private PooledJsonWriterScope(
        ArrayBufferWriter<byte>? buffer,
        Utf8JsonWriter writer,
        bool isRelaxedSlot,
        bool cacheableWriter)
    {
        this.buffer = buffer;
        this.writer = writer;
        this.isRelaxedSlot = isRelaxedSlot;
        this.cacheableWriter = cacheableWriter;
    }

    /// <summary>Gets the active <see cref="Utf8JsonWriter"/>.</summary>
    public readonly Utf8JsonWriter Writer =>
        this.writer ?? throw new InvalidOperationException("PooledJsonWriterScope is not active.");

    /// <summary>Gets the written UTF-8 bytes when rented in buffered mode.</summary>
    public readonly ReadOnlySpan<byte> WrittenSpan => this.WrittenMemory.Span;

    /// <summary>Gets the written UTF-8 memory when rented in buffered mode.</summary>
    public readonly ReadOnlyMemory<byte> WrittenMemory =>
        this.buffer?.WrittenMemory ?? this.ownedTarget?.WrittenMemory ??
        throw new InvalidOperationException("PooledJsonWriterScope was rented over an external target.");

    /// <summary>Gets the number of written UTF-8 bytes when rented in buffered mode.</summary>
    public readonly int WrittenCount => this.buffer?.WrittenCount ?? this.ownedTarget?.WrittenCount ?? 0;

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using default validated options.</summary>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope Rent() => RentCore(CanonicalRelaxedOptions with { SkipValidation = false, Encoder = null }, useRelaxedSlot: false, cacheable: true);

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using <see cref="CanonicalRelaxedOptions"/>.</summary>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentRelaxed() => RentCore(CanonicalRelaxedOptions, useRelaxedSlot: true, cacheable: true);

    /// <summary>Rents an in-memory buffered <see cref="PooledJsonWriterScope"/> using custom <paramref name="options"/>.</summary>
    /// <param name="options">The JSON writer options.</param>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope Rent(JsonWriterOptions options)
    {
        bool isCanonicalRelaxed = !options.Indented
            && options.SkipValidation
            && ReferenceEquals(options.Encoder, JavaScriptEncoder.UnsafeRelaxedJsonEscaping)
            && options.MaxDepth == 0;
        if (isCanonicalRelaxed)
        {
            return RentRelaxed();
        }

        bool isDefault = IsDefault(options);
        return RentCore(options, useRelaxedSlot: false, cacheable: isDefault);
    }

    /// <summary>Buffers at most the requested number of committed bytes with the default JSON encoding.</summary>
    internal static PooledJsonWriterScope RentBounded(int maxBytes) =>
        RentOwned(maxBytes, measure: false);

    /// <summary>Counts serialized bytes without retaining a second copy of the message.</summary>
    internal static PooledJsonWriterScope RentForMeasurement() =>
        RentOwned(int.MaxValue, measure: true);

    private static PooledJsonWriterScope RentOwned(int maxBytes, bool measure)
    {
        var target = PooledByteBufferWriter.RentForJson(ref idleTarget, maxBytes, measure);
        try
        {
            var scope = measure ? RentForSerializer(target) : RentForTarget(target);
            scope.ownedTarget = target;
            return scope;
        }
        catch
        {
            target.Dispose();
            throw;
        }
    }

    /// <summary>Rents a writer with the same maximum depth as a default JsonSerializer invocation.</summary>
    private static PooledJsonWriterScope RentForSerializer(IBufferWriter<byte> target)
    {
        ArgumentNullException.ThrowIfNull(target);
        var active = cachedSerializerWriter;
        cachedSerializerWriter = null;
        if (active is null)
        {
            active = new Utf8JsonWriter(target, new JsonWriterOptions { MaxDepth = SerializerDepth });
        }
        else
        {
            active.Reset(target);
        }

        return new PooledJsonWriterScope(buffer: null, active, isRelaxedSlot: false, cacheableWriter: true);
    }

    /// <summary>Rents a pooled <see cref="Utf8JsonWriter"/> bound directly to <paramref name="target"/> without intermediate RAM buffering.</summary>
    /// <param name="target">The destination buffer writer (such as a <c>PipeWriter</c>).</param>
    /// <param name="options">The JSON writer options.</param>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentForTarget(IBufferWriter<byte> target, JsonWriterOptions options = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        bool isDefault = IsDefault(options);
        Utf8JsonWriter? rentedWriter = isDefault ? DetachDefaultWriter() : null;
        if (rentedWriter is null)
        {
            rentedWriter = new Utf8JsonWriter(target, options);
        }
        else
        {
            rentedWriter.Reset(target);
        }

        return new PooledJsonWriterScope(buffer: null, rentedWriter, isRelaxedSlot: false, cacheableWriter: isDefault);
    }

    /// <summary>Rents a pooled <see cref="Utf8JsonWriter"/> bound directly to <paramref name="stream"/> without intermediate RAM buffering.</summary>
    /// <param name="stream">The destination stream.</param>
    /// <param name="options">The JSON writer options.</param>
    /// <returns>A scoped writer handle.</returns>
    public static PooledJsonWriterScope RentForStream(Stream stream, JsonWriterOptions options = default)
    {
        ArgumentNullException.ThrowIfNull(stream);
        bool isDefault = IsDefault(options);
        Utf8JsonWriter? rentedWriter = isDefault ? DetachDefaultWriter() : null;
        if (rentedWriter is null)
        {
            rentedWriter = new Utf8JsonWriter(stream, options);
        }
        else
        {
            rentedWriter.Reset(stream);
        }

        return new PooledJsonWriterScope(buffer: null, rentedWriter, isRelaxedSlot: false, cacheableWriter: isDefault);
    }

    /// <summary>Resets and reattaches the writer and buffer to the thread-local cache when within retention bounds.</summary>
    public void Dispose()
    {
        var activeWriter = this.writer;
        var activeBuffer = this.buffer;
        this.writer = null;
        this.buffer = null;

        if (activeWriter is not null)
        {
            ReturnWriter(activeWriter, this.isRelaxedSlot, this.cacheableWriter);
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

    private static PooledJsonWriterScope RentCore(JsonWriterOptions options, bool useRelaxedSlot, bool cacheable)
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

        Utf8JsonWriter? rentedWriter = null;
        if (cacheable)
        {
            rentedWriter = useRelaxedSlot ? DetachRelaxedWriter() : DetachDefaultWriter();
        }

        if (rentedWriter is null)
        {
            rentedWriter = new Utf8JsonWriter(rentedBuffer, options);
        }
        else
        {
            rentedWriter.Reset(rentedBuffer);
        }

        return new PooledJsonWriterScope(rentedBuffer, rentedWriter, useRelaxedSlot, cacheable);
    }

    private static bool IsDefault(JsonWriterOptions options) =>
        options is { Encoder: null, MaxDepth: 0, SkipValidation: false, Indented: false };

    private static Utf8JsonWriter? DetachRelaxedWriter()
    {
        var w = cachedRelaxedWriter;
        cachedRelaxedWriter = null;
        return w;
    }

    private static Utf8JsonWriter? DetachDefaultWriter()
    {
        var w = cachedDefaultWriter;
        cachedDefaultWriter = null;
        return w;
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

    private static void ReturnWriter(Utf8JsonWriter activeWriter, bool isRelaxedSlot, bool cacheable)
    {
        if (!cacheable)
        {
            activeWriter.Dispose();
            return;
        }

        activeWriter.Reset(DetachedTarget);
        if (activeWriter.Options.MaxDepth == SerializerDepth)
        {
            ReturnSerializerWriter(activeWriter);
            return;
        }

        if (isRelaxedSlot && cachedRelaxedWriter is null)
        {
            cachedRelaxedWriter = activeWriter;
            return;
        }

        if (!isRelaxedSlot && cachedDefaultWriter is null)
        {
            cachedDefaultWriter = activeWriter;
            return;
        }

        activeWriter.Dispose();
    }
}
