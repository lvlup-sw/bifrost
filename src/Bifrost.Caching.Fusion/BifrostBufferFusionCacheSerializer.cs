// =============================================================================
// <copyright file="BifrostBufferFusionCacheSerializer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.ComponentModel;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

using Bifrost.Buffers;

using MemoryPack;

using ZiggyCreatures.Caching.Fusion.Internals;
using ZiggyCreatures.Caching.Fusion.Internals.Distributed;
using ZiggyCreatures.Caching.Fusion.Serialization;
using ZiggyCreatures.Caching.Fusion.Serialization.CysharpMemoryPack;
using ZiggyCreatures.Caching.Fusion.Serialization.SystemTextJson;

namespace Bifrost.Caching.Fusion;

/// <summary>
/// Three-lane <see cref="IBufferFusionCacheSerializer"/> eliminating Base64 inflation on binary
/// payloads and transient <c>byte[]</c> churn on <see cref="IBufferDistributedCache"/> paths.
/// </summary>
/// <remarks>
/// <para>
/// Every wire frame begins with a single lane-tag byte:
/// <c>0x01</c> writes raw binary or UTF-8 bytes directly into <see cref="IBufferWriter{T}"/> for
/// <see cref="ImmutableCacheBytes"/>, <c>byte[]</c>, <see cref="ReadOnlyMemory{T}"/>,
/// <see cref="ImmutableArray{T}"/>, and <see cref="string"/> (both direct and wrapped inside
/// <see cref="FusionCacheDistributedEntry{T}"/>);
/// <c>0x02</c> delegates to <see cref="FusionCacheCysharpMemoryPackSerializer"/> when the unwrapped
/// payload type and all recursive generic or element types are registered with
/// <see cref="MemoryPackFormatterProvider"/>;
/// <c>0x03</c> falls back to <see cref="FusionCacheSystemTextJsonSerializer"/>.
/// </para>
/// </remarks>
internal sealed class BifrostBufferFusionCacheSerializer : IBufferFusionCacheSerializer
{
    internal const byte LaneRawBinary = 0x01;
    internal const byte LaneMemoryPack = 0x02;
    internal const byte LaneSystemTextJson = 0x03;

    private const byte EntryPresentFlag = 0x80;
    private const byte EntryHasValueFlag = 0x01;
    private const byte EntryHasTagsFlag = 0x02;
    private const byte EntryHasMetadataFlag = 0x04;

    private const byte MetaIsStaleFlag = 0x01;
    private const byte MetaHasEagerExpirationFlag = 0x02;
    private const byte MetaHasETagFlag = 0x04;
    private const byte MetaHasLastModifiedFlag = 0x08;
    private const byte MetaHasSizeFlag = 0x10;
    private const byte MetaHasPriorityFlag = 0x20;

    private readonly FusionCacheCysharpMemoryPackSerializer memoryPack;
    private readonly FusionCacheSystemTextJsonSerializer json;

    /// <summary>
    /// Initializes a new instance of the <see cref="BifrostBufferFusionCacheSerializer"/> class.
    /// Instantiates <see cref="FusionCacheCysharpMemoryPackSerializer"/> first so its formatters are
    /// registered before any closed <c>TypeLane&lt;T&gt;</c> classifies a payload type.
    /// </summary>
    /// <param name="jsonSerializerOptions">Optional JSON serializer options for Lane C fallback.</param>
    public BifrostBufferFusionCacheSerializer(JsonSerializerOptions? jsonSerializerOptions = null)
    {
        this.memoryPack = new FusionCacheCysharpMemoryPackSerializer();
        this.json = new FusionCacheSystemTextJsonSerializer(jsonSerializerOptions);
    }

    /// <inheritdoc/>
    public void Serialize<T>(T? obj, IBufferWriter<byte> target)
    {
        ArgumentNullException.ThrowIfNull(target);

        byte lane = TypeLane<T>.Lane;
        WriteByte(target, lane);
        if (lane == LaneRawBinary && TypeLane<T>.WriteRaw is { } writeRaw)
        {
            writeRaw(obj, target);
            return;
        }

        if (lane == LaneMemoryPack)
        {
            this.memoryPack.Serialize(obj, target);
            return;
        }

        this.json.Serialize(obj, target);
    }

    /// <inheritdoc/>
    public T? Deserialize<T>(in ReadOnlySequence<byte> data)
    {
        if (data.IsEmpty)
        {
            return default;
        }

        byte lane = data.FirstSpan[0];
        var body = data.Slice(1);
        if (lane == LaneRawBinary)
        {
            return TypeLane<T>.ReadRaw is { } readRaw
                ? readRaw(in body)
                : throw new InvalidOperationException($"Type '{typeof(T)}' cannot deserialize a raw binary frame.");
        }

        if (lane == LaneMemoryPack)
        {
            return this.memoryPack.Deserialize<T>(in body);
        }

        if (lane == LaneSystemTextJson)
        {
            return this.json.Deserialize<T>(in body);
        }

        throw new InvalidOperationException($"Unsupported Bifrost cache wire lane tag 0x{lane:X2}.");
    }

    /// <inheritdoc/>
    public byte[] Serialize<T>(T? obj)
    {
        using var writer = new PooledByteBufferWriter();
        this.Serialize(obj, writer);
        return writer.WrittenSpan.ToArray();
    }

    /// <inheritdoc/>
    public T? Deserialize<T>(byte[] data)
    {
        ArgumentNullException.ThrowIfNull(data);
        var sequence = new ReadOnlySequence<byte>(data);
        return this.Deserialize<T>(in sequence);
    }

    /// <inheritdoc/>
    public ValueTask<byte[]> SerializeAsync<T>(T? obj, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        return new ValueTask<byte[]>(this.Serialize(obj));
    }

    /// <inheritdoc/>
    public ValueTask<T?> DeserializeAsync<T>(byte[] data, CancellationToken token = default)
    {
        token.ThrowIfCancellationRequested();
        return new ValueTask<T?>(this.Deserialize<T>(data));
    }

    private delegate T? RawSequenceReader<out T>(in ReadOnlySequence<byte> body);

    private delegate void RawValueWriter<in TValue>(TValue value, IBufferWriter<byte> target);

    private delegate TValue RawValueReader<out TValue>(ref SequenceReader<byte> reader);

    private static bool IsMemoryPackSupported(Type type)
    {
        if (type == typeof(object) || type.IsPointer || type.IsByRef)
        {
            return false;
        }

        if (typeof(IMemoryPackFormatterRegister).IsAssignableFrom(type))
        {
            RuntimeHelpers.RunClassConstructor(type.TypeHandle);
        }

        if (!IsMemoryPackFormatterRegistered(type))
        {
            return false;
        }

        if (type.IsArray)
        {
            return type.GetElementType() is { } elementType && IsMemoryPackSupported(elementType);
        }

        return !type.IsGenericType || AllGenericArgumentsSupported(type.GetGenericArguments());
    }

    private static bool IsMemoryPackFormatterRegistered(Type type)
    {
        var checkMethod = typeof(BifrostBufferFusionCacheSerializer)
            .GetMethod(nameof(IsMemoryPackFormatterRegisteredTyped), BindingFlags.NonPublic | BindingFlags.Static)
            ?? throw new InvalidOperationException("Could not locate MemoryPack formatter registration check.");
        return checkMethod.MakeGenericMethod(type).Invoke(null, null) is true;
    }

    private static bool IsMemoryPackFormatterRegisteredTyped<T>() =>
        MemoryPackFormatterProvider.IsRegistered<T>();

    private static bool AllGenericArgumentsSupported(Type[] arguments)
    {
        for (int i = 0; i < arguments.Length; i++)
        {
            if (!IsMemoryPackSupported(arguments[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static void WriteByte(IBufferWriter<byte> target, byte value)
    {
        var span = target.GetSpan(1);
        span[0] = value;
        target.Advance(1);
    }

    private static void WriteInt32(IBufferWriter<byte> target, int value)
    {
        var span = target.GetSpan(sizeof(int));
        BinaryPrimitives.WriteInt32LittleEndian(span, value);
        target.Advance(sizeof(int));
    }

    private static void WriteInt64(IBufferWriter<byte> target, long value)
    {
        var span = target.GetSpan(sizeof(long));
        BinaryPrimitives.WriteInt64LittleEndian(span, value);
        target.Advance(sizeof(long));
    }

    private static void WriteSpanPayload(IBufferWriter<byte> target, ReadOnlySpan<byte> payload)
    {
        WriteInt32(target, payload.Length);
        if (payload.IsEmpty)
        {
            return;
        }

        var span = target.GetSpan(payload.Length);
        payload.CopyTo(span);
        target.Advance(payload.Length);
    }

    private static void WriteUtf8String(IBufferWriter<byte> target, string value)
    {
        int byteCount = Encoding.UTF8.GetByteCount(value);
        WriteInt32(target, byteCount);
        if (byteCount == 0)
        {
            return;
        }

        var span = target.GetSpan(byteCount);
        int written = Encoding.UTF8.GetBytes(value.AsSpan(), span);
        target.Advance(written);
    }

    private static void WriteNullableUtf8String(IBufferWriter<byte> target, string? value)
    {
        if (value is null)
        {
            WriteInt32(target, -1);
            return;
        }

        WriteUtf8String(target, value);
    }

    private static byte ReadRequiredByte(ref SequenceReader<byte> reader) =>
        reader.TryRead(out byte value)
            ? value
            : throw new InvalidDataException("Unexpected end of Bifrost cache raw frame.");

    private static int ReadRequiredInt32(ref SequenceReader<byte> reader) =>
        reader.TryReadLittleEndian(out int value)
            ? value
            : throw new InvalidDataException("Unexpected end of Bifrost cache raw frame while reading Int32.");

    private static long ReadRequiredInt64(ref SequenceReader<byte> reader) =>
        reader.TryReadLittleEndian(out long value)
            ? value
            : throw new InvalidDataException("Unexpected end of Bifrost cache raw frame while reading Int64.");

    private static byte[] ReadBytesPayload(ref SequenceReader<byte> reader)
    {
        int length = ReadRequiredInt32(ref reader);
        if (length < 0 || reader.Remaining < length)
        {
            throw new InvalidDataException($"Invalid raw payload length {length}.");
        }

        if (length == 0)
        {
            return Array.Empty<byte>();
        }

        var buffer = new byte[length];
        if (!reader.TryCopyTo(buffer))
        {
            throw new InvalidDataException("Failed to copy raw payload bytes from sequence.");
        }

        reader.Advance(length);
        return buffer;
    }

    private static string ReadUtf8String(ref SequenceReader<byte> reader)
    {
        int length = ReadRequiredInt32(ref reader);
        if (length < 0 || reader.Remaining < length)
        {
            throw new InvalidDataException($"Invalid UTF-8 string length {length}.");
        }

        if (length == 0)
        {
            return string.Empty;
        }

        if (reader.UnreadSpan.Length >= length)
        {
            string fast = Encoding.UTF8.GetString(reader.UnreadSpan[..length]);
            reader.Advance(length);
            return fast;
        }

        var slice = reader.UnreadSequence.Slice(0, length);
        string text = Encoding.UTF8.GetString(slice);
        reader.Advance(length);
        return text;
    }

    private static string? ReadNullableUtf8String(ref SequenceReader<byte> reader)
    {
        int length = ReadRequiredInt32(ref reader);
        if (length == -1)
        {
            return null;
        }

        if (length < 0 || reader.Remaining < length)
        {
            throw new InvalidDataException($"Invalid nullable UTF-8 string length {length}.");
        }

        if (length == 0)
        {
            return string.Empty;
        }

        if (reader.UnreadSpan.Length >= length)
        {
            string fast = Encoding.UTF8.GetString(reader.UnreadSpan[..length]);
            reader.Advance(length);
            return fast;
        }

        var slice = reader.UnreadSequence.Slice(0, length);
        string text = Encoding.UTF8.GetString(slice);
        reader.Advance(length);
        return text;
    }

    private static void WriteTags(IBufferWriter<byte> target, string[] tags)
    {
        WriteInt32(target, tags.Length);
        for (int i = 0; i < tags.Length; i++)
        {
            WriteNullableUtf8String(target, tags[i]);
        }
    }

    private static string[] ReadTags(ref SequenceReader<byte> reader)
    {
        int count = ReadRequiredInt32(ref reader);
        if (count < 0)
        {
            throw new InvalidDataException($"Invalid tag count {count}.");
        }

        if (count == 0)
        {
            return Array.Empty<string>();
        }

        var tags = new string[count];
        for (int i = 0; i < count; i++)
        {
            tags[i] = ReadNullableUtf8String(ref reader) ?? string.Empty;
        }

        return tags;
    }

    private static void WriteMetadata(IBufferWriter<byte> target, FusionCacheEntryMetadata metadata)
    {
        byte flags = 0;
        if (metadata.IsStale)
        {
            flags |= MetaIsStaleFlag;
        }

        if (metadata.EagerExpirationTimestamp.HasValue)
        {
            flags |= MetaHasEagerExpirationFlag;
        }

        if (metadata.ETag is not null)
        {
            flags |= MetaHasETagFlag;
        }

        if (metadata.LastModifiedTimestamp.HasValue)
        {
            flags |= MetaHasLastModifiedFlag;
        }

        if (metadata.Size.HasValue)
        {
            flags |= MetaHasSizeFlag;
        }

        if (metadata.Priority.HasValue)
        {
            flags |= MetaHasPriorityFlag;
        }

        WriteByte(target, flags);
        if (metadata.EagerExpirationTimestamp is { } eager)
        {
            WriteInt64(target, eager);
        }

        if (metadata.ETag is { } etag)
        {
            WriteUtf8String(target, etag);
        }

        if (metadata.LastModifiedTimestamp is { } lastModified)
        {
            WriteInt64(target, lastModified);
        }

        if (metadata.Size is { } size)
        {
            WriteInt64(target, size);
        }

        if (metadata.Priority is { } priority)
        {
            WriteByte(target, priority);
        }
    }

    private static FusionCacheEntryMetadata ReadMetadata(ref SequenceReader<byte> reader)
    {
        byte flags = ReadRequiredByte(ref reader);
        bool isStale = (flags & MetaIsStaleFlag) != 0;
        long? eager = (flags & MetaHasEagerExpirationFlag) != 0 ? ReadRequiredInt64(ref reader) : null;
        string? etag = (flags & MetaHasETagFlag) != 0 ? ReadUtf8String(ref reader) : null;
        long? lastModified = (flags & MetaHasLastModifiedFlag) != 0 ? ReadRequiredInt64(ref reader) : null;
        long? size = (flags & MetaHasSizeFlag) != 0 ? ReadRequiredInt64(ref reader) : null;
        byte? priority = (flags & MetaHasPriorityFlag) != 0 ? ReadRequiredByte(ref reader) : null;
        return new FusionCacheEntryMetadata(isStale, eager, etag, lastModified, size, priority);
    }

    private static void WriteDistributedEntry<TValue>(
        FusionCacheDistributedEntry<TValue>? entry,
        IBufferWriter<byte> target,
        Func<TValue?, bool> hasValuePredicate,
        RawValueWriter<TValue> writeValue)
    {
        if (entry is null)
        {
            WriteByte(target, 0);
            return;
        }

        bool hasValue = hasValuePredicate(entry.Value);
        byte flags = EntryPresentFlag;
        if (hasValue)
        {
            flags |= EntryHasValueFlag;
        }

        if (entry.Tags is not null)
        {
            flags |= EntryHasTagsFlag;
        }

        if (entry.Metadata is not null)
        {
            flags |= EntryHasMetadataFlag;
        }

        WriteByte(target, flags);
        WriteInt64(target, entry.Timestamp);
        WriteInt64(target, entry.LogicalExpirationTimestamp);

        if (entry.Tags is { } tags)
        {
            WriteTags(target, tags);
        }

        if (entry.Metadata is { } metadata)
        {
            WriteMetadata(target, metadata);
        }

        if (hasValue)
        {
            writeValue(entry.Value, target);
        }
    }

    /// <summary>
    /// Reads a raw-framed <see cref="FusionCacheDistributedEntry{TValue}"/>. When the value flag is
    /// absent, <c>default!</c> passes the entry's null/default value to FusionCache's constructor,
    /// matching FusionCache's own deserialization contract for null cached entries.
    /// </summary>
    private static FusionCacheDistributedEntry<TValue>? ReadDistributedEntry<TValue>(
        in ReadOnlySequence<byte> body,
        RawValueReader<TValue> readValue)
    {
        var reader = new SequenceReader<byte>(body);
        byte flags = ReadRequiredByte(ref reader);
        if ((flags & EntryPresentFlag) == 0)
        {
            return null;
        }

        long timestamp = ReadRequiredInt64(ref reader);
        long logicalExpiration = ReadRequiredInt64(ref reader);
        string[]? tags = (flags & EntryHasTagsFlag) != 0 ? ReadTags(ref reader) : null;
        FusionCacheEntryMetadata? metadata = (flags & EntryHasMetadataFlag) != 0 ? ReadMetadata(ref reader) : null;
        TValue value = (flags & EntryHasValueFlag) != 0 ? readValue(ref reader) : default!;
        return new FusionCacheDistributedEntry<TValue>(value, timestamp, logicalExpiration, tags, metadata);
    }

    private static void WriteDirectRaw<TValue>(
        TValue? value,
        IBufferWriter<byte> target,
        Func<TValue?, bool> hasValuePredicate,
        RawValueWriter<TValue> writeValue)
    {
        if (value is null || !hasValuePredicate(value))
        {
            WriteByte(target, 0);
            return;
        }

        WriteByte(target, EntryHasValueFlag);
        writeValue(value, target);
    }

    private static TValue? ReadDirectRaw<TValue>(
        in ReadOnlySequence<byte> body,
        RawValueReader<TValue> readValue)
    {
        var reader = new SequenceReader<byte>(body);
        byte flags = ReadRequiredByte(ref reader);
        return (flags & EntryHasValueFlag) != 0 ? readValue(ref reader) : default;
    }

    private static bool TryCreateRawCodec<TValue>(
        out Func<TValue?, bool>? hasValuePredicate,
        out RawValueWriter<TValue>? writeValue,
        out RawValueReader<TValue>? readValue)
    {
        Type type = typeof(TValue);
        if (type == typeof(ImmutableCacheBytes))
        {
            hasValuePredicate = static v => v is not null;
            writeValue = static (v, target) => WriteSpanPayload(target, Unsafe.As<TValue, ImmutableCacheBytes>(ref v).Span);
            readValue = static (ref SequenceReader<byte> reader) =>
            {
                var result = ImmutableCacheBytes.FromDetached(ReadBytesPayload(ref reader));
                return Unsafe.As<ImmutableCacheBytes, TValue>(ref result);
            };
            return true;
        }

        if (type == typeof(byte[]))
        {
            hasValuePredicate = static v => v is not null;
            writeValue = static (v, target) => WriteSpanPayload(target, Unsafe.As<TValue, byte[]>(ref v));
            readValue = static (ref SequenceReader<byte> reader) =>
            {
                var result = ReadBytesPayload(ref reader);
                return Unsafe.As<byte[], TValue>(ref result);
            };
            return true;
        }

        if (type == typeof(ReadOnlyMemory<byte>))
        {
            hasValuePredicate = static _ => true;
            writeValue = static (v, target) => WriteSpanPayload(target, Unsafe.As<TValue, ReadOnlyMemory<byte>>(ref v).Span);
            readValue = static (ref SequenceReader<byte> reader) =>
            {
                ReadOnlyMemory<byte> result = ReadBytesPayload(ref reader);
                return Unsafe.As<ReadOnlyMemory<byte>, TValue>(ref result);
            };
            return true;
        }

        if (type == typeof(ImmutableArray<byte>))
        {
            hasValuePredicate = static v => !Unsafe.As<TValue?, ImmutableArray<byte>>(ref v).IsDefault;
            writeValue = static (v, target) => WriteSpanPayload(target, Unsafe.As<TValue, ImmutableArray<byte>>(ref v).AsSpan());
            readValue = static (ref SequenceReader<byte> reader) =>
            {
                var result = ImmutableCollectionsMarshal.AsImmutableArray(ReadBytesPayload(ref reader));
                return Unsafe.As<ImmutableArray<byte>, TValue>(ref result);
            };
            return true;
        }

        if (type == typeof(string))
        {
            hasValuePredicate = static v => v is not null;
            writeValue = static (v, target) => WriteUtf8String(target, Unsafe.As<TValue, string>(ref v));
            readValue = static (ref SequenceReader<byte> reader) =>
            {
                var result = ReadUtf8String(ref reader);
                return Unsafe.As<string, TValue>(ref result);
            };
            return true;
        }

        return TryCreateSharedImmutableBytesCodec(out hasValuePredicate, out writeValue, out readValue);
    }

    private static bool TryCreateSharedImmutableBytesCodec<TValue>(
        out Func<TValue?, bool>? hasValuePredicate,
        out RawValueWriter<TValue>? writeValue,
        out RawValueReader<TValue>? readValue)
    {
        Type type = typeof(TValue);
        if (!type.IsClass
            || !type.IsSealed
            || !string.Equals(type.FullName, "Bifrost.Caching.ImmutableCacheBytes", StringComparison.Ordinal)
            || !HasImmutableObjectAttribute(type))
        {
            hasValuePredicate = null;
            writeValue = null;
            readValue = null;
            return false;
        }

        var bytesGetter = type.GetProperty("Bytes", BindingFlags.Public | BindingFlags.Instance)?.GetGetMethod();
        var fromDetached = type.GetMethod(
            "FromDetached",
            BindingFlags.Public | BindingFlags.Static,
            binder: null,
            types: [typeof(byte[])],
            modifiers: null);
        if (bytesGetter is null || fromDetached is null || bytesGetter.ReturnType != typeof(ReadOnlyMemory<byte>) || fromDetached.ReturnType != type)
        {
            hasValuePredicate = null;
            writeValue = null;
            readValue = null;
            return false;
        }

        var getBytes = bytesGetter.CreateDelegate<Func<TValue, ReadOnlyMemory<byte>>>();
        var wrapDetached = fromDetached.CreateDelegate<Func<byte[], TValue>>();
        hasValuePredicate = static v => v is not null;
        writeValue = (v, target) => WriteSpanPayload(target, getBytes(v).Span);
        readValue = (ref SequenceReader<byte> reader) => wrapDetached(ReadBytesPayload(ref reader));
        return true;
    }

    private static bool HasImmutableObjectAttribute(Type type)
    {
        var attribute = type.GetCustomAttribute<ImmutableObjectAttribute>(inherit: false);
        return attribute is { Immutable: true };
    }

    private static bool TryBindDistributedEntryRawCodec<T>(
        Type payloadType,
        out Action<T?, IBufferWriter<byte>>? writeRaw,
        out RawSequenceReader<T>? readRaw)
    {
        var binderMethod = typeof(BifrostBufferFusionCacheSerializer)
            .GetMethod(nameof(TryBindDistributedEntryRawCodecTyped), BindingFlags.NonPublic | BindingFlags.Static)
            ?? throw new InvalidOperationException("Could not locate raw distributed entry codec binder.");
        var binder = binderMethod.MakeGenericMethod(payloadType);
        object?[] args = [null, null];
        bool matched = binder.Invoke(null, args) is true;
        writeRaw = (Action<T?, IBufferWriter<byte>>?)args[0];
        readRaw = (RawSequenceReader<T>?)args[1];
        return matched;
    }

    private static bool TryBindDistributedEntryRawCodecTyped<TValue>(
        out Action<FusionCacheDistributedEntry<TValue>?, IBufferWriter<byte>>? writeRaw,
        out RawSequenceReader<FusionCacheDistributedEntry<TValue>>? readRaw)
    {
        if (!TryCreateRawCodec<TValue>(out var hasValue, out var writeValue, out var readValue)
            || hasValue is null
            || writeValue is null
            || readValue is null)
        {
            writeRaw = null;
            readRaw = null;
            return false;
        }

        writeRaw = (entry, target) => WriteDistributedEntry(entry, target, hasValue, writeValue);
        readRaw = (in ReadOnlySequence<byte> body) => ReadDistributedEntry(in body, readValue);
        return true;
    }

    private static class TypeLane<T>
    {
        internal static readonly byte Lane;
        internal static readonly Action<T?, IBufferWriter<byte>>? WriteRaw;
        internal static readonly RawSequenceReader<T>? ReadRaw;

        static TypeLane()
        {
            Type type = typeof(T);
            bool isDistributedEntry = type.IsGenericType
                && type.GetGenericTypeDefinition() == typeof(FusionCacheDistributedEntry<>);
            Type payloadType = isDistributedEntry ? type.GetGenericArguments()[0] : type;

            if (isDistributedEntry && TryBindDistributedEntryRawCodec<T>(payloadType, out var entryWriter, out var entryReader))
            {
                Lane = LaneRawBinary;
                WriteRaw = entryWriter;
                ReadRaw = entryReader;
                return;
            }

            if (!isDistributedEntry
                && TryCreateRawCodec<T>(out var hasValue, out var writeValue, out var readValue)
                && hasValue is not null
                && writeValue is not null
                && readValue is not null)
            {
                Lane = LaneRawBinary;
                WriteRaw = (obj, target) => WriteDirectRaw(obj, target, hasValue, writeValue);
                ReadRaw = (in ReadOnlySequence<byte> body) => ReadDirectRaw(in body, readValue);
                return;
            }

            Lane = IsMemoryPackSupported(payloadType) ? LaneMemoryPack : LaneSystemTextJson;
        }
    }
}
