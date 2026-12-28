using System.Buffers;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Text.Unicode;

namespace Bifrost.Contracts;

/// <summary>Reads and writes revision 1 wire contracts with strict envelope validation.</summary>
public static class WireJson
{
    [ThreadStatic]
    private static CountingBufferWriter? t_countingBuffer;

    [ThreadStatic]
    private static Utf8JsonWriter? t_countingWriter;

    /// <summary>Reads a UTF-8 payload after validating its declared wire envelope.</summary>
    /// <typeparam name="T">The generated wire record or enum type.</typeparam>
    /// <param name="utf8Json">The wire message encoded as UTF-8 JSON.</param>
    /// <returns>The validated wire value.</returns>
    public static T Deserialize<T>(ReadOnlyMemory<byte> utf8Json) =>
        WireValidators.Deserialize<T>(utf8Json.Span);

    /// <summary>Writes a validated wire envelope encoded as UTF-8 JSON.</summary>
    /// <typeparam name="T">The generated wire record or enum type.</typeparam>
    /// <param name="value">The wire value to validate and serialize.</param>
    /// <returns>The serialized UTF-8 payload.</returns>
    public static byte[] Serialize<T>(T value) =>
        WireValidators.Serialize(value);

    internal static void Validate<T>(T value) =>
        _ = WireValidators.ValidateAndGetTypeInfo(value);

    internal static void SerializeTo<T>(IBufferWriter<byte> destination, T value)
    {
        ArgumentNullException.ThrowIfNull(destination);
        var typeInfo = WireValidators.ValidateAndGetTypeInfo(value);
        using var writer = new Utf8JsonWriter(destination);
        JsonSerializer.Serialize(writer, value, typeInfo);
    }

    /// <summary>The depth of the serializer when its options name none. A writer without options accepts 1000 levels.</summary>
    private const int SerializerDepth = 64;

    internal static int MeasureSerializedByteCount<T>(T value)
    {
        var typeInfo = WireValidators.ValidateAndGetTypeInfo(value);
        var buffer = t_countingBuffer ??= new CountingBufferWriter();
        buffer.Reset();
        var writer = t_countingWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { MaxDepth = SerializerDepth });
            t_countingWriter = writer;
        }
        else
        {
            writer.Reset(buffer);
        }

        try
        {
            JsonSerializer.Serialize(writer, value, typeInfo);
            writer.Flush();
            int total = buffer.TotalBytes;
            buffer.TrimExcess();
            return total;
        }
        catch
        {
            t_countingWriter = null;
            t_countingBuffer = null;
            throw;
        }
    }

    internal static JsonException Invalid(scoped WirePath path, string reason) =>
        new($"{path.Format()} {reason}.");

    internal static JsonException Invalid(scoped WirePath parent, string property, string reason) =>
        new($"{parent.Format()}.{property} {reason}.");

    internal static int CountRunes(string text)
    {
        if (Ascii.IsValid(text))
        {
            return text.Length;
        }

        int count = 0;
        foreach (var _ in text.EnumerateRunes())
        {
            count++;
        }

        return count;
    }

    internal static long ReadSafeInt64(ref Utf8JsonReader reader, scoped WirePath path)
    {
        if (reader.TokenType != JsonTokenType.Number)
        {
            throw Invalid(path, "must be a JSON safe integer");
        }

        if (reader.TryGetInt64(out long value))
        {
            if (value is >= -9_007_199_254_740_991L and <= 9_007_199_254_740_991L)
            {
                return value;
            }

            throw Invalid(path, "must be a JSON safe integer");
        }

        if (reader.TryGetDouble(out double number) && WireIntegerConverter.IsSafeInteger(number))
        {
            return (long)number;
        }

        throw Invalid(path, "must be a JSON safe integer");
    }

    internal static bool ReadBoolean(ref Utf8JsonReader reader, scoped WirePath path) =>
        reader.TokenType switch
        {
            JsonTokenType.True => true,
            JsonTokenType.False => false,
            _ => throw Invalid(path, "must be a boolean"),
        };

    internal static DateTimeOffset ReadUtcInstant(ref Utf8JsonReader reader, scoped WirePath path)
    {
        if (reader.TokenType != JsonTokenType.String)
        {
            throw Invalid(path, "must be a string");
        }

        if (!reader.HasValueSequence && !reader.ValueIsEscaped && reader.ValueSpan.Length <= 32)
        {
            Span<char> buffer = stackalloc char[32];
            int length = reader.CopyString(buffer);
            ReadOnlySpan<char> chars = buffer[..length];
            if (!WireValidators.IsValidUtcInstantPattern(chars))
            {
                throw Invalid(path, "has an invalid representation");
            }

            if (!WireUtcInstantConverter.TryParse(chars, out var instant))
            {
                throw Invalid(path, "must specify a valid calendar instant");
            }

            return instant;
        }

        string text = reader.GetString() ?? throw Invalid(path, "must be a string");
        if (!WireValidators.IsValidUtcInstantPattern(text))
        {
            throw Invalid(path, "has an invalid representation");
        }

        if (!WireUtcInstantConverter.TryParse(text, out var parsed))
        {
            throw Invalid(path, "must specify a valid calendar instant");
        }

        return parsed;
    }

    internal static JsonElement ReadOpaqueElement(ref Utf8JsonReader reader)
    {
        if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
        {
            var checkReader = reader;
            EnsureNoDuplicateProperties(ref checkReader);
        }

        return JsonElement.ParseValue(ref reader);
    }

    /// <summary>
    /// The deepest nesting an opaque element may have: the serializer's default 64-level limit,
    /// checked before recursing so a caller-built element can never exhaust the stack.
    /// </summary>
    internal const int MaxOpaqueDepth = 64;

    internal static void ValidateOpaqueElement(JsonElement element) => ValidateOpaqueElement(element, depth: 1);

    private static void ValidateOpaqueElement(JsonElement element, int depth)
    {
        if (depth > MaxOpaqueDepth)
        {
            throw new JsonException($"Opaque JSON value exceeds the maximum nesting depth of {MaxOpaqueDepth}.");
        }

        if (element.ValueKind == JsonValueKind.Object)
        {
            Span<byte> keyArena = stackalloc byte[256];
            Span<int> keyOffsets = stackalloc int[8];
            Span<int> keyLengths = stackalloc int[8];
            int arenaCount = 0;
            int arenaBytes = 0;
            HashSet<string>? keys = null;

            foreach (var property in element.EnumerateObject())
            {
                if (keys is null)
                {
                    ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(property);
                    if (rawName.IndexOf((byte)'\\') < 0)
                    {
                        for (int k = 0; k < arenaCount; k++)
                        {
                            if (rawName.SequenceEqual(keyArena.Slice(keyOffsets[k], keyLengths[k])))
                            {
                                throw new JsonException($"Duplicate JSON property '{property.Name}'.");
                            }
                        }

                        if (arenaCount < 8 && arenaBytes + rawName.Length <= keyArena.Length)
                        {
                            rawName.CopyTo(keyArena[arenaBytes..]);
                            keyOffsets[arenaCount] = arenaBytes;
                            keyLengths[arenaCount] = rawName.Length;
                            arenaBytes += rawName.Length;
                            arenaCount++;
                        }
                        else
                        {
                            keys = MaterializeKeySet(keyArena, keyOffsets, keyLengths, arenaCount);
                            string fallbackName = property.Name;
                            if (!keys.Add(fallbackName))
                            {
                                throw new JsonException($"Duplicate JSON property '{fallbackName}'.");
                            }
                        }
                    }
                    else
                    {
                        keys = MaterializeKeySet(keyArena, keyOffsets, keyLengths, arenaCount);
                        string escapedName = property.Name;
                        if (!keys.Add(escapedName))
                        {
                            throw new JsonException($"Duplicate JSON property '{escapedName}'.");
                        }
                    }
                }
                else
                {
                    string name = property.Name;
                    if (!keys.Add(name))
                    {
                        throw new JsonException($"Duplicate JSON property '{name}'.");
                    }
                }

                if (property.Value.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
                {
                    ValidateOpaqueElement(property.Value, depth + 1);
                }
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in element.EnumerateArray())
            {
                if (item.ValueKind is JsonValueKind.Object or JsonValueKind.Array)
                {
                    ValidateOpaqueElement(item, depth + 1);
                }
            }
        }
    }

    private static void EnsureNoDuplicateProperties(ref Utf8JsonReader reader)
    {
        if (reader.TokenType == JsonTokenType.StartObject)
        {
            Span<byte> keyArena = stackalloc byte[256];
            Span<int> keyOffsets = stackalloc int[8];
            Span<int> keyLengths = stackalloc int[8];
            int arenaCount = 0;
            int arenaBytes = 0;
            HashSet<string>? keys = null;

            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndObject)
                {
                    return;
                }

                if (keys is null && !reader.HasValueSequence && !reader.ValueIsEscaped && Utf8.IsValid(reader.ValueSpan))
                {
                    ReadOnlySpan<byte> rawName = reader.ValueSpan;
                    for (int k = 0; k < arenaCount; k++)
                    {
                        if (rawName.SequenceEqual(keyArena.Slice(keyOffsets[k], keyLengths[k])))
                        {
                            throw new JsonException($"Duplicate JSON property '{reader.GetString()}'.");
                        }
                    }

                    if (arenaCount < 8 && arenaBytes + rawName.Length <= keyArena.Length)
                    {
                        rawName.CopyTo(keyArena[arenaBytes..]);
                        keyOffsets[arenaCount] = arenaBytes;
                        keyLengths[arenaCount] = rawName.Length;
                        arenaBytes += rawName.Length;
                        arenaCount++;
                    }
                    else
                    {
                        keys = MaterializeKeySet(keyArena, keyOffsets, keyLengths, arenaCount);
                        string fallbackName = reader.GetString() ?? string.Empty;
                        if (!keys.Add(fallbackName))
                        {
                            throw new JsonException($"Duplicate JSON property '{fallbackName}'.");
                        }
                    }
                }
                else
                {
                    keys ??= MaterializeKeySet(keyArena, keyOffsets, keyLengths, arenaCount);
                    string name = reader.GetString() ?? string.Empty;
                    if (!keys.Add(name))
                    {
                        throw new JsonException($"Duplicate JSON property '{name}'.");
                    }
                }

                if (!reader.Read())
                {
                    throw new JsonException("Unexpected end of JSON.");
                }

                if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
                {
                    EnsureNoDuplicateProperties(ref reader);
                }
            }
        }
        else if (reader.TokenType == JsonTokenType.StartArray)
        {
            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.EndArray)
                {
                    return;
                }

                if (reader.TokenType is JsonTokenType.StartObject or JsonTokenType.StartArray)
                {
                    EnsureNoDuplicateProperties(ref reader);
                }
            }
        }
    }

    private static HashSet<string> MaterializeKeySet(
        ReadOnlySpan<byte> keyArena,
        ReadOnlySpan<int> keyOffsets,
        ReadOnlySpan<int> keyLengths,
        int arenaCount)
    {
        var set = new HashSet<string>(arenaCount + 2, StringComparer.Ordinal);
        for (int i = 0; i < arenaCount; i++)
        {
            set.Add(Encoding.UTF8.GetString(keyArena.Slice(keyOffsets[i], keyLengths[i])));
        }

        return set;
    }

    private sealed class CountingBufferWriter : IBufferWriter<byte>
    {
        private byte[] scratch = new byte[2048];
        private int totalBytes;

        public int TotalBytes => this.totalBytes;

        public void Reset() => this.totalBytes = 0;

        public void TrimExcess()
        {
            if (this.scratch.Length > 16_384)
            {
                this.scratch = new byte[2048];
            }
        }

        public void Advance(int count)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(count);
            this.totalBytes = checked(this.totalBytes + count);
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            this.EnsureScratchCapacity(sizeHint);
            return this.scratch;
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            this.EnsureScratchCapacity(sizeHint);
            return this.scratch;
        }

        private void EnsureScratchCapacity(int sizeHint)
        {
            int required = Math.Max(sizeHint, 1);
            if (this.scratch.Length < required)
            {
                this.scratch = new byte[Math.Max(this.scratch.Length * 2, required)];
            }
        }
    }
}

internal readonly struct WirePathSegment
{
    internal readonly string? Property;
    internal readonly int Index;

    internal WirePathSegment(string property)
    {
        Property = property;
        Index = -1;
    }

    internal WirePathSegment(int index)
    {
        Property = null;
        Index = index;
    }
}

[InlineArray(16)]
internal struct WirePathBuffer
{
    private WirePathSegment _element0;
}

internal readonly ref struct WirePath
{
    private readonly Span<WirePathSegment> _segments;
    private readonly int _depth;

    internal WirePath(Span<WirePathSegment> segments)
    {
        _segments = segments;
        _depth = 0;
    }

    internal WirePath(WirePath parent, string property)
    {
        _segments = parent._segments;
        if (parent._depth < _segments.Length)
        {
            _segments[parent._depth] = new WirePathSegment(property);
        }

        _depth = parent._depth + 1;
    }

    internal WirePath(WirePath parent, int index)
    {
        _segments = parent._segments;
        if (parent._depth < _segments.Length)
        {
            _segments[parent._depth] = new WirePathSegment(index);
        }

        _depth = parent._depth + 1;
    }

    internal string Format()
    {
        if (_depth == 0)
        {
            return "$";
        }

        var builder = new StringBuilder("$");
        int count = Math.Min(_depth, _segments.Length);
        for (int i = 0; i < count; i++)
        {
            ref readonly var segment = ref _segments[i];
            if (segment.Property is not null)
            {
                builder.Append('.');
                builder.Append(segment.Property);
            }
            else
            {
                builder.Append('[');
                builder.Append(segment.Index.ToString(CultureInfo.InvariantCulture));
                builder.Append(']');
            }
        }

        return builder.ToString();
    }
}

internal sealed class WireUtcInstantConverter : JsonConverter<DateTimeOffset>
{
    private const string Format = "yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'";

    public override DateTimeOffset Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
        TryParse(reader.GetString(), out var instant) ? instant : throw new JsonException("Invalid UTC instant.");

    public override void Write(Utf8JsonWriter writer, DateTimeOffset value, JsonSerializerOptions options) =>
        writer.WriteStringValue(value.ToUniversalTime().ToString(Format, CultureInfo.InvariantCulture));

    internal static bool TryParse(ReadOnlySpan<char> text, out DateTimeOffset instant) =>
        DateTimeOffset.TryParseExact(text, Format, CultureInfo.InvariantCulture,
            DateTimeStyles.AssumeUniversal | DateTimeStyles.AdjustToUniversal, out instant);
}

internal sealed class WireIntegerConverter : JsonConverter<long>
{
    private const long Maximum = 9_007_199_254_740_991;

    public override long Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
    {
        var number = reader.GetDouble();
        return IsSafeInteger(number) ? (long)number : throw new JsonException("Invalid JSON integer.");
    }

    public override void Write(Utf8JsonWriter writer, long value, JsonSerializerOptions options)
    {
        if (value is < -Maximum or > Maximum)
        {
            throw new JsonException("JSON integer exceeds the JavaScript safe integer range.");
        }

        writer.WriteNumberValue(value);
    }

    internal static bool IsSafeInteger(double number) => Math.Abs(number) <= Maximum && number == Math.Truncate(number);
}
