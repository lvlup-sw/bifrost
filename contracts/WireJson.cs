using System.Buffers;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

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

    internal static int MeasureSerializedByteCount<T>(T value)
    {
        var typeInfo = WireValidators.ValidateAndGetTypeInfo(value);
        var buffer = t_countingBuffer ??= new CountingBufferWriter();
        buffer.Reset();
        var writer = t_countingWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer);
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

                if (keys is null && !reader.HasValueSequence && !reader.ValueIsEscaped)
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

internal static partial class WireValidators
{
    internal static JsonTypeInfo<T> ValidateAndGetTypeInfo<T>(T value)
    {
        WirePathBuffer buffer = default;
        var root = new WirePath(buffer);
        if (typeof(T) == typeof(ArchivedWorkActionV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkActionV1>(ref value);
            Validate_ArchivedWorkActionV1(typed, root);
            return CastTypeInfo<ArchivedWorkActionV1, T>(WireJsonContext.Default.ArchivedWorkActionV1);
        }
        else if (typeof(T) == typeof(ArchivedWorkEventV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkEventV1>(ref value);
            Validate_ArchivedWorkEventV1(typed, root);
            return CastTypeInfo<ArchivedWorkEventV1, T>(WireJsonContext.Default.ArchivedWorkEventV1);
        }
        else if (typeof(T) == typeof(ArchivedWorkHistoryV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkHistoryV1>(ref value);
            Validate_ArchivedWorkHistoryV1(typed, root);
            return CastTypeInfo<ArchivedWorkHistoryV1, T>(WireJsonContext.Default.ArchivedWorkHistoryV1);
        }
        else if (typeof(T) == typeof(ArchivedWorkPageV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkPageV1>(ref value);
            Validate_ArchivedWorkPageV1(typed, root);
            return CastTypeInfo<ArchivedWorkPageV1, T>(WireJsonContext.Default.ArchivedWorkPageV1);
        }
        else if (typeof(T) == typeof(ArchivedWorkSearchV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkSearchV1>(ref value);
            Validate_ArchivedWorkSearchV1(typed, root);
            return CastTypeInfo<ArchivedWorkSearchV1, T>(WireJsonContext.Default.ArchivedWorkSearchV1);
        }
        else if (typeof(T) == typeof(ArchivedWorkSummaryV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkSummaryV1>(ref value);
            Validate_ArchivedWorkSummaryV1(typed, root);
            return CastTypeInfo<ArchivedWorkSummaryV1, T>(WireJsonContext.Default.ArchivedWorkSummaryV1);
        }
        else if (typeof(T) == typeof(ArchivedWorkWaitV1))
        {
            var typed = Unsafe.As<T, ArchivedWorkWaitV1>(ref value);
            Validate_ArchivedWorkWaitV1(typed, root);
            return CastTypeInfo<ArchivedWorkWaitV1, T>(WireJsonContext.Default.ArchivedWorkWaitV1);
        }
        else if (typeof(T) == typeof(ArtifactRefV1))
        {
            var typed = Unsafe.As<T, ArtifactRefV1>(ref value);
            Validate_ArtifactRefV1(typed, root);
            return CastTypeInfo<ArtifactRefV1, T>(WireJsonContext.Default.ArtifactRefV1);
        }
        else if (typeof(T) == typeof(BatchItemStatusV1))
        {
            var typed = Unsafe.As<T, BatchItemStatusV1>(ref value);
            Validate_BatchItemStatusV1(typed, root);
            return CastTypeInfo<BatchItemStatusV1, T>(WireJsonContext.Default.BatchItemStatusV1);
        }
        else if (typeof(T) == typeof(DispatchConflictV2))
        {
            var typed = Unsafe.As<T, DispatchConflictV2>(ref value);
            Validate_DispatchConflictV2(typed, root);
            return CastTypeInfo<DispatchConflictV2, T>(WireJsonContext.Default.DispatchConflictV2);
        }
        else if (typeof(T) == typeof(EffectObservationKindV1))
        {
            var typed = Unsafe.As<T, EffectObservationKindV1>(ref value);
            Validate_EffectObservationKindV1(typed, root);
            return CastTypeInfo<EffectObservationKindV1, T>(WireJsonContext.Default.EffectObservationKindV1);
        }
        else if (typeof(T) == typeof(EffectObservationV1))
        {
            var typed = Unsafe.As<T, EffectObservationV1>(ref value);
            Validate_EffectObservationV1(typed, root);
            return CastTypeInfo<EffectObservationV1, T>(WireJsonContext.Default.EffectObservationV1);
        }
        else if (typeof(T) == typeof(EffectReviewAuditV1))
        {
            var typed = Unsafe.As<T, EffectReviewAuditV1>(ref value);
            Validate_EffectReviewAuditV1(typed, root);
            return CastTypeInfo<EffectReviewAuditV1, T>(WireJsonContext.Default.EffectReviewAuditV1);
        }
        else if (typeof(T) == typeof(EffectReviewCommandV1))
        {
            var typed = Unsafe.As<T, EffectReviewCommandV1>(ref value);
            Validate_EffectReviewCommandV1(typed, root);
            return CastTypeInfo<EffectReviewCommandV1, T>(WireJsonContext.Default.EffectReviewCommandV1);
        }
        else if (typeof(T) == typeof(EffectReviewCompletionV1))
        {
            var typed = Unsafe.As<T, EffectReviewCompletionV1>(ref value);
            Validate_EffectReviewCompletionV1(typed, root);
            return CastTypeInfo<EffectReviewCompletionV1, T>(WireJsonContext.Default.EffectReviewCompletionV1);
        }
        else if (typeof(T) == typeof(EffectReviewReceiptV1))
        {
            var typed = Unsafe.As<T, EffectReviewReceiptV1>(ref value);
            Validate_EffectReviewReceiptV1(typed, root);
            return CastTypeInfo<EffectReviewReceiptV1, T>(WireJsonContext.Default.EffectReviewReceiptV1);
        }
        else if (typeof(T) == typeof(EffectReviewResolutionV1))
        {
            var typed = Unsafe.As<T, EffectReviewResolutionV1>(ref value);
            Validate_EffectReviewResolutionV1(typed, root);
            return CastTypeInfo<EffectReviewResolutionV1, T>(WireJsonContext.Default.EffectReviewResolutionV1);
        }
        else if (typeof(T) == typeof(HostRoleV1))
        {
            var typed = Unsafe.As<T, HostRoleV1>(ref value);
            Validate_HostRoleV1(typed, root);
            return CastTypeInfo<HostRoleV1, T>(WireJsonContext.Default.HostRoleV1);
        }
        else if (typeof(T) == typeof(ImportedWorkStopReceiptV1))
        {
            var typed = Unsafe.As<T, ImportedWorkStopReceiptV1>(ref value);
            Validate_ImportedWorkStopReceiptV1(typed, root);
            return CastTypeInfo<ImportedWorkStopReceiptV1, T>(WireJsonContext.Default.ImportedWorkStopReceiptV1);
        }
        else if (typeof(T) == typeof(JobActionAuditV1))
        {
            var typed = Unsafe.As<T, JobActionAuditV1>(ref value);
            Validate_JobActionAuditV1(typed, root);
            return CastTypeInfo<JobActionAuditV1, T>(WireJsonContext.Default.JobActionAuditV1);
        }
        else if (typeof(T) == typeof(JobAttemptEventKindV1))
        {
            var typed = Unsafe.As<T, JobAttemptEventKindV1>(ref value);
            Validate_JobAttemptEventKindV1(typed, root);
            return CastTypeInfo<JobAttemptEventKindV1, T>(WireJsonContext.Default.JobAttemptEventKindV1);
        }
        else if (typeof(T) == typeof(JobAttemptEventKindV2))
        {
            var typed = Unsafe.As<T, JobAttemptEventKindV2>(ref value);
            Validate_JobAttemptEventKindV2(typed, root);
            return CastTypeInfo<JobAttemptEventKindV2, T>(WireJsonContext.Default.JobAttemptEventKindV2);
        }
        else if (typeof(T) == typeof(JobAttemptEventV1))
        {
            var typed = Unsafe.As<T, JobAttemptEventV1>(ref value);
            Validate_JobAttemptEventV1(typed, root);
            return CastTypeInfo<JobAttemptEventV1, T>(WireJsonContext.Default.JobAttemptEventV1);
        }
        else if (typeof(T) == typeof(JobAttemptEventV2))
        {
            var typed = Unsafe.As<T, JobAttemptEventV2>(ref value);
            Validate_JobAttemptEventV2(typed, root);
            return CastTypeInfo<JobAttemptEventV2, T>(WireJsonContext.Default.JobAttemptEventV2);
        }
        else if (typeof(T) == typeof(JobAttemptHistoryV1))
        {
            var typed = Unsafe.As<T, JobAttemptHistoryV1>(ref value);
            Validate_JobAttemptHistoryV1(typed, root);
            return CastTypeInfo<JobAttemptHistoryV1, T>(WireJsonContext.Default.JobAttemptHistoryV1);
        }
        else if (typeof(T) == typeof(JobAttemptHistoryV2))
        {
            var typed = Unsafe.As<T, JobAttemptHistoryV2>(ref value);
            Validate_JobAttemptHistoryV2(typed, root);
            return CastTypeInfo<JobAttemptHistoryV2, T>(WireJsonContext.Default.JobAttemptHistoryV2);
        }
        else if (typeof(T) == typeof(JobCapabilitiesV1))
        {
            var typed = Unsafe.As<T, JobCapabilitiesV1>(ref value);
            Validate_JobCapabilitiesV1(typed, root);
            return CastTypeInfo<JobCapabilitiesV1, T>(WireJsonContext.Default.JobCapabilitiesV1);
        }
        else if (typeof(T) == typeof(JobDependencyHistoryV1))
        {
            var typed = Unsafe.As<T, JobDependencyHistoryV1>(ref value);
            Validate_JobDependencyHistoryV1(typed, root);
            return CastTypeInfo<JobDependencyHistoryV1, T>(WireJsonContext.Default.JobDependencyHistoryV1);
        }
        else if (typeof(T) == typeof(JobDependencyTransitionV1))
        {
            var typed = Unsafe.As<T, JobDependencyTransitionV1>(ref value);
            Validate_JobDependencyTransitionV1(typed, root);
            return CastTypeInfo<JobDependencyTransitionV1, T>(WireJsonContext.Default.JobDependencyTransitionV1);
        }
        else if (typeof(T) == typeof(JobEffectFreeRerunReceiptWireV1))
        {
            var typed = Unsafe.As<T, JobEffectFreeRerunReceiptWireV1>(ref value);
            Validate_JobEffectFreeRerunReceiptWireV1(typed, root);
            return CastTypeInfo<JobEffectFreeRerunReceiptWireV1, T>(WireJsonContext.Default.JobEffectFreeRerunReceiptWireV1);
        }
        else if (typeof(T) == typeof(JobEffectFreeRerunRequestWireV1))
        {
            var typed = Unsafe.As<T, JobEffectFreeRerunRequestWireV1>(ref value);
            Validate_JobEffectFreeRerunRequestWireV1(typed, root);
            return CastTypeInfo<JobEffectFreeRerunRequestWireV1, T>(WireJsonContext.Default.JobEffectFreeRerunRequestWireV1);
        }
        else if (typeof(T) == typeof(JobExternalWaitHistoryV1))
        {
            var typed = Unsafe.As<T, JobExternalWaitHistoryV1>(ref value);
            Validate_JobExternalWaitHistoryV1(typed, root);
            return CastTypeInfo<JobExternalWaitHistoryV1, T>(WireJsonContext.Default.JobExternalWaitHistoryV1);
        }
        else if (typeof(T) == typeof(JobExternalWaitV1))
        {
            var typed = Unsafe.As<T, JobExternalWaitV1>(ref value);
            Validate_JobExternalWaitV1(typed, root);
            return CastTypeInfo<JobExternalWaitV1, T>(WireJsonContext.Default.JobExternalWaitV1);
        }
        else if (typeof(T) == typeof(JobKeyV1))
        {
            var typed = Unsafe.As<T, JobKeyV1>(ref value);
            Validate_JobKeyV1(typed, root);
            return CastTypeInfo<JobKeyV1, T>(WireJsonContext.Default.JobKeyV1);
        }
        else if (typeof(T) == typeof(JobOutcomeHistoryEntryV1))
        {
            var typed = Unsafe.As<T, JobOutcomeHistoryEntryV1>(ref value);
            Validate_JobOutcomeHistoryEntryV1(typed, root);
            return CastTypeInfo<JobOutcomeHistoryEntryV1, T>(WireJsonContext.Default.JobOutcomeHistoryEntryV1);
        }
        else if (typeof(T) == typeof(JobOutcomeHistoryV1))
        {
            var typed = Unsafe.As<T, JobOutcomeHistoryV1>(ref value);
            Validate_JobOutcomeHistoryV1(typed, root);
            return CastTypeInfo<JobOutcomeHistoryV1, T>(WireJsonContext.Default.JobOutcomeHistoryV1);
        }
        else if (typeof(T) == typeof(JobPoolSearchPageV1))
        {
            var typed = Unsafe.As<T, JobPoolSearchPageV1>(ref value);
            Validate_JobPoolSearchPageV1(typed, root);
            return CastTypeInfo<JobPoolSearchPageV1, T>(WireJsonContext.Default.JobPoolSearchPageV1);
        }
        else if (typeof(T) == typeof(JobPoolSearchV1))
        {
            var typed = Unsafe.As<T, JobPoolSearchV1>(ref value);
            Validate_JobPoolSearchV1(typed, root);
            return CastTypeInfo<JobPoolSearchV1, T>(WireJsonContext.Default.JobPoolSearchV1);
        }
        else if (typeof(T) == typeof(JobRequestV1))
        {
            var typed = Unsafe.As<T, JobRequestV1>(ref value);
            Validate_JobRequestV1(typed, root);
            return CastTypeInfo<JobRequestV1, T>(WireJsonContext.Default.JobRequestV1);
        }
        else if (typeof(T) == typeof(JobRerunLineageWireV1))
        {
            var typed = Unsafe.As<T, JobRerunLineageWireV1>(ref value);
            Validate_JobRerunLineageWireV1(typed, root);
            return CastTypeInfo<JobRerunLineageWireV1, T>(WireJsonContext.Default.JobRerunLineageWireV1);
        }
        else if (typeof(T) == typeof(JobResultV1))
        {
            var typed = Unsafe.As<T, JobResultV1>(ref value);
            Validate_JobResultV1(typed, root);
            return CastTypeInfo<JobResultV1, T>(WireJsonContext.Default.JobResultV1);
        }
        else if (typeof(T) == typeof(JobScopeSearchPageV1))
        {
            var typed = Unsafe.As<T, JobScopeSearchPageV1>(ref value);
            Validate_JobScopeSearchPageV1(typed, root);
            return CastTypeInfo<JobScopeSearchPageV1, T>(WireJsonContext.Default.JobScopeSearchPageV1);
        }
        else if (typeof(T) == typeof(JobScopeSearchV1))
        {
            var typed = Unsafe.As<T, JobScopeSearchV1>(ref value);
            Validate_JobScopeSearchV1(typed, root);
            return CastTypeInfo<JobScopeSearchV1, T>(WireJsonContext.Default.JobScopeSearchV1);
        }
        else if (typeof(T) == typeof(JobStartKeyV1))
        {
            var typed = Unsafe.As<T, JobStartKeyV1>(ref value);
            Validate_JobStartKeyV1(typed, root);
            return CastTypeInfo<JobStartKeyV1, T>(WireJsonContext.Default.JobStartKeyV1);
        }
        else if (typeof(T) == typeof(JobStartV1))
        {
            var typed = Unsafe.As<T, JobStartV1>(ref value);
            Validate_JobStartV1(typed, root);
            return CastTypeInfo<JobStartV1, T>(WireJsonContext.Default.JobStartV1);
        }
        else if (typeof(T) == typeof(JobStateV1))
        {
            var typed = Unsafe.As<T, JobStateV1>(ref value);
            Validate_JobStateV1(typed, root);
            return CastTypeInfo<JobStateV1, T>(WireJsonContext.Default.JobStateV1);
        }
        else if (typeof(T) == typeof(JobStatusV1))
        {
            var typed = Unsafe.As<T, JobStatusV1>(ref value);
            Validate_JobStatusV1(typed, root);
            return CastTypeInfo<JobStatusV1, T>(WireJsonContext.Default.JobStatusV1);
        }
        else if (typeof(T) == typeof(JobTenantCountsV1))
        {
            var typed = Unsafe.As<T, JobTenantCountsV1>(ref value);
            Validate_JobTenantCountsV1(typed, root);
            return CastTypeInfo<JobTenantCountsV1, T>(WireJsonContext.Default.JobTenantCountsV1);
        }
        else if (typeof(T) == typeof(JobWorkHistoryEntryV1))
        {
            var typed = Unsafe.As<T, JobWorkHistoryEntryV1>(ref value);
            Validate_JobWorkHistoryEntryV1(typed, root);
            return CastTypeInfo<JobWorkHistoryEntryV1, T>(WireJsonContext.Default.JobWorkHistoryEntryV1);
        }
        else if (typeof(T) == typeof(JobWorkHistoryV1))
        {
            var typed = Unsafe.As<T, JobWorkHistoryV1>(ref value);
            Validate_JobWorkHistoryV1(typed, root);
            return CastTypeInfo<JobWorkHistoryV1, T>(WireJsonContext.Default.JobWorkHistoryV1);
        }
        else if (typeof(T) == typeof(JobWorkerLaunchHistoryV1))
        {
            var typed = Unsafe.As<T, JobWorkerLaunchHistoryV1>(ref value);
            Validate_JobWorkerLaunchHistoryV1(typed, root);
            return CastTypeInfo<JobWorkerLaunchHistoryV1, T>(WireJsonContext.Default.JobWorkerLaunchHistoryV1);
        }
        else if (typeof(T) == typeof(JobWorkerLaunchStateV1))
        {
            var typed = Unsafe.As<T, JobWorkerLaunchStateV1>(ref value);
            Validate_JobWorkerLaunchStateV1(typed, root);
            return CastTypeInfo<JobWorkerLaunchStateV1, T>(WireJsonContext.Default.JobWorkerLaunchStateV1);
        }
        else if (typeof(T) == typeof(JobWorkerLaunchV1))
        {
            var typed = Unsafe.As<T, JobWorkerLaunchV1>(ref value);
            Validate_JobWorkerLaunchV1(typed, root);
            return CastTypeInfo<JobWorkerLaunchV1, T>(WireJsonContext.Default.JobWorkerLaunchV1);
        }
        else if (typeof(T) == typeof(LegacyWorkRerunAction))
        {
            var typed = Unsafe.As<T, LegacyWorkRerunAction>(ref value);
            Validate_LegacyWorkRerunAction(typed, root);
            return CastTypeInfo<LegacyWorkRerunAction, T>(WireJsonContext.Default.LegacyWorkRerunAction);
        }
        else if (typeof(T) == typeof(LegacyWorkRerunAudit))
        {
            var typed = Unsafe.As<T, LegacyWorkRerunAudit>(ref value);
            Validate_LegacyWorkRerunAudit(typed, root);
            return CastTypeInfo<LegacyWorkRerunAudit, T>(WireJsonContext.Default.LegacyWorkRerunAudit);
        }
        else if (typeof(T) == typeof(LegacyWorkRerunReceipt))
        {
            var typed = Unsafe.As<T, LegacyWorkRerunReceipt>(ref value);
            Validate_LegacyWorkRerunReceipt(typed, root);
            return CastTypeInfo<LegacyWorkRerunReceipt, T>(WireJsonContext.Default.LegacyWorkRerunReceipt);
        }
        else if (typeof(T) == typeof(LegacyWorkState))
        {
            var typed = Unsafe.As<T, LegacyWorkState>(ref value);
            Validate_LegacyWorkState(typed, root);
            return CastTypeInfo<LegacyWorkState, T>(WireJsonContext.Default.LegacyWorkState);
        }
        else if (typeof(T) == typeof(LegacyWorkStatusV2))
        {
            var typed = Unsafe.As<T, LegacyWorkStatusV2>(ref value);
            Validate_LegacyWorkStatusV2(typed, root);
            return CastTypeInfo<LegacyWorkStatusV2, T>(WireJsonContext.Default.LegacyWorkStatusV2);
        }
        else if (typeof(T) == typeof(LegacyWorkStopAction))
        {
            var typed = Unsafe.As<T, LegacyWorkStopAction>(ref value);
            Validate_LegacyWorkStopAction(typed, root);
            return CastTypeInfo<LegacyWorkStopAction, T>(WireJsonContext.Default.LegacyWorkStopAction);
        }
        else if (typeof(T) == typeof(LegacyWorkStopAudit))
        {
            var typed = Unsafe.As<T, LegacyWorkStopAudit>(ref value);
            Validate_LegacyWorkStopAudit(typed, root);
            return CastTypeInfo<LegacyWorkStopAudit, T>(WireJsonContext.Default.LegacyWorkStopAudit);
        }
        else if (typeof(T) == typeof(LegacyWorkStopReceipt))
        {
            var typed = Unsafe.As<T, LegacyWorkStopReceipt>(ref value);
            Validate_LegacyWorkStopReceipt(typed, root);
            return CastTypeInfo<LegacyWorkStopReceipt, T>(WireJsonContext.Default.LegacyWorkStopReceipt);
        }
        else if (typeof(T) == typeof(LegacyWorkStopState))
        {
            var typed = Unsafe.As<T, LegacyWorkStopState>(ref value);
            Validate_LegacyWorkStopState(typed, root);
            return CastTypeInfo<LegacyWorkStopState, T>(WireJsonContext.Default.LegacyWorkStopState);
        }
        else if (typeof(T) == typeof(OutcomeKindV1))
        {
            var typed = Unsafe.As<T, OutcomeKindV1>(ref value);
            Validate_OutcomeKindV1(typed, root);
            return CastTypeInfo<OutcomeKindV1, T>(WireJsonContext.Default.OutcomeKindV1);
        }
        else if (typeof(T) == typeof(PoolTenantCountsV1))
        {
            var typed = Unsafe.As<T, PoolTenantCountsV1>(ref value);
            Validate_PoolTenantCountsV1(typed, root);
            return CastTypeInfo<PoolTenantCountsV1, T>(WireJsonContext.Default.PoolTenantCountsV1);
        }
        else if (typeof(T) == typeof(ReceiptV1))
        {
            var typed = Unsafe.As<T, ReceiptV1>(ref value);
            Validate_ReceiptV1(typed, root);
            return CastTypeInfo<ReceiptV1, T>(WireJsonContext.Default.ReceiptV1);
        }
        else if (typeof(T) == typeof(RoleBindingV1))
        {
            var typed = Unsafe.As<T, RoleBindingV1>(ref value);
            Validate_RoleBindingV1(typed, root);
            return CastTypeInfo<RoleBindingV1, T>(WireJsonContext.Default.RoleBindingV1);
        }
        else if (typeof(T) == typeof(ScheduleCadenceV1))
        {
            var typed = Unsafe.As<T, ScheduleCadenceV1>(ref value);
            Validate_ScheduleCadenceV1(typed, root);
            return CastTypeInfo<ScheduleCadenceV1, T>(WireJsonContext.Default.ScheduleCadenceV1);
        }
        else if (typeof(T) == typeof(ScheduleChangeV1))
        {
            var typed = Unsafe.As<T, ScheduleChangeV1>(ref value);
            Validate_ScheduleChangeV1(typed, root);
            return CastTypeInfo<ScheduleChangeV1, T>(WireJsonContext.Default.ScheduleChangeV1);
        }
        else if (typeof(T) == typeof(ScheduleDescriptorV1))
        {
            var typed = Unsafe.As<T, ScheduleDescriptorV1>(ref value);
            Validate_ScheduleDescriptorV1(typed, root);
            return CastTypeInfo<ScheduleDescriptorV1, T>(WireJsonContext.Default.ScheduleDescriptorV1);
        }
        else if (typeof(T) == typeof(ScheduleDiscoveryPageV1))
        {
            var typed = Unsafe.As<T, ScheduleDiscoveryPageV1>(ref value);
            Validate_ScheduleDiscoveryPageV1(typed, root);
            return CastTypeInfo<ScheduleDiscoveryPageV1, T>(WireJsonContext.Default.ScheduleDiscoveryPageV1);
        }
        else if (typeof(T) == typeof(ScheduleDiscoveryQueryV1))
        {
            var typed = Unsafe.As<T, ScheduleDiscoveryQueryV1>(ref value);
            Validate_ScheduleDiscoveryQueryV1(typed, root);
            return CastTypeInfo<ScheduleDiscoveryQueryV1, T>(WireJsonContext.Default.ScheduleDiscoveryQueryV1);
        }
        else if (typeof(T) == typeof(ScheduleOccurrenceStatusV1))
        {
            var typed = Unsafe.As<T, ScheduleOccurrenceStatusV1>(ref value);
            Validate_ScheduleOccurrenceStatusV1(typed, root);
            return CastTypeInfo<ScheduleOccurrenceStatusV1, T>(WireJsonContext.Default.ScheduleOccurrenceStatusV1);
        }
        else if (typeof(T) == typeof(ScheduleOccurrenceV1))
        {
            var typed = Unsafe.As<T, ScheduleOccurrenceV1>(ref value);
            Validate_ScheduleOccurrenceV1(typed, root);
            return CastTypeInfo<ScheduleOccurrenceV1, T>(WireJsonContext.Default.ScheduleOccurrenceV1);
        }
        else if (typeof(T) == typeof(ScheduleOperatorActionV1))
        {
            var typed = Unsafe.As<T, ScheduleOperatorActionV1>(ref value);
            Validate_ScheduleOperatorActionV1(typed, root);
            return CastTypeInfo<ScheduleOperatorActionV1, T>(WireJsonContext.Default.ScheduleOperatorActionV1);
        }
        else if (typeof(T) == typeof(ScheduleOperatorReceiptV1))
        {
            var typed = Unsafe.As<T, ScheduleOperatorReceiptV1>(ref value);
            Validate_ScheduleOperatorReceiptV1(typed, root);
            return CastTypeInfo<ScheduleOperatorReceiptV1, T>(WireJsonContext.Default.ScheduleOperatorReceiptV1);
        }
        else if (typeof(T) == typeof(ScheduleOperatorRequestV1))
        {
            var typed = Unsafe.As<T, ScheduleOperatorRequestV1>(ref value);
            Validate_ScheduleOperatorRequestV1(typed, root);
            return CastTypeInfo<ScheduleOperatorRequestV1, T>(WireJsonContext.Default.ScheduleOperatorRequestV1);
        }
        else if (typeof(T) == typeof(WorkflowActivationStandingV1))
        {
            var typed = Unsafe.As<T, WorkflowActivationStandingV1>(ref value);
            Validate_WorkflowActivationStandingV1(typed, root);
            return CastTypeInfo<WorkflowActivationStandingV1, T>(WireJsonContext.Default.WorkflowActivationStandingV1);
        }
        else if (typeof(T) == typeof(WorkflowRunCensusEntryV1))
        {
            var typed = Unsafe.As<T, WorkflowRunCensusEntryV1>(ref value);
            Validate_WorkflowRunCensusEntryV1(typed, root);
            return CastTypeInfo<WorkflowRunCensusEntryV1, T>(WireJsonContext.Default.WorkflowRunCensusEntryV1);
        }
        else if (typeof(T) == typeof(WorkflowRunCensusV1))
        {
            var typed = Unsafe.As<T, WorkflowRunCensusV1>(ref value);
            Validate_WorkflowRunCensusV1(typed, root);
            return CastTypeInfo<WorkflowRunCensusV1, T>(WireJsonContext.Default.WorkflowRunCensusV1);
        }
        else
        {
            throw new NotSupportedException($"No Bifrost wire contract exists for {typeof(T).FullName}.");
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static JsonTypeInfo<TOut> CastTypeInfo<TIn, TOut>(JsonTypeInfo<TIn> info) =>
        Unsafe.As<JsonTypeInfo<TIn>, JsonTypeInfo<TOut>>(ref info);
}
