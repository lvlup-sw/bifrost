// =============================================================================
// <copyright file="CanonicalJsonDigest.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Unicode;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Computes and verifies a deterministic SHA-256 digest over a <see cref="JsonElement"/> value that stays invariant
/// across PostgreSQL <c>jsonb</c> object-key reordering and whitespace normalization.
/// </summary>
internal static class CanonicalJsonDigest
{
    private static readonly JsonWriterOptions WriterOptions = new()
    {
        Indented = false,
        SkipValidation = true,
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    [ThreadStatic]
    private static ArrayBufferWriter<byte>? bufferWriter;

    [ThreadStatic]
    private static Utf8JsonWriter? jsonWriter;

    internal static string ComputeHex(JsonElement element)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        if (element.ValueKind is JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False or JsonValueKind.Null)
        {
            SHA256.HashData(JsonMarshal.GetRawUtf8Value(element), hash);
            return Convert.ToHexStringLower(hash);
        }

        var buffer = bufferWriter ??= new ArrayBufferWriter<byte>(512);
        buffer.ResetWrittenCount();
        var writer = jsonWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer, WriterOptions);
            jsonWriter = writer;
        }
        else
        {
            writer.Reset(buffer);
        }

        try
        {
            WriteCanonical(writer, element);
            writer.Flush();
        }
        catch (InvalidOperationException error)
        {
            bufferWriter = null;
            jsonWriter = null;
            throw new ArgumentException("JSON string contains an unpaired UTF-16 surrogate.", nameof(element), error);
        }

        SHA256.HashData(buffer.WrittenSpan, hash);
        if (buffer.Capacity > 65_536)
        {
            bufferWriter = null;
            jsonWriter = null;
        }

        return Convert.ToHexStringLower(hash);
    }

    /// <summary>Returns the canonical text whose UTF-8 SHA-256 is <see cref="ComputeHex"/> of the same element.</summary>
    internal static string ComputeCanonicalText(JsonElement element)
    {
        if (element.ValueKind is JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False or JsonValueKind.Null)
        {
            return Encoding.UTF8.GetString(JsonMarshal.GetRawUtf8Value(element));
        }

        var buffer = new ArrayBufferWriter<byte>(256);
        try
        {
            using var writer = new Utf8JsonWriter(buffer, WriterOptions);
            WriteCanonical(writer, element);
        }
        catch (InvalidOperationException error)
        {
            throw new ArgumentException("JSON string contains an unpaired UTF-16 surrogate.", nameof(element), error);
        }

        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>
    /// Returns whether PostgreSQL <c>jsonb</c> stores the element so that it reads back with the same canonical digest.
    /// It does not for a top-level <c>null</c>, a string or name with a NUL character, a number with an exponent, or a
    /// negative zero, because <c>jsonb</c> rejects or rewrites those values.
    /// </summary>
    internal static bool JsonbPreserves(JsonElement element)
    {
        if (element.ValueKind == JsonValueKind.Null)
        {
            return false;
        }

        try
        {
            return JsonbPreservesValue(element);
        }
        catch (InvalidOperationException error)
        {
            throw new ArgumentException("JSON string contains an unpaired UTF-16 surrogate.", nameof(element), error);
        }
    }

    private static bool JsonbPreservesValue(JsonElement element)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                foreach (var prop in element.EnumerateObject())
                {
                    ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(prop);
                    if ((rawName.IndexOf((byte)'\\') >= 0 && prop.Name.Contains('\0', StringComparison.Ordinal))
                        || !JsonbPreservesValue(prop.Value))
                    {
                        return false;
                    }
                }

                return true;
            case JsonValueKind.Array:
                foreach (var item in element.EnumerateArray())
                {
                    if (!JsonbPreservesValue(item))
                    {
                        return false;
                    }
                }

                return true;
            case JsonValueKind.String:
                ReadOnlySpan<byte> rawString = JsonMarshal.GetRawUtf8Value(element);
                if (rawString.IndexOf((byte)'\\') < 0)
                {
                    return true;
                }

                return !(element.GetString() ?? string.Empty).Contains('\0', StringComparison.Ordinal);
            case JsonValueKind.Number:
                ReadOnlySpan<byte> raw = JsonMarshal.GetRawUtf8Value(element);
                return raw.IndexOfAny((byte)'e', (byte)'E') < 0 && !(raw.Length > 1 && raw[0] == (byte)'-' && raw[1..].IndexOfAnyExcept((byte)'0', (byte)'.') < 0);
            default:
                return true;
        }
    }

    internal static string ComputeRawUtf8Hex(ReadOnlySpan<byte> rawUtf8)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(rawUtf8, hash);
        return Convert.ToHexStringLower(hash);
    }

    internal static bool MatchesHex(JsonElement element, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(element);
        if (rawUtf8.IndexOf((byte)'\\') < 0)
        {
            Span<byte> rawHash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData(rawUtf8, rawHash);
            if (HashEqualsLowerHex(rawHash, expectedHex))
            {
                return true;
            }
        }

        Span<byte> canonicalHash = stackalloc byte[SHA256.HashSizeInBytes];
        ComputeHash(element, canonicalHash);
        if (HashEqualsLowerHex(canonicalHash, expectedHex))
        {
            return true;
        }

        if (rawUtf8.IndexOf((byte)'\\') >= 0)
        {
            Span<byte> rawHash = stackalloc byte[SHA256.HashSizeInBytes];
            SHA256.HashData(rawUtf8, rawHash);
            return HashEqualsLowerHex(rawHash, expectedHex);
        }

        return false;
    }

    internal static bool MatchesTextHex(string json, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        int maxBytes = Encoding.UTF8.GetMaxByteCount(json.Length);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        if (maxBytes <= 1024)
        {
            Span<byte> utf8 = stackalloc byte[maxBytes];
            int written = Encoding.UTF8.GetBytes(json.AsSpan(), utf8);
            SHA256.HashData(utf8[..written], hash);
            return HashEqualsLowerHex(hash, expectedHex);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(json.AsSpan(), rented);
            SHA256.HashData(rented.AsSpan(0, written), hash);
            return HashEqualsLowerHex(hash, expectedHex);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
    }

    private static void ComputeHash(JsonElement element, Span<byte> destination)
    {
        if (element.ValueKind is JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False or JsonValueKind.Null)
        {
            SHA256.HashData(JsonMarshal.GetRawUtf8Value(element), destination);
            return;
        }

        var buffer = bufferWriter ??= new ArrayBufferWriter<byte>(512);
        buffer.ResetWrittenCount();
        var writer = jsonWriter;
        if (writer is null)
        {
            writer = new Utf8JsonWriter(buffer, WriterOptions);
            jsonWriter = writer;
        }
        else
        {
            writer.Reset(buffer);
        }

        try
        {
            WriteCanonical(writer, element);
            writer.Flush();
        }
        catch (InvalidOperationException error)
        {
            bufferWriter = null;
            jsonWriter = null;
            throw new ArgumentException("JSON string contains an unpaired UTF-16 surrogate.", nameof(element), error);
        }

        SHA256.HashData(buffer.WrittenSpan, destination);
        if (buffer.Capacity > 65_536)
        {
            bufferWriter = null;
            jsonWriter = null;
        }
    }

    private static bool HashEqualsLowerHex(ReadOnlySpan<byte> hash, string expectedHex)
    {
        const string Hex = "0123456789abcdef";
        for (int i = 0; i < hash.Length; i++)
        {
            byte b = hash[i];
            int charIndex = i << 1;
            if (expectedHex[charIndex] != Hex[b >> 4] || expectedHex[charIndex + 1] != Hex[b & 0x0F])
            {
                return false;
            }
        }

        return true;
    }

    private static void WriteCanonical(Utf8JsonWriter writer, JsonElement element)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                WriteCanonicalObject(writer, element);
                break;
            case JsonValueKind.Array:
                writer.WriteStartArray();
                foreach (var item in element.EnumerateArray())
                {
                    WriteCanonical(writer, item);
                }

                writer.WriteEndArray();
                break;
            case JsonValueKind.String:
                ReadOnlySpan<byte> rawString = JsonMarshal.GetRawUtf8Value(element);
                if (rawString.Length >= 2 && rawString.IndexOf((byte)'\\') < 0)
                {
                    writer.WriteStringValue(rawString[1..^1]);
                }
                else
                {
                    writer.WriteStringValue(element.GetString());
                }

                break;
            case JsonValueKind.Number:
                writer.WriteRawValue(JsonMarshal.GetRawUtf8Value(element), skipInputValidation: true);
                break;
            case JsonValueKind.True:
                writer.WriteBooleanValue(true);
                break;
            case JsonValueKind.False:
                writer.WriteBooleanValue(false);
                break;
            case JsonValueKind.Null:
                writer.WriteNullValue();
                break;
        }
    }

    private static void WriteCanonicalObject(Utf8JsonWriter writer, JsonElement element)
    {
        writer.WriteStartObject();
        var enumerator = element.EnumerateObject();
        if (!enumerator.MoveNext())
        {
            writer.WriteEndObject();
            return;
        }

        JsonProperty first = enumerator.Current;
        if (!enumerator.MoveNext())
        {
            WriteCanonicalProperty(writer, first);
            writer.WriteEndObject();
            return;
        }

        JsonProperty second = enumerator.Current;
        if (!enumerator.MoveNext())
        {
            if (CompareCanonicalPropertyNames(first, second) <= 0)
            {
                WriteCanonicalProperty(writer, first);
                WriteCanonicalProperty(writer, second);
            }
            else
            {
                WriteCanonicalProperty(writer, second);
                WriteCanonicalProperty(writer, first);
            }

            writer.WriteEndObject();
            return;
        }

        JsonProperty[] rented = ArrayPool<JsonProperty>.Shared.Rent(8);
        int count = 0;
        try
        {
            rented[count++] = first;
            rented[count++] = second;
            rented[count++] = enumerator.Current;
            while (enumerator.MoveNext())
            {
                if (count == rented.Length)
                {
                    JsonProperty[] grown = ArrayPool<JsonProperty>.Shared.Rent(rented.Length * 2);
                    rented.AsSpan(0, count).CopyTo(grown);
                    ArrayPool<JsonProperty>.Shared.Return(rented, clearArray: true);
                    rented = grown;
                }

                rented[count++] = enumerator.Current;
            }

            if (count <= 16)
            {
                for (int i = 1; i < count; i++)
                {
                    JsonProperty current = rented[i];
                    int j = i - 1;
                    while (j >= 0 && CompareCanonicalPropertyNames(rented[j], current) > 0)
                    {
                        rented[j + 1] = rented[j];
                        j--;
                    }

                    rented[j + 1] = current;
                }
            }
            else
            {
                Array.Sort(rented, 0, count, CanonicalPropertyNameComparer.Instance);
            }

            for (int i = 0; i < count; i++)
            {
                WriteCanonicalProperty(writer, rented[i]);
            }
        }
        finally
        {
            ArrayPool<JsonProperty>.Shared.Return(rented, clearArray: true);
        }

        writer.WriteEndObject();
    }

    private static void WriteCanonicalProperty(Utf8JsonWriter writer, JsonProperty prop)
    {
        ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(prop);
        if (rawName.IndexOf((byte)'\\') < 0 && Utf8.IsValid(rawName))
        {
            writer.WritePropertyName(rawName);
        }
        else
        {
            writer.WritePropertyName(prop.Name);
        }

        WriteCanonical(writer, prop.Value);
    }

    private static int CompareCanonicalPropertyNames(JsonProperty left, JsonProperty right)
    {
        ReadOnlySpan<byte> leftRaw = JsonMarshal.GetRawUtf8PropertyName(left);
        ReadOnlySpan<byte> rightRaw = JsonMarshal.GetRawUtf8PropertyName(right);
        if (leftRaw.IndexOf((byte)'\\') < 0
            && rightRaw.IndexOf((byte)'\\') < 0
            && !ContainsFourByteUtf8(leftRaw)
            && !ContainsFourByteUtf8(rightRaw))
        {
            return leftRaw.SequenceCompareTo(rightRaw);
        }

        return StringComparer.Ordinal.Compare(left.Name, right.Name);
    }

    private static bool ContainsFourByteUtf8(ReadOnlySpan<byte> utf8)
    {
        if (Ascii.IsValid(utf8))
        {
            return false;
        }

        for (int i = 0; i < utf8.Length; i++)
        {
            if (utf8[i] >= 0xF0)
            {
                return true;
            }
        }

        return false;
    }

    private sealed class CanonicalPropertyNameComparer : IComparer<JsonProperty>
    {
        public static readonly CanonicalPropertyNameComparer Instance = new();

        public int Compare(JsonProperty x, JsonProperty y) => CompareCanonicalPropertyNames(x, y);
    }
}
