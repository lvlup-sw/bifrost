// =============================================================================
// <copyright file="CanonicalJsonDigest.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Bifrost.Buffers;

namespace Bifrost.Durable.Workflow;

/// <summary>
/// Computes and verifies a deterministic SHA-256 digest over a <see cref="JsonElement"/> value that stays invariant
/// across PostgreSQL <c>jsonb</c> object-key reordering and whitespace normalization.
/// </summary>
internal static class CanonicalJsonDigest
{
    internal static string ComputeHex(JsonElement element)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        ComputeHash(element, hash);
        return Convert.ToHexStringLower(hash);
    }

    /// <summary>Returns the canonical text whose UTF-8 SHA-256 is <see cref="ComputeHex"/> of the same element.</summary>
    internal static string ComputeCanonicalText(JsonElement element)
    {
        if (element.ValueKind is JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False or JsonValueKind.Null)
        {
            return Encoding.UTF8.GetString(JsonMarshal.GetRawUtf8Value(element));
        }

        using var json = PooledJsonWriterScope.RentRelaxed();
        WriteCanonical(json.Writer, element);
        return Encoding.UTF8.GetString(json.WrittenSpan);
    }

    private static void WriteCanonical(Utf8JsonWriter writer, JsonElement element)
    {
        try
        {
            CanonicalJson.WriteTo(writer, element, relaxedEscaping: true);
            writer.Flush();
        }
        catch (InvalidOperationException error)
        {
            throw new ArgumentException("JSON string contains an unpaired UTF-16 surrogate.", nameof(element), error);
        }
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
                return JsonbPreservesObject(element);
            case JsonValueKind.Array:
                return JsonbPreservesArray(element);
            case JsonValueKind.String:
                return !ContainsJsonNullEscapeUtf8(JsonMarshal.GetRawUtf8Value(element), stripQuotes: true);
            case JsonValueKind.Number:
                ReadOnlySpan<byte> raw = JsonMarshal.GetRawUtf8Value(element);
                return raw.IndexOfAny((byte)'e', (byte)'E') < 0 && !(raw.Length > 1 && raw[0] == (byte)'-' && raw[1..].IndexOfAnyExcept((byte)'0', (byte)'.') < 0);
            default:
                return true;
        }
    }

    private static bool JsonbPreservesObject(JsonElement element)
    {
        foreach (var prop in element.EnumerateObject())
        {
            ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(prop);
            if (ContainsJsonNullEscapeUtf8(rawName, stripQuotes: false) || !JsonbPreservesValue(prop.Value))
            {
                return false;
            }
        }

        return true;
    }

    private static bool JsonbPreservesArray(JsonElement element)
    {
        foreach (var item in element.EnumerateArray())
        {
            if (!JsonbPreservesValue(item))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Scans raw JSON UTF-8 string bytes with zero managed allocations to detect escaped NUL (<c>\u0000</c>)
    /// while validating paired UTF-16 surrogate escapes (<c>\uD800..\uDFFF</c>) identically to <c>Utf8JsonReader</c>.
    /// </summary>
    internal static bool ContainsJsonNullEscapeUtf8(ReadOnlySpan<byte> raw, bool stripQuotes)
    {
        ReadOnlySpan<byte> span = stripQuotes && raw.Length >= 2 && raw[0] == (byte)'"' && raw[^1] == (byte)'"'
            ? raw.Slice(1, raw.Length - 2)
            : raw;
        int idx = span.IndexOf((byte)'\\');
        if (idx < 0)
        {
            return false;
        }

        bool hasNull = false;
        while (idx >= 0 && idx < span.Length)
        {
            if (idx + 1 >= span.Length)
            {
                break;
            }

            byte esc = span[idx + 1];
            if (esc != (byte)'u')
            {
                idx = FindNextBackslash(span, idx + 2);
                continue;
            }

            int codeUnit = ParseHex4(span, idx + 2);
            if (codeUnit == 0)
            {
                hasNull = true;
                idx = FindNextBackslash(span, idx + 6);
                continue;
            }

            idx = ValidateSurrogateEscape(span, idx, codeUnit);
        }

        return hasNull;
    }

    private static int FindNextBackslash(ReadOnlySpan<byte> span, int start)
    {
        if (start >= span.Length)
        {
            return -1;
        }

        int rel = span[start..].IndexOf((byte)'\\');
        return rel < 0 ? -1 : start + rel;
    }

    private static int ValidateSurrogateEscape(ReadOnlySpan<byte> span, int idx, int codeUnit)
    {
        if (codeUnit is >= 0xDC00 and <= 0xDFFF)
        {
            throw new InvalidOperationException("Unpaired low UTF-16 surrogate in JSON string.");
        }

        if (codeUnit is < 0xD800 or > 0xDBFF)
        {
            return FindNextBackslash(span, idx + 6);
        }

        int next = idx + 6;
        if (next + 6 > span.Length || span[next] != (byte)'\\' || span[next + 1] != (byte)'u')
        {
            throw new InvalidOperationException("Unpaired high UTF-16 surrogate in JSON string.");
        }

        int low = ParseHex4(span, next + 2);
        if (low is < 0xDC00 or > 0xDFFF)
        {
            throw new InvalidOperationException("Unpaired high UTF-16 surrogate in JSON string.");
        }

        return FindNextBackslash(span, next + 6);
    }

    private static int ParseHex4(ReadOnlySpan<byte> span, int offset)
    {
        if (offset + 4 > span.Length)
        {
            throw new InvalidOperationException("Truncated JSON unicode escape.");
        }

        int value = 0;
        for (int i = 0; i < 4; i++)
        {
            int digit = HexValue(span[offset + i]);
            if (digit < 0)
            {
                throw new InvalidOperationException("Invalid hex digit in JSON unicode escape.");
            }

            value = (value << 4) | digit;
        }

        return value;
    }

    private static int HexValue(byte b) => b switch
    {
        >= (byte)'0' and <= (byte)'9' => b - (byte)'0',
        >= (byte)'a' and <= (byte)'f' => b - (byte)'a' + 10,
        >= (byte)'A' and <= (byte)'F' => b - (byte)'A' + 10,
        _ => -1,
    };

    internal static string ComputeRawUtf8Hex(ReadOnlySpan<byte> rawUtf8) => Utf8Sha256.HexLower(rawUtf8);

    internal static bool MatchesHex(JsonElement element, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(element);
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        SHA256.HashData(rawUtf8, hash);
        if (HashEqualsLowerHex(hash, expectedHex))
        {
            return true;
        }

        ComputeHash(element, hash);
        return HashEqualsLowerHex(hash, expectedHex);
    }

    internal static bool MatchesTextHex(string json, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        Utf8Sha256.WriteDigest(json, hash);
        return HashEqualsLowerHex(hash, expectedHex);
    }

    internal static void ComputeHash(JsonElement element, Span<byte> destination)
    {
        if (element.ValueKind is JsonValueKind.Number or JsonValueKind.True or JsonValueKind.False or JsonValueKind.Null)
        {
            SHA256.HashData(JsonMarshal.GetRawUtf8Value(element), destination);
            return;
        }

        using var json = PooledJsonWriterScope.RentRelaxed();
        WriteCanonical(json.Writer, element);
        SHA256.HashData(json.WrittenSpan, destination);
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
}
