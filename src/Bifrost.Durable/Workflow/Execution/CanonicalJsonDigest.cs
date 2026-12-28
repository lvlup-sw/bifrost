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
            CanonicalJson.WriteTo(writer, element);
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

    internal static string ComputeRawUtf8Hex(ReadOnlySpan<byte> rawUtf8) => Utf8Sha256.HexLower(rawUtf8);

    internal static bool MatchesHex(JsonElement element, string expectedHex)
    {
        if (expectedHex.Length != 64)
        {
            return false;
        }

        ReadOnlySpan<byte> rawUtf8 = JsonMarshal.GetRawUtf8Value(element);
        bool escaped = rawUtf8.Contains((byte)'\\');
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        if (!escaped)
        {
            SHA256.HashData(rawUtf8, hash);
            if (HashEqualsLowerHex(hash, expectedHex))
            {
                return true;
            }
        }

        ComputeHash(element, hash);
        if (HashEqualsLowerHex(hash, expectedHex))
        {
            return true;
        }

        if (!escaped)
        {
            return false;
        }

        SHA256.HashData(rawUtf8, hash);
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
