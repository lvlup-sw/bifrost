// =============================================================================
// <copyright file="CanonicalJson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Unicode;

namespace Bifrost.Buffers;

/// <summary>
/// Writes JSON with ordinal property order using the caller's encoder. Activation settings require
/// distinct names. Stored payloads preserve the established digest semantics for repeated names.
/// </summary>
internal static class CanonicalJson
{
    /// <summary>Reads an ordinal list of string properties, preserving duplicate keys for the caller.</summary>
    internal static List<KeyValuePair<string, string>> ReadStringProperties(JsonElement element, string nullMessage)
    {
        var properties = new List<KeyValuePair<string, string>>();
        foreach (var property in element.EnumerateObject())
        {
            string value = ReadStringValue(property.Value, nullMessage);
            string name = DecodePropertyName(property);
            properties.Add(new(name, value));
        }

        properties.Sort(static (a, b) => string.CompareOrdinal(a.Key, b.Key));
        return properties;
    }

    internal static void WriteTo(Utf8JsonWriter writer, JsonElement element, bool rejectDuplicateNames = false, bool relaxedEscaping = false)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                WriteCanonicalObject(writer, element, rejectDuplicateNames, relaxedEscaping);
                break;
            case JsonValueKind.Array:
                writer.WriteStartArray();
                foreach (var item in element.EnumerateArray())
                {
                    WriteTo(writer, item, rejectDuplicateNames, relaxedEscaping);
                }

                writer.WriteEndArray();
                break;
            case JsonValueKind.String:
                WriteCanonicalString(writer, JsonMarshal.GetRawUtf8Value(element), relaxedEscaping);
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

    private static void WriteCanonicalObject(Utf8JsonWriter writer, JsonElement element, bool rejectDuplicateNames, bool relaxedEscaping)
    {
        writer.WriteStartObject();
        using var enumerator = element.EnumerateObject();
        if (!enumerator.MoveNext())
        {
            writer.WriteEndObject();
            return;
        }

        JsonProperty first = enumerator.Current;
        if (!enumerator.MoveNext())
        {
            WriteCanonicalProperty(writer, first, rejectDuplicateNames, relaxedEscaping);
            writer.WriteEndObject();
            return;
        }

        JsonProperty second = enumerator.Current;
        if (!enumerator.MoveNext())
        {
            int order = CompareCanonicalPropertyNames(first, second);
            RejectDuplicateName(rejectDuplicateNames, order);
            if (order <= 0)
            {
                WriteCanonicalProperty(writer, first, rejectDuplicateNames, relaxedEscaping);
                WriteCanonicalProperty(writer, second, rejectDuplicateNames, relaxedEscaping);
            }
            else
            {
                WriteCanonicalProperty(writer, second, rejectDuplicateNames, relaxedEscaping);
                WriteCanonicalProperty(writer, first, rejectDuplicateNames, relaxedEscaping);
            }

            writer.WriteEndObject();
            return;
        }

        using var properties = PooledArrayLease<JsonProperty>.Rent(element.GetPropertyCount());
        var values = properties.Span;
        values[0] = first;
        values[1] = second;
        values[2] = enumerator.Current;
        int count = 3;
        while (enumerator.MoveNext())
        {
            values[count++] = enumerator.Current;
        }

        SortProperties(values);
        for (int index = 0; index < count; index++)
        {
            if (rejectDuplicateNames && index != 0)
            {
                RejectDuplicateName(true, CompareCanonicalPropertyNames(values[index - 1], values[index]));
            }

            WriteCanonicalProperty(writer, values[index], rejectDuplicateNames, relaxedEscaping);
        }

        writer.WriteEndObject();
    }

    private static void RejectDuplicateName(bool reject, int order)
    {
        if (reject && order == 0)
        {
            throw new ArgumentException("Effective activation settings cannot contain duplicate names.");
        }
    }

    private static void SortProperties(Span<JsonProperty> values)
    {
        if (values.Length > 16)
        {
            values.Sort(CanonicalPropertyNameComparer.Instance);
            return;
        }

        for (int index = 1; index < values.Length; index++)
        {
            JsonProperty current = values[index];
            int j = index - 1;
            while (j >= 0 && CompareCanonicalPropertyNames(values[j], current) > 0)
            {
                values[j + 1] = values[j];
                j--;
            }

            values[j + 1] = current;
        }
    }

    private static void WriteCanonicalString(Utf8JsonWriter writer, ReadOnlySpan<byte> rawString, bool relaxedEscaping)
    {
        if (rawString.Length >= 2 && rawString.IndexOf((byte)'\\') < 0)
        {
            if (relaxedEscaping)
            {
                writer.WriteRawValue(rawString, skipInputValidation: true);
                return;
            }

            writer.WriteStringValue(rawString[1..^1]);
            return;
        }

        if (relaxedEscaping && IsCanonicalRelaxedEscapedString(rawString))
        {
            writer.WriteRawValue(rawString, skipInputValidation: true);
            return;
        }

        using var buffer = PooledArrayLease<byte>.Rent(Math.Max(1, rawString.Length));
        int written = UnescapeQuotedUtf8(rawString, buffer.Span);
        writer.WriteStringValue(buffer.Span[..written]);
    }

    private static bool IsCanonicalRelaxedEscapedString(ReadOnlySpan<byte> rawString)
    {
        if (rawString.Length < 2 || rawString[0] != (byte)'"' || rawString[^1] != (byte)'"')
        {
            return false;
        }

        ReadOnlySpan<byte> inner = rawString[1..^1];
        int i = inner.IndexOf((byte)'\\');
        while (i >= 0)
        {
            if (i + 1 >= inner.Length)
            {
                return false;
            }

            byte esc = inner[i + 1];
            if (esc is not ((byte)'"' or (byte)'\\' or (byte)'b' or (byte)'f' or (byte)'n' or (byte)'r' or (byte)'t'))
            {
                return false;
            }

            int nextStart = i + 2;
            if (nextStart >= inner.Length)
            {
                break;
            }

            int rel = inner[nextStart..].IndexOf((byte)'\\');
            i = rel < 0 ? -1 : nextStart + rel;
        }

        return true;
    }

    private static void WriteCanonicalProperty(Utf8JsonWriter writer, JsonProperty prop, bool rejectDuplicateNames, bool relaxedEscaping)
    {
        ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(prop);
        if (rawName.IndexOf((byte)'\\') < 0 && Utf8.IsValid(rawName))
        {
            writer.WritePropertyName(rawName);
        }
        else
        {
            using var buffer = PooledArrayLease<byte>.Rent(Math.Max(1, rawName.Length));
            int written = UnescapePropertyNameUtf8(rawName, buffer.Span);
            writer.WritePropertyName(buffer.Span[..written]);
        }

        WriteTo(writer, prop.Value, rejectDuplicateNames, relaxedEscaping);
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

        using var leftChars = PooledArrayLease<char>.Rent(Math.Max(1, leftRaw.Length));
        using var rightChars = PooledArrayLease<char>.Rent(Math.Max(1, rightRaw.Length));
        int leftLen = UnescapePropertyNameUtf16(leftRaw, leftChars.Span);
        int rightLen = UnescapePropertyNameUtf16(rightRaw, rightChars.Span);
        return leftChars.Span[..leftLen].SequenceCompareTo(rightChars.Span[..rightLen]);
    }

    private static string ReadStringValue(JsonElement value, string nullMessage)
    {
        if (value.ValueKind == JsonValueKind.Null)
        {
            throw new FormatException(nullMessage);
        }

        if (value.ValueKind != JsonValueKind.String)
        {
            throw new InvalidOperationException("The requested operation requires an element of type 'String'.");
        }

        ReadOnlySpan<byte> raw = JsonMarshal.GetRawUtf8Value(value);
        if (raw.Length >= 2 && raw.IndexOf((byte)'\\') < 0)
        {
            return Encoding.UTF8.GetString(raw[1..^1]);
        }

        using var buffer = PooledArrayLease<byte>.Rent(Math.Max(1, raw.Length));
        int written = UnescapeQuotedUtf8(raw, buffer.Span);
        return Encoding.UTF8.GetString(buffer.Span[..written]);
    }

    private static string DecodePropertyName(JsonProperty property)
    {
        ReadOnlySpan<byte> rawName = JsonMarshal.GetRawUtf8PropertyName(property);
        if (rawName.IndexOf((byte)'\\') < 0)
        {
            return Encoding.UTF8.GetString(rawName);
        }

        using var buffer = PooledArrayLease<byte>.Rent(Math.Max(1, rawName.Length));
        int written = UnescapePropertyNameUtf8(rawName, buffer.Span);
        return Encoding.UTF8.GetString(buffer.Span[..written]);
    }

    private static int UnescapeQuotedUtf8(ReadOnlySpan<byte> rawQuoted, Span<byte> destination)
    {
        var reader = new Utf8JsonReader(rawQuoted);
        return reader.Read() ? reader.CopyString(destination) : 0;
    }

    private static int UnescapePropertyNameUtf8(ReadOnlySpan<byte> rawUnquoted, Span<byte> destination)
    {
        using var quoted = PooledArrayLease<byte>.Rent(rawUnquoted.Length + 2);
        var span = quoted.Span;
        span[0] = (byte)'"';
        rawUnquoted.CopyTo(span[1..]);
        span[rawUnquoted.Length + 1] = (byte)'"';
        var reader = new Utf8JsonReader(span);
        return reader.Read() ? reader.CopyString(destination) : 0;
    }

    private static int UnescapePropertyNameUtf16(ReadOnlySpan<byte> rawUnquoted, Span<char> destination)
    {
        using var quoted = PooledArrayLease<byte>.Rent(rawUnquoted.Length + 2);
        var span = quoted.Span;
        span[0] = (byte)'"';
        rawUnquoted.CopyTo(span[1..]);
        span[rawUnquoted.Length + 1] = (byte)'"';
        var reader = new Utf8JsonReader(span);
        return reader.Read() ? reader.CopyString(destination) : 0;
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
