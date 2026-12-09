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

        WriteCanonical(writer, element);
        writer.Flush();
        SHA256.HashData(buffer.WrittenSpan, hash);
        if (buffer.Capacity > 65_536)
        {
            bufferWriter = null;
            jsonWriter = null;
        }

        return Convert.ToHexStringLower(hash);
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

        return string.Equals(ComputeHex(element), expectedHex, StringComparison.Ordinal) ||
            string.Equals(ComputeRawUtf8Hex(JsonMarshal.GetRawUtf8Value(element)), expectedHex, StringComparison.Ordinal);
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
            return string.Equals(Convert.ToHexStringLower(hash), expectedHex, StringComparison.Ordinal);
        }

        byte[] rented = ArrayPool<byte>.Shared.Rent(maxBytes);
        try
        {
            int written = Encoding.UTF8.GetBytes(json.AsSpan(), rented);
            SHA256.HashData(rented.AsSpan(0, written), hash);
            return string.Equals(Convert.ToHexStringLower(hash), expectedHex, StringComparison.Ordinal);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(rented);
        }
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
                writer.WriteStringValue(element.GetString());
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
        var props = new List<JsonProperty>();
        foreach (var prop in element.EnumerateObject())
        {
            props.Add(prop);
        }

        props.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.Name, right.Name));
        for (int i = 0; i < props.Count; i++)
        {
            var prop = props[i];
            writer.WritePropertyName(prop.Name);
            WriteCanonical(writer, prop.Value);
        }

        writer.WriteEndObject();
    }
}
