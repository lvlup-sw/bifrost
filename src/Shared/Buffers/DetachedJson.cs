// =============================================================================
// <copyright file="DetachedJson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Text.Json;
using Bifrost.Conventions;

namespace Bifrost.Buffers;

/// <summary>
/// Canonical detached <see cref="JsonElement"/> parser (BFI022). Eliminates ad-hoc
/// <c>JsonDocument.Parse(...).RootElement.Clone()</c> double-allocation blocks and pins
/// a safe default <c>MaxDepth = 64</c> ceiling across all untrusted and storage reads.
/// <see cref="Utf8JsonReader"/> cannot reject duplicate properties, so options that disallow them
/// go to <see cref="JsonElement.Parse(string, JsonDocumentOptions)"/>, which also returns a detached element.
/// </summary>
[ResourcePrimitive]
internal static class DetachedJson
{
    private const int DefaultMaxDepth = 64;

    private static readonly System.Text.UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>Parses a detached <see cref="JsonElement"/> from UTF-16 JSON text.</summary>
    /// <param name="json">The JSON text.</param>
    /// <param name="options">Optional reader options; defaults <see cref="JsonDocumentOptions.MaxDepth"/> to 64 when 0.</param>
    /// <returns>A standalone <see cref="JsonElement"/> whose backing buffer is owned independently.</returns>
    /// <exception cref="JsonException">The text is not valid JSON.</exception>
    /// <exception cref="ArgumentException">The text is not valid UTF-16. A replacement character would change its content.</exception>
    public static JsonElement ParseElement(string json, JsonDocumentOptions options = default)
    {
        ArgumentNullException.ThrowIfNull(json);
        if (!options.AllowDuplicateProperties)
        {
            return JsonElement.Parse(json, options);
        }

        var readerOptions = ToReaderOptions(options);
        int maxUtf8 = StrictUtf8.GetMaxByteCount(json.Length);
        Span<byte> scratch = stackalloc byte[512];
        using var utf8 = ValueByteBuffer.Acquire(scratch, maxUtf8);
        int written = StrictUtf8.GetBytes(json.AsSpan(), utf8.RawSpan);
        var reader = new Utf8JsonReader(utf8.RawSpan.Slice(0, written), readerOptions);
        var element = JsonElement.ParseValue(ref reader);
        VerifyTrailingTokensConsumed(ref reader);
        return element;
    }

    /// <summary>Parses a detached <see cref="JsonElement"/> from UTF-8 JSON bytes.</summary>
    /// <param name="utf8Json">The UTF-8 JSON byte span.</param>
    /// <param name="options">Optional reader options; defaults <see cref="JsonDocumentOptions.MaxDepth"/> to 64 when 0.</param>
    /// <returns>A standalone <see cref="JsonElement"/> without an intermediate <see cref="JsonDocument"/> clone.</returns>
    public static JsonElement ParseElement(ReadOnlySpan<byte> utf8Json, JsonDocumentOptions options = default)
    {
        var clean = BoundedStreamReader.StripUtf8Bom(utf8Json);
        if (!options.AllowDuplicateProperties)
        {
            return JsonElement.Parse(clean, options);
        }

        var reader = new Utf8JsonReader(clean, ToReaderOptions(options));
        var element = JsonElement.ParseValue(ref reader);
        VerifyTrailingTokensConsumed(ref reader);
        return element;
    }

    /// <summary>Parses a detached <see cref="JsonElement"/> from UTF-8 JSON memory.</summary>
    /// <param name="utf8Json">The UTF-8 JSON byte memory.</param>
    /// <param name="options">Optional reader options; defaults <see cref="JsonDocumentOptions.MaxDepth"/> to 64 when 0.</param>
    /// <returns>A standalone <see cref="JsonElement"/> without an intermediate <see cref="JsonDocument"/> clone.</returns>
    public static JsonElement ParseElement(ReadOnlyMemory<byte> utf8Json, JsonDocumentOptions options = default) =>
        ParseElement(utf8Json.Span, options);

    /// <summary>Attempts to parse a detached <see cref="JsonElement"/> from UTF-8 JSON bytes.</summary>
    /// <param name="utf8Json">The UTF-8 JSON byte span.</param>
    /// <param name="element">Receives the parsed element on success.</param>
    /// <param name="options">Optional document options.</param>
    /// <returns><see langword="true"/> when <paramref name="utf8Json"/> is valid JSON; otherwise <see langword="false"/>.</returns>
    public static bool TryParseElement(ReadOnlySpan<byte> utf8Json, out JsonElement element, JsonDocumentOptions options = default)
    {
        if (utf8Json.IsEmpty)
        {
            element = default;
            return false;
        }

        try
        {
            element = ParseElement(utf8Json, options);
            return true;
        }
        catch (Exception error) when (error is JsonException or ArgumentException)
        {
            element = default;
            return false;
        }
    }

    /// <summary>Attempts to parse a detached <see cref="JsonElement"/> from UTF-16 JSON text.</summary>
    /// <param name="json">The JSON text.</param>
    /// <param name="element">Receives the parsed element on success.</param>
    /// <param name="options">Optional document options.</param>
    /// <returns><see langword="true"/> when <paramref name="json"/> is valid JSON; otherwise <see langword="false"/>.</returns>
    public static bool TryParseElement(string? json, out JsonElement element, JsonDocumentOptions options = default)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            element = default;
            return false;
        }

        try
        {
            element = ParseElement(json, options);
            return true;
        }
        catch (Exception error) when (error is JsonException or ArgumentException)
        {
            element = default;
            return false;
        }
    }

    private static JsonReaderOptions ToReaderOptions(JsonDocumentOptions options) =>
        new()
        {
            AllowTrailingCommas = options.AllowTrailingCommas,
            CommentHandling = options.CommentHandling,
            MaxDepth = options.MaxDepth > 0 ? options.MaxDepth : DefaultMaxDepth,
        };

    private static void VerifyTrailingTokensConsumed(ref Utf8JsonReader reader)
    {
        if (reader.Read())
        {
            throw new JsonException("Unexpected trailing JSON token after root value.");
        }
    }
}
