// =============================================================================
// <copyright file="Rfc6901JsonPointer.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Globalization;
using System.Text.Json;
using Bifrost.Buffers;

namespace Bifrost.Server;

/// <summary>
/// Evaluates compiler-emitted <c>B3-lite</c> RFC 6901 JSON Pointers over <see cref="JsonElement"/> payloads
/// without invoking remote handler bindings.
/// </summary>
public static class Rfc6901JsonPointer
{
    /// <summary>
    /// Evaluates <paramref name="pointer"/> against <paramref name="root"/> according to RFC 6901.
    /// </summary>
    /// <param name="root">The JSON document root element.</param>
    /// <param name="pointer">An RFC 6901 JSON Pointer (empty string for root, or starting with <c>/</c>).</param>
    /// <param name="resolved">The resolved element when found.</param>
    /// <returns><see langword="true"/> if every segment resolved; otherwise <see langword="false"/>.</returns>
    public static bool TryEvaluate(JsonElement root, string pointer, out JsonElement resolved)
    {
        ArgumentNullException.ThrowIfNull(pointer);
        if (pointer.Length == 0)
        {
            resolved = root;
            return root.ValueKind != JsonValueKind.Undefined;
        }

        if (pointer[0] != '/')
        {
            throw new FormatException($"RFC 6901 JSON Pointer '{pointer}' must be empty or begin with '/'.");
        }

        JsonElement current = root;
        int index = 1;
        Span<char> scratch = stackalloc char[128];
        while (index <= pointer.Length)
        {
            int nextSlash = pointer.IndexOf('/', index);
            ReadOnlySpan<char> raw = nextSlash < 0 ? pointer.AsSpan(index) : pointer.AsSpan(index, nextSlash - index);
            if (!TryResolveSegment(current, raw, scratch, out current))
            {
                resolved = default;
                return false;
            }

            if (nextSlash < 0)
            {
                break;
            }

            index = nextSlash + 1;
        }

        resolved = current;
        return current.ValueKind != JsonValueKind.Undefined;
    }

    private static bool TryResolveSegment(JsonElement current, ReadOnlySpan<char> raw, Span<char> scratch, out JsonElement next)
    {
        if (!raw.Contains('~'))
        {
            return TryResolveToken(current, raw, out next);
        }

        using var rental = raw.Length > scratch.Length ? PooledArrayLease<char>.Rent(raw.Length) : default;
        var token = UnescapeTokenToSpan(raw, raw.Length > scratch.Length ? rental.Span : scratch);
        return TryResolveToken(current, token, out next);
    }

    private static bool TryResolveToken(JsonElement current, ReadOnlySpan<char> token, out JsonElement next)
    {
        if (current.ValueKind == JsonValueKind.Object)
        {
            return current.TryGetProperty(token, out next);
        }

        if (current.ValueKind != JsonValueKind.Array ||
            (token.Length > 1 && token[0] == '0') ||
            !int.TryParse(token, NumberStyles.None, CultureInfo.InvariantCulture, out int index) ||
            (uint)index >= (uint)current.GetArrayLength())
        {
            next = default;
            return false;
        }

        next = current[index];
        return true;
    }

    /// <summary>
    /// Attempts to extract a non-empty scalar key string (string, integer, or boolean) from <paramref name="root"/>
    /// at <paramref name="pointer"/>.
    /// </summary>
    /// <param name="root">The JSON root payload.</param>
    /// <param name="pointer">The RFC 6901 JSON Pointer.</param>
    /// <param name="key">The extracted non-empty key string when found.</param>
    /// <returns><see langword="true"/> when a non-null, non-whitespace scalar value was extracted.</returns>
    public static bool TryExtractScalarKey(JsonElement root, string pointer, out string? key)
    {
        if (!TryEvaluate(root, pointer, out var value))
        {
            key = null;
            return false;
        }

        string? text = value.ValueKind switch
        {
            JsonValueKind.String => value.GetString(),
            JsonValueKind.Number => value.GetRawText(),
            JsonValueKind.True => "true",
            JsonValueKind.False => "false",
            _ => null,
        };
        if (string.IsNullOrWhiteSpace(text))
        {
            key = null;
            return false;
        }

        key = text;
        return true;
    }

    internal static void ValidateSyntax(string pointer)
    {
        ArgumentNullException.ThrowIfNull(pointer);
        if (pointer.Length == 0)
        {
            return;
        }

        if (pointer[0] != '/')
        {
            throw new FormatException($"RFC 6901 JSON Pointer '{pointer}' must be empty or begin with '/'.");
        }

        for (int i = 1; i < pointer.Length; i++)
        {
            if (pointer[i] != '~')
            {
                continue;
            }

            if (i + 1 >= pointer.Length)
            {
                throw new FormatException("Trailing '~' in RFC 6901 JSON Pointer segment.");
            }

            char next = pointer[++i];
            if (next is not ('0' or '1'))
            {
                throw new FormatException($"Invalid escape '~{next}' in RFC 6901 JSON Pointer segment.");
            }
        }
    }

    private static ReadOnlySpan<char> UnescapeTokenToSpan(ReadOnlySpan<char> raw, Span<char> buffer)
    {
        int written = 0;
        for (int i = 0; i < raw.Length; i++)
        {
            char c = raw[i];
            if (c == '~')
            {
                if (i + 1 >= raw.Length)
                {
                    throw new FormatException("Trailing '~' in RFC 6901 JSON Pointer segment.");
                }

                char next = raw[++i];
                buffer[written++] = next switch
                {
                    '0' => '~',
                    '1' => '/',
                    _ => throw new FormatException($"Invalid escape '~{next}' in RFC 6901 JSON Pointer segment."),
                };
            }
            else
            {
                buffer[written++] = c;
            }
        }

        return buffer[..written];
    }
}
