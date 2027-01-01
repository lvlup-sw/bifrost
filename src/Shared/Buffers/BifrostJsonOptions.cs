// =============================================================================
// <copyright file="BifrostJsonOptions.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Text.Encodings.Web;
using System.Text.Json;

#if BIFROST_WIRE_CONTRACTS
namespace Bifrost.Contracts.Buffers;
#else
namespace Bifrost.Buffers;
#endif

/// <summary>
/// Canonical owner for internal, wire, and benchmark <see cref="JsonSerializerOptions"/> instances (BFI022, #770 PR 2.1).
/// Every options instance configured here pins <see cref="JavaScriptEncoder.UnsafeRelaxedJsonEscaping"/> so UTF-8
/// payloads (including base64 <c>+</c>, <c>/</c>, and non-ASCII text) serialize without unnecessary <c>\uXXXX</c> escaping.
/// </summary>
internal static class BifrostJsonOptions
{
    /// <summary>Gets the canonical relaxed encoder shared across all Bifrost JSON serialization paths.</summary>
    public static JavaScriptEncoder RelaxedEncoder => JavaScriptEncoder.UnsafeRelaxedJsonEscaping;

    /// <summary>Gets a shared compact <see cref="JsonSerializerDefaults.Web"/> instance with relaxed JSON escaping.</summary>
    public static JsonSerializerOptions WebRelaxed { get; } = Create(JsonSerializerDefaults.Web);

    /// <summary>Creates a new <see cref="JsonSerializerOptions"/> with <see cref="RelaxedEncoder"/>.</summary>
    /// <param name="configure">Optional further configuration callback.</param>
    /// <returns>The configured serializer options.</returns>
    public static JsonSerializerOptions Create(Action<JsonSerializerOptions>? configure = null)
    {
        var options = new JsonSerializerOptions
        {
            Encoder = RelaxedEncoder,
        };
        configure?.Invoke(options);
        options.Encoder ??= RelaxedEncoder;
        return options;
    }

    /// <summary>Creates a new <see cref="JsonSerializerOptions"/> from <paramref name="defaults"/> with <see cref="RelaxedEncoder"/>.</summary>
    /// <param name="defaults">The serializer defaults.</param>
    /// <param name="configure">Optional further configuration callback.</param>
    /// <returns>The configured serializer options.</returns>
    public static JsonSerializerOptions Create(JsonSerializerDefaults defaults, Action<JsonSerializerOptions>? configure = null)
    {
        var options = new JsonSerializerOptions(defaults)
        {
            Encoder = RelaxedEncoder,
        };
        configure?.Invoke(options);
        options.Encoder ??= RelaxedEncoder;
        return options;
    }

    /// <summary>Clones <paramref name="source"/> and applies <see cref="RelaxedEncoder"/>.</summary>
    /// <param name="source">The source options to clone.</param>
    /// <param name="configure">Optional further configuration callback.</param>
    /// <returns>The cloned serializer options with relaxed escaping.</returns>
    public static JsonSerializerOptions WithRelaxedEscaping(JsonSerializerOptions source, Action<JsonSerializerOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(source);
        var options = new JsonSerializerOptions(source)
        {
            Encoder = RelaxedEncoder,
        };
        configure?.Invoke(options);
        options.Encoder ??= RelaxedEncoder;
        return options;
    }

    /// <summary>
    /// Returns <paramref name="source"/> with <see cref="RelaxedEncoder"/> applied whenever no explicit encoder was configured,
    /// preserving all resolvers, converters, and policies.
    /// </summary>
    /// <param name="source">The source serializer options.</param>
    /// <returns>The options instance guaranteed to avoid unnecessary <c>\uXXXX</c> escaping when no custom encoder is set.</returns>
    public static JsonSerializerOptions EnsureRelaxedEscaping(JsonSerializerOptions source)
    {
        ArgumentNullException.ThrowIfNull(source);
        if (source.Encoder is not null)
        {
            return source;
        }

        if (!source.IsReadOnly)
        {
            source.Encoder = RelaxedEncoder;
            return source;
        }

        var cloned = new JsonSerializerOptions(source)
        {
            Encoder = RelaxedEncoder,
        };
        if (cloned.TypeInfoResolver is not null)
        {
            cloned.MakeReadOnly();
        }

        return cloned;
    }
}
