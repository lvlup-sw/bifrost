// =============================================================================
// <copyright file="ImmutableCacheBytes.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.ComponentModel;
using System.Text.Json;
using System.Text.Json.Serialization;

#if BIFROST_CACHING_FUSION
namespace Bifrost.Caching.Fusion;
#else
namespace Bifrost.Caching;
#endif

/// <summary>
/// Immutable, zero-clone byte payload envelope for <c>HybridCache</c> and FusionCache L1/L2 entries.
/// Decorated with <see cref="ImmutableObjectAttribute"/> so FusionCache (<c>SkipAutoCloneForImmutableObjects</c>)
/// and <c>DefaultHybridCache</c> return the shared L1 instance without defensive cloning, while
/// <c>BifrostBufferFusionCacheSerializer</c> writes raw bytes directly to <c>IBufferWriter&lt;byte&gt;</c>
/// with zero Base64 or JSON double-serialization.
/// </summary>
[ImmutableObject(true)]
[JsonConverter(typeof(ImmutableCacheBytesJsonConverter))]
#if BIFROST_CACHING_FUSION
public sealed class ImmutableCacheBytes
#else
internal sealed class ImmutableCacheBytes
#endif
{
    private readonly byte[] bytes;

    /// <summary>
    /// Initializes a new instance of the <see cref="ImmutableCacheBytes"/> class by copying
    /// <paramref name="bytes"/> into a private owned buffer.
    /// </summary>
    /// <param name="bytes">The source bytes to copy.</param>
    [JsonConstructor]
    public ImmutableCacheBytes(ReadOnlyMemory<byte> bytes)
    {
        this.bytes = bytes.IsEmpty ? Array.Empty<byte>() : bytes.Span.ToArray();
    }

    private ImmutableCacheBytes(byte[] ownedBytes)
    {
        this.bytes = ownedBytes;
    }

    /// <summary>Gets the shared empty instance.</summary>
    public static ImmutableCacheBytes Empty { get; } = new(Array.Empty<byte>());

    /// <summary>Gets a read-only view of the owned payload bytes.</summary>
    public ReadOnlyMemory<byte> Bytes => this.bytes;

    /// <summary>Gets the payload length in bytes.</summary>
    public int Length => this.bytes.Length;

    /// <summary>Gets a read-only span over the owned payload bytes.</summary>
    internal ReadOnlySpan<byte> Span => this.bytes;

    /// <summary>Creates an <see cref="ImmutableCacheBytes"/> by copying <paramref name="source"/>.</summary>
    /// <param name="source">The source byte span to copy.</param>
    /// <returns>An immutable byte envelope containing a copy of <paramref name="source"/>.</returns>
    public static ImmutableCacheBytes CopyFrom(ReadOnlySpan<byte> source) =>
        source.IsEmpty ? Empty : new ImmutableCacheBytes(source.ToArray());

    /// <summary>
    /// Wraps an already detached <paramref name="ownedBytes"/> array without copying.
    /// Callers must never mutate <paramref name="ownedBytes"/> after transferring ownership.
    /// </summary>
    /// <param name="ownedBytes">The freshly allocated or detached array to wrap.</param>
    /// <returns>An immutable byte envelope owning <paramref name="ownedBytes"/>.</returns>
    public static ImmutableCacheBytes FromDetached(byte[] ownedBytes)
    {
        ArgumentNullException.ThrowIfNull(ownedBytes);
        return ownedBytes.Length == 0 ? Empty : new ImmutableCacheBytes(ownedBytes);
    }

    private sealed class ImmutableCacheBytesJsonConverter : JsonConverter<ImmutableCacheBytes>
    {
        public override ImmutableCacheBytes? Read(
            ref Utf8JsonReader reader,
            Type typeToConvert,
            JsonSerializerOptions options)
        {
            if (reader.TokenType == JsonTokenType.Null)
            {
                return null;
            }

            if (reader.TokenType == JsonTokenType.String)
            {
                return FromDetached(reader.GetBytesFromBase64());
            }

            return ReadObjectPayload(ref reader);
        }

        public override void Write(
            Utf8JsonWriter writer,
            ImmutableCacheBytes value,
            JsonSerializerOptions options)
        {
            writer.WriteBase64StringValue(value.Span);
        }

        private static ImmutableCacheBytes ReadObjectPayload(ref Utf8JsonReader reader)
        {
            if (reader.TokenType != JsonTokenType.StartObject)
            {
                throw new JsonException($"Expected string or object for {nameof(ImmutableCacheBytes)}.");
            }

            byte[]? payload = null;
            while (reader.Read() && reader.TokenType != JsonTokenType.EndObject)
            {
                if (reader.TokenType != JsonTokenType.PropertyName)
                {
                    throw new JsonException("Expected property name.");
                }

                bool isBytes = reader.ValueTextEquals("Bytes"u8) || reader.ValueTextEquals("bytes"u8);
                if (!reader.Read())
                {
                    throw new JsonException("Unexpected end of JSON.");
                }

                if (isBytes && reader.TokenType == JsonTokenType.String)
                {
                    payload = reader.GetBytesFromBase64();
                    continue;
                }

                reader.Skip();
            }

            return payload is null ? Empty : FromDetached(payload);
        }
    }
}
