// =============================================================================
// <copyright file="BoundedStreamReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Buffers;

/// <summary>
/// Canonical bounded <see cref="Stream"/> reader enforcing a strict <c>maxBytes</c> ceiling prior to
/// buffer growth (BFI012, BFI021). Prevents unbounded <c>Length * 2</c> OOM and integer-overflow loops.
/// </summary>
[ResourcePrimitive]
internal static class BoundedStreamReader
{
    private const int DefaultChunkSize = 8192;

    /// <summary>Strips a leading UTF-8 byte-order mark (<c>0xEF 0xBB 0xBF</c>) when present.</summary>
    /// <param name="payload">The UTF-8 byte span.</param>
    /// <returns>The span without a leading UTF-8 BOM.</returns>
    public static ReadOnlySpan<byte> StripUtf8Bom(ReadOnlySpan<byte> payload) =>
        payload is [0xEF, 0xBB, 0xBF, .. var rest] ? rest : payload;

    /// <summary>Strips a leading UTF-8 byte-order mark (<c>0xEF 0xBB 0xBF</c>) from a <see cref="ReadOnlyMemory{T}"/>.</summary>
    /// <param name="payload">The UTF-8 byte memory.</param>
    /// <returns>The memory slice without a leading UTF-8 BOM.</returns>
    public static ReadOnlyMemory<byte> StripUtf8Bom(ReadOnlyMemory<byte> payload) =>
        payload.Span is [0xEF, 0xBB, 0xBF, ..] ? payload.Slice(3) : payload;

    /// <summary>Reads an entire <paramref name="stream"/> into a pooled writer up to <paramref name="maxBytes"/>.</summary>
    /// <param name="stream">The source stream.</param>
    /// <param name="maxBytes">The maximum permitted byte count.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <param name="initialCapacity">The initial rental size hint.</param>
    /// <returns>A scoped <see cref="PooledByteBufferWriter"/> holding the payload.</returns>
    public static async ValueTask<PooledByteBufferWriter> ReadToPooledWriterAsync(
        Stream stream,
        int maxBytes,
        CancellationToken cancellationToken = default,
        int initialCapacity = DefaultChunkSize)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);

        var writer = new PooledByteBufferWriter(Math.Min(initialCapacity, maxBytes), maxBytes);
        try
        {
            await CopyBoundedAsync(stream, writer, maxBytes, cancellationToken);
            return writer;
        }
        catch
        {
            writer.Dispose();
            throw;
        }
    }

    /// <summary>Reads an entire <paramref name="stream"/> into a fresh byte array up to <paramref name="maxBytes"/>.</summary>
    /// <param name="stream">The source stream.</param>
    /// <param name="maxBytes">The maximum permitted byte count.</param>
    /// <param name="stripUtf8Bom">Whether to strip a leading UTF-8 BOM.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The exact byte array read from the stream.</returns>
    public static async ValueTask<byte[]> ReadToByteArrayAsync(
        Stream stream,
        int maxBytes,
        bool stripUtf8Bom = false,
        CancellationToken cancellationToken = default)
    {
        using var writer = await ReadToPooledWriterAsync(stream, maxBytes, cancellationToken);
        var span = stripUtf8Bom ? StripUtf8Bom(writer.WrittenSpan) : writer.WrittenSpan;
        return span.ToArray();
    }

    private static async ValueTask CopyBoundedAsync(
        Stream stream,
        PooledByteBufferWriter writer,
        int maxBytes,
        CancellationToken cancellationToken)
    {
        int chunkHint = Math.Min(DefaultChunkSize, maxBytes);
        while (true)
        {
            var destination = writer.GetMemory(chunkHint);
            int bytesRead = await stream.ReadAsync(destination, cancellationToken);
            if (bytesRead == 0)
            {
                return;
            }

            if (bytesRead > maxBytes - writer.WrittenCount)
            {
                throw new InvalidDataException($"Stream payload exceeds the {maxBytes}-byte limit.");
            }

            writer.Advance(bytesRead);
        }
    }
}
