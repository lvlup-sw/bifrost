// =============================================================================
// <copyright file="BoundedStreamReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.IO;
using System.Net.Http;
using System.Net.Http.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Concurrency;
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

    /// <summary>Maximum size of one JSON message outside the smaller receipt and manifest protocols.</summary>
    public const int DefaultMaxBytes = 16 * 1024 * 1024;

    /// <summary>
    /// Reads a finite reply within both the client and protocol limits. With ResponseHeadersRead the client
    /// stops its timer at the headers, so the same deadline must cover buffering a slow or chunked body.
    /// </summary>
    public static async Task<HttpResponseMessage> SendBufferedAsync(
        HttpClient client,
        HttpRequestMessage request,
        CancellationToken cancellationToken)
    {
        using var deadline = DeadlineScope.Start(cancellationToken, client.Timeout);
        try
        {
            using var pending = ResourceAcquisition.Own(
                await client.SendAsync(request, HttpCompletionOption.ResponseHeadersRead, deadline.Token));
            int limit = (int)Math.Min(DefaultMaxBytes, client.MaxResponseContentBufferSize);
            await BufferContentAsync(pending.Value.Content, limit, deadline.Token);
            return pending.Transfer();
        }
        catch (OperationCanceledException error)
        {
            if (deadline.Translate(error) is TimeoutException timeout)
            {
                throw new TaskCanceledException(timeout.Message, timeout, error.CancellationToken);
            }

            cancellationToken.ThrowIfCancellationRequested();
            throw;
        }
    }

    /// <summary>Validates and buffers a finite response before a content deserializer opens the body.</summary>
    public static async Task BufferContentAsync(HttpContent content, int maxBytes, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(content);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        if (content.Headers.ContentLength > maxBytes)
        {
            throw new HttpRequestException($"Response content exceeds the {maxBytes}-byte limit.");
        }

        await content.LoadIntoBufferAsync(maxBytes, cancellationToken);
    }

    /// <summary>Buffers a finite response within the operation's limit, including chunked responses.</summary>
    public static async Task<byte[]> ReadContentAsync(HttpContent content, int maxBytes, CancellationToken cancellationToken)
    {
        await BufferContentAsync(content, maxBytes, cancellationToken);
        return await content.ReadAsByteArrayAsync(cancellationToken);
    }

    /// <summary>
    /// Buffers a finite response within the limit and reads it as one JSON value. A response over the limit throws an
    /// <see cref="HttpRequestException"/> without a status code, before the deserializer sees any of the body.
    /// </summary>
    public static async Task<T?> ReadJsonAsync<T>(
        HttpContent content, JsonTypeInfo<T> typeInfo, int maxBytes, CancellationToken cancellationToken)
    {
        await BufferContentAsync(content, maxBytes, cancellationToken);
        return await content.ReadFromJsonAsync(typeInfo, cancellationToken);
    }

    /// <summary>Opens a bounded response for a deserializer that consumes streams.</summary>
    public static async ValueTask<Stream> OpenContentAsync(HttpContent content, CancellationToken cancellationToken, int maxBytes = DefaultMaxBytes)
    {
        await BufferContentAsync(content, maxBytes, cancellationToken);
        return await content.ReadAsStreamAsync(cancellationToken);
    }

    /// <summary>Opens a streaming response with a bound on each record. Completing the pipe releases the stream.</summary>
    public static async ValueTask<NdjsonPipeReader> OpenLinesAsync(HttpContent content, int maxLineBytes, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLineBytes);
        return new NdjsonPipeReader(await content.ReadAsStreamAsync(cancellationToken), maxLineBytes);
    }

    /// <summary>Opens a handler response whose lifetime is owned by the enclosing HTTP response.</summary>
    public static async ValueTask<BoundedNdjsonFrameReader> OpenFramesAsync(
        HttpContent content,
        int maxFrameBytes,
        CancellationToken cancellationToken,
        bool requireTrailingNewline = false,
        long maxTotalBytes = long.MaxValue)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFrameBytes);
        var stream = await content.ReadAsStreamAsync(cancellationToken);
        return new BoundedNdjsonFrameReader(stream, maxFrameBytes, maxTotalBytes, requireTrailingNewline);
    }

    /// <summary>Reads a response body into one pooled buffer. The response owns its underlying stream.</summary>
    public static async ValueTask<PooledByteBufferWriter> ReadToPooledWriterAsync(
        HttpContent content,
        int maxBytes,
        CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        if (content.Headers.ContentLength > maxBytes)
        {
            throw new InvalidDataException($"Stream payload exceeds the {maxBytes}-byte limit.");
        }

        var stream = await content.ReadAsStreamAsync(cancellationToken);
        return await ReadToPooledWriterAsync(stream, maxBytes, cancellationToken);
    }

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
    /// <param name="clearOnReturn">Whether to clear each rental on growth, failure and disposal.</param>
    /// <returns>A scoped <see cref="PooledByteBufferWriter"/> holding the payload.</returns>
    public static async ValueTask<PooledByteBufferWriter> ReadToPooledWriterAsync(
        Stream stream,
        int maxBytes,
        CancellationToken cancellationToken = default,
        int initialCapacity = DefaultChunkSize,
        bool clearOnReturn = false)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);

        var writer = new PooledByteBufferWriter(Math.Min(initialCapacity, maxBytes), maxBytes, clearOnReturn);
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
        while (writer.WrittenCount < maxBytes)
        {
            int remaining = maxBytes - writer.WrittenCount;
            var destination = writer.GetMemory(Math.Min(DefaultChunkSize, remaining));
            int bytesRead = await stream.ReadAsync(destination, cancellationToken);
            if (bytesRead == 0)
            {
                return;
            }

            writer.Advance(bytesRead);
        }

        using var probe = PooledArrayLease<byte>.Rent(1);
        if (await stream.ReadAsync(probe.Memory, cancellationToken) != 0)
        {
            throw new InvalidDataException($"Stream payload exceeds the {maxBytes}-byte limit.");
        }
    }
}
