// =============================================================================
// <copyright file="JobHttpEndpoints.Ndjson.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

using System.Buffers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Microsoft.AspNetCore.Http;

namespace Bifrost.AspNetCore;

public static partial class JobHttpEndpoints
{
    private const string NdjsonMediaType = "application/x-ndjson";
    private const string JsonMediaType = "application/json";
    private const string CursorHeaderName = "X-Bifrost-Cursor";

    private static bool AcceptsNdjson(HttpRequest request)
    {
        var acceptHeader = request.Headers.Accept;
        if (acceptHeader.Count == 0)
        {
            return false;
        }

        bool hasNdjsonToken = false;
        for (int i = 0; i < acceptHeader.Count; i++)
        {
            if (acceptHeader[i]?.Contains("ndjson", StringComparison.OrdinalIgnoreCase) != true)
            {
                continue;
            }

            hasNdjsonToken = true;
            break;
        }

        if (!hasNdjsonToken)
        {
            return false;
        }

        var accept = request.GetTypedHeaders().Accept;
        double ndjsonQuality = 0.0;
        double jsonQuality = 0.0;
        bool hasNdjson = false;
        bool hasJson = false;

        for (int i = 0; i < accept.Count; i++)
        {
            var media = accept[i];
            double quality = media.Quality ?? 1.0;
            if (media.MediaType.Equals(NdjsonMediaType, StringComparison.OrdinalIgnoreCase))
            {
                if (quality > 0.0 && (!hasNdjson || quality > ndjsonQuality))
                {
                    ndjsonQuality = quality;
                    hasNdjson = true;
                }
            }
            else if (media.MediaType.Equals(JsonMediaType, StringComparison.OrdinalIgnoreCase) && (!hasJson || quality > jsonQuality))
                 {
                     jsonQuality = quality;
                     hasJson = true;
                 }
        }

        return hasNdjson && (!hasJson || ndjsonQuality > jsonQuality);
    }

    private static async Task WriteNdjsonAsync<T>(
        HttpResponse response,
        IReadOnlyList<T> items,
        JsonTypeInfo<T> jsonTypeInfo,
        string? cursor,
        CancellationToken cancellationToken)
    {
        for (int i = 0; i < items.Count; i++)
        {
            Bifrost.Contracts.WireJson.Validate(items[i]);
        }

        response.StatusCode = StatusCodes.Status200OK;
        response.ContentType = NdjsonMediaType;
        response.Headers.CacheControl = NoStoreHeaderValue;
        if (cursor is not null)
        {
            response.Headers[CursorHeaderName] = cursor;
        }

#if NET11_0_OR_GREATER
        await JsonSerializer.SerializeAsyncEnumerable(
            response.Body,
            new NdjsonListAsyncEnumerable<T>(items, cancellationToken),
            jsonTypeInfo,
            topLevelValues: true,
            cancellationToken);
#else
        if (items.Count == 0)
        {
            return;
        }

        int initialCapacity = Math.Clamp(items.Count * 256, 1024, 16_384);
        using var buffer = new NdjsonArrayPoolBufferWriter(initialCapacity);
        using var writer = new Utf8JsonWriter(buffer);
        for (int i = 0; i < items.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            writer.Reset();
            JsonSerializer.Serialize(writer, items[i], jsonTypeInfo);
            writer.Flush();
            var newline = buffer.GetSpan(1);
            newline[0] = (byte)'\n';
            buffer.Advance(1);
            if (!(buffer.WrittenCount >= 16_384))
            {
                continue;
            }

            await response.Body.WriteAsync(buffer.WrittenMemory, cancellationToken);
            buffer.Reset();
        }

        if (buffer.WrittenCount > 0)
        {
            await response.Body.WriteAsync(buffer.WrittenMemory, cancellationToken);
        }
#endif
    }

#if NET11_0_OR_GREATER
    private sealed class NdjsonListAsyncEnumerable<T> : IAsyncEnumerable<T>, IAsyncEnumerator<T>
    {
        private readonly IReadOnlyList<T> items;
        private readonly CancellationToken defaultCancellationToken;
        private int index = -1;
        private CancellationToken activeToken;

        public NdjsonListAsyncEnumerable(IReadOnlyList<T> items, CancellationToken defaultCancellationToken)
        {
            this.items = items;
            this.defaultCancellationToken = defaultCancellationToken;
            this.activeToken = defaultCancellationToken;
        }

        public T Current => this.items[this.index];

        public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
        {
            this.activeToken = cancellationToken.CanBeCanceled ? cancellationToken : this.defaultCancellationToken;
            this.index = -1;
            return this;
        }

        public ValueTask<bool> MoveNextAsync()
        {
            this.activeToken.ThrowIfCancellationRequested();
            int next = this.index + 1;
            if (next >= this.items.Count)
            {
                return ValueTask.FromResult(false);
            }

            this.index = next;
            return ValueTask.FromResult(true);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
#else
    private sealed class NdjsonArrayPoolBufferWriter : IBufferWriter<byte>, IDisposable
    {
        private byte[] buffer;
        private int index;

        public NdjsonArrayPoolBufferWriter(int initialCapacity)
        {
            this.buffer = ArrayPool<byte>.Shared.Rent(initialCapacity);
        }

        public int WrittenCount => this.index;

        public ReadOnlyMemory<byte> WrittenMemory => this.buffer.AsMemory(0, this.index);

        public void Reset() => this.index = 0;

        public void Advance(int count)
        {
            ObjectDisposedException.ThrowIf(this.buffer.Length == 0, this);
            ArgumentOutOfRangeException.ThrowIfNegative(count);
            if (this.index + count > this.buffer.Length)
            {
                throw new InvalidOperationException("Cannot advance past the end of the rented buffer.");
            }

            this.index += count;
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            this.EnsureCapacity(sizeHint);
            return this.buffer.AsMemory(this.index);
        }

        public Span<byte> GetSpan(int sizeHint = 0)
        {
            this.EnsureCapacity(sizeHint);
            return this.buffer.AsSpan(this.index);
        }

        public void Dispose()
        {
            byte[] toReturn = this.buffer;
            if (toReturn.Length == 0)
            {
                return;
            }

            this.buffer = [];
            this.index = 0;
            ArrayPool<byte>.Shared.Return(toReturn);
        }

        private void EnsureCapacity(int sizeHint)
        {
            ObjectDisposedException.ThrowIf(this.buffer.Length == 0, this);
            int required = Math.Max(sizeHint, 1);
            int available = this.buffer.Length - this.index;
            if (available >= required)
            {
                return;
            }

            int nextSize = Math.Max(this.buffer.Length * 2, this.index + required);
            byte[] next = ArrayPool<byte>.Shared.Rent(nextSize);
            this.buffer.AsSpan(0, this.index).CopyTo(next);
            ArrayPool<byte>.Shared.Return(this.buffer);
            this.buffer = next;
        }
    }
#endif
}
