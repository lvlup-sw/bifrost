// =============================================================================
// <copyright file="NdjsonPipeReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.IO;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Buffers;

/// <summary>
/// Canonical bounded <see cref="PipeReader"/> NDJSON line reader (BFI021, BFI026). Consolidates
/// duplicated single-segment and multi-segment <see cref="ReadOnlySequence{T}"/> framing loops
/// across <c>Bifrost.Client</c> and <c>Bifrost.Server.Sdk</c>.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class NdjsonPipeReader : IAsyncDisposable
{
    private readonly PipeReader reader;
    private readonly int maxLineBytes;
    private readonly bool completeReaderOnDispose;
    private byte[]? scratch;
    private int partialLength;
    private bool checkedBom;
    private bool completed;

    /// <summary>Owns the supplied stream until the record reader is completed.</summary>
    internal NdjsonPipeReader(Stream stream, int maxLineBytes)
        : this(PipeReader.Create(stream), maxLineBytes)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="NdjsonPipeReader"/> class.</summary>
    /// <param name="reader">The underlying pipe reader.</param>
    /// <param name="maxLineBytes">The maximum permitted byte length of a single line.</param>
    /// <param name="completeReaderOnDispose">Whether <see cref="DisposeAsync"/> calls <see cref="PipeReader.CompleteAsync"/>.</param>
    public NdjsonPipeReader(PipeReader reader, int maxLineBytes = 16 * 1024 * 1024, bool completeReaderOnDispose = true)
    {
        ArgumentNullException.ThrowIfNull(reader);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxLineBytes);
        this.reader = reader;
        this.maxLineBytes = Math.Min(maxLineBytes, Array.MaxLength);
        this.completeReaderOnDispose = completeReaderOnDispose;
    }

    /// <summary>
    /// Reads the next non-whitespace NDJSON line from the <see cref="PipeReader"/>. The returned
    /// <see cref="ReadOnlyMemory{T}"/> remains valid until the next call on this instance or disposal.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The next trimmed UTF-8 line, or <see langword="null"/> at end-of-stream.</returns>
    public async ValueTask<ReadOnlyMemory<byte>?> ReadNextLineAsync(CancellationToken cancellationToken = default)
    {
        while (!this.completed)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ReadResult result = await this.reader.ReadAsync(cancellationToken);
            if (result.IsCanceled)
            {
                this.reader.AdvanceTo(result.Buffer.Start);
                throw new OperationCanceledException(cancellationToken);
            }

            if (this.TryConsumeNextLine(result, out var line))
            {
                return line;
            }
        }

        return null;
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        this.completed = true;
        var rented = Interlocked.Exchange(ref this.scratch, null);
        if (rented is not null)
        {
            ArrayPool<byte>.Shared.Return(rented);
        }

        if (this.completeReaderOnDispose)
        {
            await this.reader.CompleteAsync();
        }
    }

    private static bool IsAsciiWhitespace(ReadOnlySpan<byte> span)
    {
        for (int i = 0; i < span.Length; i++)
        {
            byte b = span[i];
            if (b is not ((byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n'))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Advance through each fragment as soon as it is copied. Retaining an unfinished line in the
    /// pipe would search the entire prefix again on every read, including one-byte reads.
    /// </summary>
    private bool TryConsumeNextLine(ReadResult result, out ReadOnlyMemory<byte> line)
    {
        line = default;
        var buffer = result.Buffer;
        var newline = buffer.PositionOf((byte)'\n');
        var end = newline ?? buffer.End;
        var consumed = newline.HasValue ? buffer.GetPosition(1, end) : end;
        try
        {
            this.Append(buffer.Slice(0, end));
        }
        finally
        {
            this.reader.AdvanceTo(consumed);
        }

        this.completed = !newline.HasValue && result.IsCompleted;
        if (!newline.HasValue && !this.completed)
        {
            return false;
        }

        line = this.FinishLine();
        return !IsAsciiWhitespace(line.Span);
    }

    private void Append(ReadOnlySequence<byte> fragment)
    {
        if (fragment.Length > this.maxLineBytes - this.partialLength)
        {
            this.partialLength = 0;
            throw new InvalidDataException($"NDJSON line exceeds the {this.maxLineBytes}-byte limit.");
        }

        if (fragment.IsEmpty)
        {
            return;
        }

        int total = this.partialLength + (int)fragment.Length;
        var target = this.EnsureScratch(total);
        fragment.CopyTo(target.AsSpan(this.partialLength));
        this.partialLength = total;
    }

    private ReadOnlyMemory<byte> FinishLine()
    {
        int len = this.partialLength;
        this.partialLength = 0;
        var target = this.scratch ?? Array.Empty<byte>();
        int start = 0;
        if (!this.checkedBom)
        {
            this.checkedBom = true;
            if (len >= 3 && target[0] == 0xEF && target[1] == 0xBB && target[2] == 0xBF)
            {
                start = 3;
                len -= 3;
            }
        }

        if (len > 0 && target[start + len - 1] == (byte)'\r')
        {
            len--;
        }

        return target.AsMemory(start, len);
    }

    private byte[] EnsureScratch(int required)
    {
        if (this.scratch is { } current && current.Length >= required)
        {
            return current;
        }

        long doubled = this.scratch is null ? 256 : 2L * this.scratch.Length;
        int needed = (int)Math.Min(this.maxLineBytes, Math.Max(required, doubled));
        byte[] next = ArrayPool<byte>.Shared.Rent(needed);
        if (this.scratch is { } previous)
        {
            previous.AsSpan(0, this.partialLength).CopyTo(next);
            ArrayPool<byte>.Shared.Return(previous);
        }

        this.scratch = next;
        return next;
    }
}
