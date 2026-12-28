// =============================================================================
// <copyright file="BoundedNdjsonFrameReader.cs" company="Levelup Software">
// Copyright (c) Levelup Software. All rights reserved.
// </copyright>
// =============================================================================

#nullable enable

using System;
using System.Buffers;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Bifrost.Conventions;

namespace Bifrost.Buffers;

/// <summary>
/// Canonical <see cref="ArrayPool{T}.Shared"/>-backed NDJSON frame reader over a <see cref="Stream"/>
/// (BFI011, BFI012, BFI021). Enforces both per-frame and optional total-stream byte limits, handles UTF-8 BOM
/// stripping, <c>\r\n</c> trimming, ring compaction, and blank-line skipping without per-frame byte array copies.
/// </summary>
[MustScopeResource]
[ResourcePrimitive]
internal sealed class BoundedNdjsonFrameReader : IDisposable
{
    private const int DefaultInitialCapacity = 8192;
    private const int CompactionTailThreshold = 1024;
    private const int MaxArrayLength = 0x7FFFFFC7;

    private readonly Stream stream;
    private readonly int maxFrameBytes;
    private readonly long maxTotalBytes;
    private readonly bool requireTrailingNewline;
    private byte[]? readBuffer;
    private int bufStart;
    private int bufLen;
    private int scanned;
    private long totalReceived;
    private bool eof;
    private bool checkedBom;

    /// <summary>Initializes a new instance of the <see cref="BoundedNdjsonFrameReader"/> class.</summary>
    /// <param name="stream">The inbound NDJSON stream.</param>
    /// <param name="maxFrameBytes">The maximum permitted bytes for a single line frame.</param>
    /// <param name="maxTotalBytes">The maximum permitted total bytes across the stream, or <see cref="long.MaxValue"/>.</param>
    /// <param name="requireTrailingNewline">When <see langword="true"/>, throws <see cref="InvalidDataException"/> if the last non-whitespace frame lacks a trailing newline.</param>
    /// <param name="initialCapacity">The initial pooled buffer size.</param>
    public BoundedNdjsonFrameReader(
        Stream stream,
        int maxFrameBytes = 16 * 1024 * 1024,
        long maxTotalBytes = long.MaxValue,
        bool requireTrailingNewline = false,
        int initialCapacity = DefaultInitialCapacity)
    {
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxFrameBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxTotalBytes);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(initialCapacity);

        this.stream = stream;
        this.maxFrameBytes = Math.Min(maxFrameBytes, MaxArrayLength);
        this.maxTotalBytes = maxTotalBytes;
        this.requireTrailingNewline = requireTrailingNewline;
        this.readBuffer = ArrayPool<byte>.Shared.Rent(Math.Min(initialCapacity, this.maxFrameBytes));
    }

    /// <summary>Gets the total bytes read from the underlying stream so far.</summary>
    public long TotalBytesRead => this.totalReceived;

    /// <summary>Gets a value indicating whether unread bytes remain buffered after the current frame.</summary>
    public bool HasBufferedBytes => this.bufLen > 0;

    /// <summary>Gets a value indicating whether the peer has closed the response.</summary>
    public bool EndOfStream => this.eof;

    /// <summary>Interrupts a pending read even if the HTTP transport ignores its cancellation token.</summary>
    public void Abort() => this.stream.Close();

    /// <summary>Drains the remainder of a closed request before reusing its connection.</summary>
    public async ValueTask DrainAsync(CancellationToken cancellationToken)
    {
        var buffer = this.RequireBuffer();
        this.bufStart = 0;
        this.bufLen = 0;
        this.scanned = 0;
        while (!this.eof)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int count = this.LimitReadSize(buffer.Length);
            int read = await this.stream.ReadAsync(buffer.AsMemory(0, count), cancellationToken);
            this.RecordRead(read);
        }
    }

    /// <summary>
    /// Reads the next non-whitespace NDJSON line frame. The returned <see cref="ReadOnlyMemory{T}"/>
    /// remains valid until the next call on this reader or <see cref="Dispose"/>.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The next trimmed UTF-8 frame slice, or <see langword="null"/> at clean end-of-stream.</returns>
    public async ValueTask<ReadOnlyMemory<byte>?> ReadNextFrameAsync(CancellationToken cancellationToken = default)
    {
        var buffer = this.RequireBuffer();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            int before = this.bufLen;
            if (this.TryExtractBufferedFrame(buffer, out var frame))
            {
                return frame;
            }

            if (before > this.bufLen && this.HasBufferedBytes)
            {
                continue;
            }

            if (this.eof)
            {
                return null;
            }

            buffer = await this.RefillBufferAsync(buffer, cancellationToken);
        }
    }

    /// <summary>Verifies that zero buffered or unread bytes follow a terminal frame.</summary>
    /// <param name="errorMessage">The exception message when trailing bytes exist.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that completes once clean EOF is verified.</returns>
    public async ValueTask VerifyNoTrailingDataAsync(string errorMessage, CancellationToken cancellationToken = default)
    {
        var buffer = this.RequireBuffer();
        if (this.bufLen != 0)
        {
            throw new InvalidDataException(errorMessage);
        }

        if (this.eof)
        {
            return;
        }

        int extra = await this.stream.ReadAsync(buffer.AsMemory(0, 1), cancellationToken);
        if (extra != 0)
        {
            throw new InvalidDataException(errorMessage);
        }

        this.eof = true;
    }

    /// <summary>Returns the pooled read buffer to <see cref="ArrayPool{T}.Shared"/>.</summary>
    public void Dispose()
    {
        var rented = Interlocked.Exchange(ref this.readBuffer, null);
        this.bufStart = 0;
        this.bufLen = 0;
        if (rented is not null)
        {
            ArrayPool<byte>.Shared.Return(rented);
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

    private byte[] RequireBuffer() =>
        this.readBuffer ?? throw new ObjectDisposedException(nameof(BoundedNdjsonFrameReader));

    private bool TryExtractBufferedFrame(byte[] buffer, out ReadOnlyMemory<byte> frame)
    {
        frame = default;
        if (this.bufLen == 0)
        {
            return false;
        }

        if (!this.checkedBom && (this.bufLen >= 3 || this.eof || buffer[this.bufStart] != 0xEF))
        {
            this.StripLeadingBomIfPresent(buffer);
            if (this.bufLen == 0)
            {
                return false;
            }
        }

        var unread = buffer.AsSpan(this.bufStart + this.scanned, this.bufLen - this.scanned);
        int newline = unread.IndexOf((byte)'\n');
        if (newline >= 0)
        {
            int offset = this.scanned + newline;
            this.scanned = 0;
            return this.ConsumeDelimitedLine(buffer, offset, out frame);
        }

        this.scanned = this.bufLen;
        if (this.bufLen > this.maxFrameBytes && this.checkedBom)
        {
            throw new InvalidDataException($"NDJSON frame exceeds the {this.maxFrameBytes}-byte limit.");
        }

        if (!this.eof)
        {
            return false;
        }

        return this.ConsumeTailAtEof(buffer, out frame);
    }

    private void StripLeadingBomIfPresent(byte[] buffer)
    {
        this.checkedBom = true;
        if (this.bufLen < 3
            || buffer[this.bufStart] != 0xEF
            || buffer[this.bufStart + 1] != 0xBB
            || buffer[this.bufStart + 2] != 0xBF)
        {
            return;
        }

        this.bufStart += 3;
        this.bufLen -= 3;
        this.scanned = 0;
    }

    private bool ConsumeDelimitedLine(byte[] buffer, int nlOffset, out ReadOnlyMemory<byte> frame)
    {
        if (nlOffset > this.maxFrameBytes)
        {
            throw new InvalidDataException($"NDJSON frame exceeds the {this.maxFrameBytes}-byte limit.");
        }

        int sliceStart = this.bufStart;
        int sliceLen = nlOffset > 0 && buffer[sliceStart + nlOffset - 1] == (byte)'\r'
            ? nlOffset - 1
            : nlOffset;
        this.bufStart += nlOffset + 1;
        this.bufLen -= nlOffset + 1;

        var candidate = buffer.AsMemory(sliceStart, sliceLen);
        if (IsAsciiWhitespace(candidate.Span))
        {
            frame = default;
            return false;
        }

        frame = candidate;
        return true;
    }

    private bool ConsumeTailAtEof(byte[] buffer, out ReadOnlyMemory<byte> frame)
    {
        int sliceStart = this.bufStart;
        int sliceLen = this.bufLen;
        this.bufStart = 0;
        this.bufLen = 0;

        if (sliceLen > 0 && buffer[sliceStart + sliceLen - 1] == (byte)'\r')
        {
            sliceLen--;
        }

        var tail = buffer.AsMemory(sliceStart, sliceLen);
        if (IsAsciiWhitespace(tail.Span))
        {
            frame = default;
            return false;
        }

        if (this.requireTrailingNewline)
        {
            throw new InvalidDataException("The last NDJSON frame is incomplete.");
        }

        frame = tail;
        return true;
    }

    private async ValueTask<byte[]> RefillBufferAsync(byte[] buffer, CancellationToken cancellationToken)
    {
        this.CompactIfNeeded(buffer);
        buffer = this.GrowIfFull(buffer);

        int writableOffset = this.bufStart + this.bufLen;
        long frameBudget = (long)this.maxFrameBytes + (this.checkedBom ? 1 : 4) - this.bufLen;
        int writableCount = this.LimitReadSize((int)Math.Min(buffer.Length - writableOffset, frameBudget));
        int bytesRead = await this.stream.ReadAsync(buffer.AsMemory(writableOffset, writableCount), cancellationToken);
        this.RecordRead(bytesRead);
        this.bufLen += bytesRead;
        return buffer;
    }

    /// <summary>
    /// Read the permitted prefix before probing for overflow. A read that crosses the limit
    /// would discard complete frames that arrive in the same chunk as the first excess byte.
    /// </summary>
    private int LimitReadSize(int available)
    {
        long remaining = this.maxTotalBytes - this.totalReceived;
        return remaining == 0 ? 1 : (int)Math.Min(remaining, available);
    }

    private void RecordRead(int bytesRead)
    {
        if (bytesRead > this.maxTotalBytes - this.totalReceived)
        {
            throw new InvalidDataException($"NDJSON stream exceeds the {this.maxTotalBytes}-byte limit.");
        }

        this.totalReceived += bytesRead;
        this.eof = bytesRead == 0;
    }

    private void CompactIfNeeded(byte[] buffer)
    {
        if (this.bufStart == 0)
        {
            return;
        }

        if (this.bufLen == 0)
        {
            this.bufStart = 0;
            return;
        }

        if (buffer.Length - (this.bufStart + this.bufLen) >= CompactionTailThreshold)
        {
            return;
        }

        buffer.AsSpan(this.bufStart, this.bufLen).CopyTo(buffer);
        this.bufStart = 0;
    }

    private byte[] GrowIfFull(byte[] buffer)
    {
        if (this.bufLen < buffer.Length)
        {
            return buffer;
        }

        if (this.bufLen > this.maxFrameBytes)
        {
            throw new InvalidDataException($"NDJSON frame exceeds the {this.maxFrameBytes}-byte limit.");
        }

        int maxAllowed = Math.Min(MaxArrayLength, this.maxFrameBytes + 4);
        if (buffer.Length >= maxAllowed)
        {
            throw new InvalidDataException($"NDJSON frame exceeds the {this.maxFrameBytes}-byte limit.");
        }

        int nextSize = (int)Math.Min((long)buffer.Length * 2, maxAllowed);
        byte[] grown = ArrayPool<byte>.Shared.Rent(nextSize);
        buffer.AsSpan(this.bufStart, this.bufLen).CopyTo(grown);
        this.bufStart = 0;
        this.readBuffer = grown;
        ArrayPool<byte>.Shared.Return(buffer);
        return grown;
    }
}
